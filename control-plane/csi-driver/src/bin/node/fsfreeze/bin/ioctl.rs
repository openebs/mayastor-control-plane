use crate::fsfreeze::{bin::FsFreezeOpt, FreezeGuard};
use devinfo::mountinfo::MountInfo;
use nix::{errno::Errno, ioctl_readwrite};
use std::{
    fs::{self, File},
    io::{self, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
};
use tracing::error;

// Nix macro to issue FIFREEZE ioctl.
ioctl_readwrite!(fs_freeze, 'X', 119, i32);
// Nix macro to issue FITHAW ioctl.
ioctl_readwrite!(fs_thaw, 'X', 120, i32);

/// Preflight checks to ensure that fsfreeze call would be made in a desirable condition.
pub fn fsfreeze_preflight_check(volume_id: &str, nqn: &str) -> Result<(), Errno> {
    let subsystems: Vec<nvmeadm::nvmf_subsystem::Subsystem> =
        nvmeadm::nvmf_subsystem::Subsystem::try_from_nqn(nqn).map_err(|_| Errno::ENODATA)?;

    if subsystems
        .into_iter()
        .all(|subsystem| subsystem.state == "live")
    {
        return Ok(());
    }
    error!(
        volume.id = volume_id,
        subsystem.nqn = nqn,
        "Preflight check for fsfreeze failed, nvmf subsystem not in desired state"
    );
    Err(Errno::EOPNOTSUPP)
}

// Publish the complete device number before FIFREEZE. A crash during
// preparation leaves only a temporary file that the next freeze replaces.
fn write_marker(path: &Path, device: &str) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    File::options()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(&tmp)?
        .write_all(device.as_bytes())?;
    fs::rename(tmp, path)
}

/// Retain the marker if the helper crashes or a retry fails.
fn with_freeze_marker(
    guard: FreezeGuard,
    device: u64,
    command: &FsFreezeOpt,
    ioctl: impl FnOnce() -> Result<(), Errno>,
) -> io::Result<()> {
    let device = device.to_string();
    match (guard.device.as_deref(), command) {
        (Some(previous), _) if previous != device => {
            Err(io::Error::other("frozen filesystem device changed"))
        }
        (None, FsFreezeOpt::Freeze) => {
            write_marker(&guard.marker_path, &device)?;
            if let Err(error) = ioctl() {
                fs::remove_file(&guard.marker_path)?;
                return Err(error.into());
            }
            Ok(())
        }
        (Some(_), FsFreezeOpt::Unfreeze) => {
            ioctl()?;
            fs::remove_file(&guard.marker_path)
        }
        _ => ioctl().map_err(Into::into),
    }
}

// Btrfs gives subvolumes different st_dev values. Resolve the mount actually
// opened by the helper, since a bind mount can be hidden by another mount.
fn btrfs_device(file: &File) -> io::Result<u64> {
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
    let id = info
        .lines()
        .find_map(|line| line.strip_prefix("mnt_id:"))
        .ok_or_else(|| io::Error::other("missing mount ID"))?
        .trim();
    let mounts = fs::read_to_string("/proc/self/mountinfo")?;
    let source = mounts
        .lines()
        .find(|line| line.split_ascii_whitespace().next() == Some(id))
        .and_then(|line| line.split_once(" - btrfs "))
        .and_then(|(_, fields)| fields.split_ascii_whitespace().next())
        .ok_or_else(|| io::Error::other("Btrfs mount not found"))?;
    Ok(fs::metadata(source)?.rdev())
}

fn mounted_device(mount: &MountInfo, file: &File) -> Result<u64, Errno> {
    let mounted = if mount.fstype == "btrfs" {
        btrfs_device(file)
    } else {
        file.metadata().map(|metadata| metadata.dev())
    }
    .map_err(|_| Errno::EBADFD)?;
    let device = fs::metadata(&mount.source)
        .map_err(|_| Errno::EBADFD)?
        .rdev();
    (mounted == device).then_some(device).ok_or(Errno::EBADFD)
}

/// Issue FIFREEZE and FITHAW ioctl on the mount_path based on the command.
pub async fn fsfreeze_ioctl(
    command: FsFreezeOpt,
    mount: MountInfo,
    guard: FreezeGuard,
) -> Result<(), Errno> {
    let blocking_task = tokio::task::spawn_blocking(move || {
        let mount_path = &mount.dest;
        let file = File::open(mount_path).map_err(|error| {
            error!(
                %error,
                mount = %mount_path.display(),
                "Failed to open volume mount path"
            );
            Errno::EBADFD
        })?;
        let device = mounted_device(&mount, &file)?;
        with_freeze_marker(guard, device, &command, || match command {
            FsFreezeOpt::Freeze => match unsafe { fs_freeze(file.as_raw_fd(), &mut 0) } {
                Ok(_) => Ok(()),
                Err(Errno::EBUSY) => Ok(()),
                Err(errno) => Err(errno),
            },
            FsFreezeOpt::Unfreeze => loop {
                match unsafe { fs_thaw(file.as_raw_fd(), &mut 0) } {
                    Ok(val) => {
                        if val != 0 {
                            return Ok(());
                        }
                    }
                    Err(Errno::EINVAL) => return Ok(()),
                    Err(errno) => return Err(errno),
                }
            },
        })
        .map_err(|error| {
            error!(%error, mount = %mount_path.display(), "Filesystem freeze operation failed");
            // The controller treats EINVAL as a raw block volume. A failed
            // marker operation or freeze on a filesystem must not be skipped.
            match error.raw_os_error() {
                Some(code) if code != nix::libc::EINVAL => Errno::from_raw(code),
                _ => Errno::ELIBACC,
            }
        })
    });

    blocking_task.await.map_err(|join_error| {
        error!(
            error = join_error.to_string(),
            "Failed to wait for the thread to complete"
        );
        Errno::ESRCH
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fsfreeze::{freeze_marker, reserve_unfrozen};
    use uuid::Uuid;
    use FsFreezeOpt::{Freeze, Unfreeze};

    fn volume() -> Uuid {
        crate::config::config().csi_socket = std::env::temp_dir().join("csi.sock");
        Uuid::new_v4()
    }

    #[test]
    #[ignore = "set BTRFS_ROOT and BTRFS_BIND to mounts of different subvolumes on one device"]
    fn btrfs_subvolume_bind_keeps_the_same_marker_device() {
        let identity = |name| {
            let path = std::env::var(name).unwrap();
            let mount = crate::mount::find_mount(None, Some(&path)).unwrap();
            assert_eq!(mount.fstype, "btrfs");
            let file = File::open(path).unwrap();
            (
                file.metadata().unwrap().dev(),
                mounted_device(&mount, &file).unwrap(),
            )
        };
        let (root, device) = identity("BTRFS_ROOT");
        let (bind, other) = identity("BTRFS_BIND");
        assert_ne!(root, bind);
        assert_eq!(device, other);
    }

    #[test]
    #[ignore = "set BTRFS_BIND to a bind mount hidden by a mount over its parent"]
    fn btrfs_rejects_covered_mount() {
        let path = std::env::var("BTRFS_BIND").unwrap();
        let mount = crate::mount::find_mount(None, Some(&path)).unwrap();
        assert_eq!(mount.fstype, "btrfs");
        let file = File::open(path).unwrap();
        assert_eq!(mounted_device(&mount, &file), Err(Errno::EBADFD));
    }

    #[test]
    fn failed_freeze_does_not_block_unstage() {
        let uuid = volume();
        let guard = FreezeGuard::try_lock(uuid).unwrap();
        assert!(with_freeze_marker(guard, 1, &Freeze, || Err(Errno::EIO)).is_err());
        assert!(!freeze_marker(uuid).unwrap().try_exists().unwrap());
    }

    #[test]
    fn interrupted_marker_write_does_not_block_unstage() {
        let uuid = volume();
        let marker = freeze_marker(uuid).unwrap();
        fs::write(marker.with_extension("tmp"), "12").unwrap();
        drop(reserve_unfrozen(uuid).unwrap());
        assert!(!marker.exists());
        with_freeze_marker(FreezeGuard::try_lock(uuid).unwrap(), 3, &Freeze, || {
            assert_eq!(fs::read_to_string(&marker).unwrap(), "3");
            Err(Errno::EIO)
        })
        .unwrap_err();
        assert!(!marker.exists());
    }

    #[test]
    fn unstage_excludes_late_freeze_until_it_finishes() {
        let uuid = volume();
        let reservation = reserve_unfrozen(uuid).unwrap();
        assert_eq!(
            FreezeGuard::try_lock(uuid).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        // A helper that opened the file before unstage finished must still
        // contend with callers that open it after the reservation is released.
        let helper = File::open(freeze_marker(uuid).unwrap().with_extension("lock")).unwrap();
        drop(reservation);
        helper.try_lock().unwrap();
        let error = reserve_unfrozen(uuid).err().unwrap();
        assert_eq!(error.code(), tonic::Code::Aborted);
        assert!(error.message().contains("please retry"));
        drop(helper);
        reserve_unfrozen(uuid).unwrap();
    }

    #[tokio::test]
    async fn only_successful_thaw_on_the_same_device_allows_unstage() {
        use rpc::csi::{node_server::Node as _, NodeUnstageVolumeRequest};

        let uuid = volume();
        let path = freeze_marker(uuid).unwrap();
        let lock = || FreezeGuard::try_lock(uuid).unwrap();
        with_freeze_marker(lock(), 1, &Freeze, || {
            assert!(path.exists());
            Ok(())
        })
        .unwrap();
        assert!(with_freeze_marker(lock(), 1, &Freeze, || Err(Errno::EIO)).is_err());
        assert!(with_freeze_marker(lock(), 2, &Unfreeze, || panic!()).is_err());
        assert!(with_freeze_marker(lock(), 1, &Unfreeze, || Err(Errno::EIO)).is_err());

        // A replacement CSI node has no in-memory state from the freeze RPC.
        let node = crate::node::Node::new("test".into(), Default::default(), vec![], None);
        let request = NodeUnstageVolumeRequest {
            volume_id: uuid.to_string(),
            staging_target_path: path.with_extension("staging").display().to_string(),
        };
        let error = node
            .node_unstage_volume(tonic::Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Aborted);
        with_freeze_marker(lock(), 1, &Unfreeze, || Ok(())).unwrap();
        reserve_unfrozen(uuid).unwrap();
    }
}
