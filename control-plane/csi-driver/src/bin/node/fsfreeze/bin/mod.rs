use crate::{
    dev::Device,
    error::FsfreezeError,
    findmnt,
    fsfreeze::bin::ioctl::{fsfreeze_ioctl, fsfreeze_preflight_check},
    mount,
};
use std::{
    fs::{self, OpenOptions},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
};
use strum_macros::{AsRefStr, Display, EnumString};
use uuid::Uuid;

pub(crate) mod ioctl;

#[derive(EnumString, Clone, Debug, Eq, PartialEq, Display, AsRefStr)]
#[strum(serialize_all = "lowercase")]
pub enum FsFreezeOpt {
    #[strum(serialize = "fs-freeze")]
    Freeze,
    #[strum(serialize = "fs-unfreeze")]
    Unfreeze,
}

/// Issue FIFREEZE and FITHAW ioctl on the mount_path derived from the volume_id based on the
/// command.
pub(crate) async fn fsfreeze(volume_id: &str, command: FsFreezeOpt) -> Result<(), FsfreezeError> {
    let uuid = Uuid::parse_str(volume_id).map_err(|error| FsfreezeError::InvalidVolumeId {
        source: error,
        volume_id: volume_id.to_string(),
    })?;

    let internal = |source| FsfreezeError::InternalFailure {
        source,
        volume_id: volume_id.to_string(),
    };
    let guard = super::FreezeGuard::lock(uuid).map_err(|error| {
        if error.kind() == io::ErrorKind::WouldBlock {
            FsfreezeError::FsfreezeFailed {
                volume_id: volume_id.to_string(),
                errno: nix::errno::Errno::EAGAIN,
            }
        } else {
            internal(error.into())
        }
    })?;
    let Some(device) = Device::lookup(&uuid).await.map_err(internal)? else {
        return Err(FsfreezeError::VolumeNotFound {
            volume_id: volume_id.to_string(),
        });
    };

    let device_path = device.devname();
    if let Some(mnt) = mount::find_mount(Some(&device_path), None) {
        // Make a preflight check, to ensure subsystem has at least one live path.
        let device_nqn = device.devnqn();
        fsfreeze_preflight_check(volume_id, device_nqn).map_err(|errno| {
            FsfreezeError::FsfreezeFailed {
                volume_id: volume_id.to_string(),
                errno,
            }
        })?;

        // Execute the fsfreeze call.
        return fsfreeze_ioctl(command, mnt, guard).await.map_err(|errno| {
            FsfreezeError::FsfreezeFailed {
                volume_id: volume_id.to_string(),
                errno,
            }
        });
    }

    // A pending freeze cannot be dismissed as a raw block volume or a clean unstage.
    if guard.device.is_some() {
        return Err(FsfreezeError::VolumeNotMounted {
            volume_id: volume_id.to_string(),
        });
    }
    let mounts = findmnt::get_mountpaths(&device_path)
        .await
        .map_err(internal)?;
    if mounts.is_empty() {
        if command == FsFreezeOpt::Unfreeze {
            return check_device_released(&device_path).map_err(|error| internal(error.into()));
        }
    } else if raw_block_mounts(&device_path, &mounts).map_err(|error| internal(error.into()))? {
        return Err(FsfreezeError::BlockDeviceMount {
            volume_id: volume_id.to_string(),
        });
    }
    Err(FsfreezeError::VolumeNotMounted {
        volume_id: volume_id.to_string(),
    })
}

// The same block device can be bound from both devtmpfs and tmpfs.
fn raw_block_mounts(device: &str, mounts: &[findmnt::DeviceMount]) -> io::Result<bool> {
    let device = fs::metadata(device)?.rdev();
    for mount in mounts {
        let target = fs::metadata(mount.mount_path())?;
        if !target.file_type().is_block_device() || target.rdev() != device {
            return Ok(false);
        }
    }
    Ok(true)
}

// An unmounted frozen filesystem can still claim its block device.
fn check_device_released(device: &str) -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_EXCL)
        .open(device)?;
    if !file.metadata()?.file_type().is_block_device() {
        return Err(io::Error::other("expected a block device"));
    }
    Ok(())
}

#[test]
fn only_a_released_block_device_can_skip_thaw() {
    assert!(check_device_released("/dev/null").is_err());
    assert!(check_device_released("/dev/no-such-mayastor-disk").is_err());
}

#[test]
#[ignore = "set MOUNTED_DEVICE and RELEASED_DEVICE to a mounted and an idle block device"]
fn exclusive_open_requires_a_released_device() {
    let mounted = std::env::var("MOUNTED_DEVICE").unwrap();
    let released = std::env::var("RELEASED_DEVICE").unwrap();
    assert_eq!(
        check_device_released(&mounted).unwrap_err().raw_os_error(),
        Some(nix::libc::EBUSY)
    );
    check_device_released(&released).unwrap();
}

#[tokio::test]
#[ignore = "bind RAW_DEVICE from devtmpfs and tmpfs and set OTHER_DEVICE to a different disk"]
async fn raw_block_bind_mounts_match_the_device() {
    let device = std::env::var("RAW_DEVICE").unwrap();
    let other = std::env::var("OTHER_DEVICE").unwrap();
    let mounts = findmnt::get_mountpaths(&device).await.unwrap();
    assert_eq!(mounts.len(), 2);
    assert!(raw_block_mounts(&device, &mounts).unwrap());
    assert!(!raw_block_mounts(&other, &mounts).unwrap());
}
