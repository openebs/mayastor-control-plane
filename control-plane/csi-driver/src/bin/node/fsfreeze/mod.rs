pub(crate) use bin::FsFreezeOpt;
use csi_driver::limiter::VolumeOpGuard;

use nix::errno::Errno;
use std::{
    fs::{self, File},
    io,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt},
        process::ExitStatusExt,
    },
    path::PathBuf,
};
use tokio::process::Command;
use tonic::Status;
use tracing::{debug, error};
use uuid::Uuid;

pub(crate) mod bin;

// Default csi-node binary name.
const CSI_NODE_BINARY: &str = "csi-node";
// Volume name arg for fs freeze and unfreeze subcommand.
const FREEZE_VOLUME_ID_ARG_NAME: &str = "--volume-id";

// The socket directory is shared across CSI pod restarts. A node reboot drops frozen
// superblocks, so a previous boot's marker must never block a new attachment.
fn freeze_marker(uuid: Uuid) -> io::Result<PathBuf> {
    static BOOT_ID: once_cell::sync::OnceCell<String> = once_cell::sync::OnceCell::new();
    let boot = BOOT_ID.get_or_try_init(|| fs::read_to_string("/proc/sys/kernel/random/boot_id"))?;
    Ok(crate::config::config()
        .csi_socket
        .with_file_name(format!(".freeze-{}-{uuid}", boot.trim())))
}

/// Keep the lock independent of the marker, which is replaced on freeze and
/// removed on thaw. A helper can outlive the CSI process that started it.
#[derive(Debug)]
pub(crate) struct FreezeGuard {
    _lock: File,
    path: PathBuf,
    device: Option<String>,
}

impl FreezeGuard {
    fn lock(uuid: Uuid) -> io::Result<Self> {
        let path = freeze_marker(uuid)?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(path.with_extension("lock"))?;
        lock.try_lock()?;
        // A previous owner may have unlinked the lock between open and try_lock.
        if lock.metadata()?.nlink() == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let mut guard = Self {
            _lock: lock,
            path,
            device: None,
        };
        match File::options()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(&guard.path)
        {
            Ok(file) => guard.device = Some(io::read_to_string(file)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        Ok(guard)
    }
}

impl Drop for FreezeGuard {
    fn drop(&mut self) {
        // Unlink while still locked. Contenders check nlink after acquiring the lock.
        if let Err(error) = fs::remove_file(self.path.with_extension("lock")) {
            error!(%error, marker = %self.path.display(), "Failed to remove freeze lock");
        }
    }
}

/// Hold both reservations until the conflicting volume operation has finished.
pub(crate) fn reserve_unfrozen(uuid: Uuid) -> Result<(VolumeOpGuard, FreezeGuard), Status> {
    let volume = VolumeOpGuard::new(uuid)?;
    let guard = FreezeGuard::lock(uuid).map_err(|error| match error.kind() {
        io::ErrorKind::WouldBlock => {
            Status::aborted(format!("Freeze operation in progress for {uuid}"))
        }
        _ => Status::internal(format!("Checking freeze state for {uuid}: {error}")),
    })?;
    if guard.device.is_some() {
        return Err(Status::aborted(format!(
            "Volume {uuid} is awaiting filesystem thaw"
        )));
    }
    Ok((volume, guard))
}

/// Creates a child process that calls up the csi-node binary to execute FIFREEZE and FITHAW using
/// the volume id.
pub async fn fsfreeze(volume_id: &str, freeze_op: FsFreezeOpt) -> Result<(), Status> {
    let volume_id = volume_id.to_string();
    let binary_name = std::env::current_exe().unwrap_or(CSI_NODE_BINARY.into());
    tokio::spawn(async move {
        debug!(volume.uuid = volume_id, "{freeze_op}");
        let _guard = VolumeOpGuard::new_str(&volume_id)?;
        let socket = crate::config::config().csi_socket.clone();
        match Command::new(binary_name)
            .arg("--csi-socket")
            .arg(socket)
            .arg(freeze_op.as_ref())
            .arg(FREEZE_VOLUME_ID_ARG_NAME)
            .arg(&volume_id)
            .output()
            .await
        {
            Ok(output) if output.status.success() => Ok(()),
            Ok(output) => Err(exitcode_to_status(output)),
            Err(error) => Err(Status::aborted(format!(
                "Failed to execute {freeze_op} for {volume_id}, {error}"
            ))),
        }
    })
    .await
    .map_err(|e| Status::aborted(e.to_string()))?
}

// Helper function that converts Command output status code to tonic status
fn exitcode_to_status(output: std::process::Output) -> Status {
    let stderr_msg = String::from_utf8(output.stderr).unwrap_or_default();
    error!(stderr_msg);
    match output.status.code() {
        Some(code) if code == Errno::ENODEV as i32 || code == Errno::ENODATA as i32 => {
            Status::not_found(stderr_msg)
        }
        Some(code) if code == Errno::EINVAL as i32 || code == Errno::EMEDIUMTYPE as i32 => {
            Status::invalid_argument(stderr_msg)
        }
        Some(code)
            if code == Errno::EOPNOTSUPP as i32
                || code == Errno::ENOENT as i32
                || code == Errno::ELIBACC as i32
                || code == Errno::EBADFD as i32 =>
        {
            Status::failed_precondition(stderr_msg)
        }
        Some(code) if code == Errno::ESRCH as i32 || code == Errno::EAGAIN as i32 => {
            Status::aborted(stderr_msg)
        }
        Some(_) => Status::internal(stderr_msg),
        None => Status::aborted(format!(
            "FsFreeze process terminated by {:?} signal",
            output.status.signal()
        )),
    }
}
