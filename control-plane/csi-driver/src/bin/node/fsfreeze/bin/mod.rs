use crate::{
    dev::Device,
    error::{self, FsfreezeError},
    findmnt,
    fsfreeze::bin::ioctl::{fsfreeze_ioctl, fsfreeze_preflight_check},
    mount,
};
use nix::errno::Errno;
use snafu::{IntoError, OptionExt, ResultExt};
use std::io::ErrorKind;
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
    let uuid = Uuid::parse_str(volume_id).context(error::InvalidVolumeId { volume_id })?;
    let failed = |errno| error::FsfreezeFailed { volume_id, errno }.build();
    let guard = super::FreezeGuard::try_lock(uuid).map_err(|err| match err.kind() {
        ErrorKind::WouldBlock => failed(Errno::EAGAIN),
        _ => error::InternalFailure { volume_id }.into_error(err.into()),
    })?;
    let device = Device::lookup(&uuid)
        .await
        .context(error::InternalFailure { volume_id })?
        .context(error::VolumeNotFound { volume_id })?;

    let device_path = device.devname();
    if let Some(mnt) = mount::find_mount(Some(&device_path), None) {
        fsfreeze_preflight_check(volume_id, device.devnqn()).map_err(failed)?;
        return fsfreeze_ioctl(command, mnt, guard).await.map_err(failed);
    }

    // find_mount misses raw block bind mounts. Never skip a pending thaw as raw block.
    if guard.device.is_none() {
        let mounts = findmnt::get_mountpaths(&device_path)
            .await
            .context(error::InternalFailure { volume_id })?;
        if !mounts.is_empty() {
            return error::BlockDeviceMount { volume_id }.fail();
        }
    }
    error::VolumeNotMounted { volume_id }.fail()
}
