use nvmeadm::{
    error::NvmeError,
    nvmf_discovery::{ConnectArgsBuilder, TrType},
};
use std::{
    collections::HashMap,
    convert::{From, TryFrom},
    fs,
    io::{self, Write},
    os::fd::AsRawFd,
    path::Path,
    str::FromStr,
};

use super::{indexed_nvme_device, Attach, AttachParameters, Detach, DeviceError, DeviceName};
use crate::{
    config::{config, NvmeConfig, NvmeParseParams},
    dev::util::extract_uuid,
    match_dev::match_nvmf_device,
    node::RDMA_CONNECT_CHECK,
    runtime,
};
use csi_driver::PublishParams;
use glob::glob;
use nvmeadm::nvmf_subsystem::Subsystem;
use regex::Regex;
use tracing::warn;
use udev::{Device, Enumerator};
use url::Url;
use uuid::Uuid;

lazy_static::lazy_static! {
    static ref DEVICE_REGEX: Regex = Regex::new(r"nvme(\d{1,5})n(\d{1,5})").unwrap();
}

pub(super) struct NvmfAttach {
    host: String,
    port: u16,
    transport: TrType,
    uuid: Uuid,
    nqn: String,
    io_tmo: Option<u32>,
    nr_io_queues: Option<u32>,
    ctrl_loss_tmo: Option<u32>,
    reconnect_delay: Option<u32>,
    keep_alive_tmo: Option<u32>,
    hostnqn: Option<String>,
    warn_bad: std::sync::atomic::AtomicBool,
}

impl NvmfAttach {
    #[allow(clippy::too_many_arguments)]
    fn new(
        host: String,
        port: u16,
        transport: TrType,
        uuid: Uuid,
        nqn: String,
        nr_io_queues: Option<u32>,
        io_tmo: Option<humantime::Duration>,
        ctrl_loss_tmo: Option<u32>,
        reconnect_delay: Option<u32>,
        keep_alive_tmo: Option<u32>,
        hostnqn: Option<String>,
    ) -> NvmfAttach {
        NvmfAttach {
            host,
            port,
            transport,
            uuid,
            nqn,
            io_tmo: io_tmo.map(|io_tmo| io_tmo.as_secs().try_into().unwrap_or(u32::MAX)),
            nr_io_queues,
            ctrl_loss_tmo,
            reconnect_delay,
            keep_alive_tmo,
            hostnqn,
            warn_bad: std::sync::atomic::AtomicBool::new(true),
        }
    }

    fn get_device(&self) -> Result<Option<Device>, DeviceError> {
        let key: String = format!("uuid.{}", self.uuid);
        let multipath = utils::check_nvme_core_ana()?;

        // Avoid enumerating every block device when udev has already indexed this
        // namespace. Still validate its identity, model and live controller.
        if let Some(device) = indexed_nvme_device(&key) {
            if matches!(
                match_device(&device, &key, Some(multipath), &self.warn_bad),
                Ok(Some(_))
            ) {
                return Ok(Some(device));
            }
        }

        // The index can be absent or stale while udev processes device events.
        // Preserve the existing scan and error handling in that case.
        let mut enumerator = Enumerator::new()?;
        enumerator.match_subsystem("block")?;
        enumerator.match_property("DEVTYPE", "disk")?;

        let mut first_error = Ok(None);
        for device in enumerator.scan_devices()? {
            match match_device(&device, &key, Some(multipath), &self.warn_bad) {
                Ok(name) if name.is_some() => {
                    return Ok(Some(device));
                }
                Err(error) if first_error.is_ok() => {
                    first_error = Err(error);
                }
                _ => {}
            }
        }

        first_error
    }
}

impl TryFrom<&Url> for NvmfAttach {
    type Error = DeviceError;

    fn try_from(url: &Url) -> Result<Self, Self::Error> {
        let host = url
            .host_str()
            .ok_or_else(|| DeviceError::new("missing host"))?;

        let segments: Vec<&str> = url
            .path_segments()
            .ok_or_else(|| DeviceError::new("no path segment"))?
            .collect();

        let uuid = volume_uuid_from_url(url)?;

        let port = url.port().unwrap_or(4420);
        let transport = transport_from_url(url)?;

        let nr_io_queues = config().nvme().nr_io_queues();
        let ctrl_loss_tmo = config().nvme().ctrl_loss_tmo();
        let reconnect_delay = config().nvme().reconnect_delay();
        let keep_alive_tmo = config().nvme().keep_alive_tmo();
        let io_tmo = config().nvme().io_tmo();

        let hash_query: HashMap<_, _> = url.query_pairs().collect();
        let hostnqn = hash_query.get("hostnqn").map(ToString::to_string);

        Ok(NvmfAttach::new(
            host.trim_start_matches("[")
                .trim_end_matches("]")
                .to_string(),
            port,
            transport,
            uuid,
            segments[0].to_string(),
            nr_io_queues,
            io_tmo,
            ctrl_loss_tmo,
            reconnect_delay,
            keep_alive_tmo,
            hostnqn,
        ))
    }
}

#[tonic::async_trait]
impl Attach for NvmfAttach {
    async fn parse_parameters(
        &mut self,
        context: &HashMap<String, String>,
    ) -> Result<(), DeviceError> {
        let publish_context = PublishParams::try_from(context)
            .map_err(|error| DeviceError::new(error.to_string()))?;

        if let Some(val) = publish_context.ctrl_loss_tmo() {
            self.ctrl_loss_tmo = Some(*val);
        }

        // todo: fold the nvme params into a node-specific publish context?
        let nvme_config = NvmeConfig::try_from(context as NvmeParseParams)?;

        if let Some(nr_io_queues) = nvme_config.nr_io_queues() {
            self.nr_io_queues = Some(nr_io_queues);
        }
        if let Some(keep_alive_tmo) = nvme_config.keep_alive_tmo() {
            self.keep_alive_tmo = Some(keep_alive_tmo);
        }
        if let Some(reconnect_delay) = nvme_config.reconnect_delay() {
            self.reconnect_delay = Some(reconnect_delay);
        }
        if self.io_tmo.is_none() {
            if let Some(io_tmo) = publish_context.io_timeout() {
                self.io_tmo = Some(*io_tmo);
            }
        }

        Ok(())
    }

    async fn attach(&self) -> Result<(), DeviceError> {
        // Get the subsystem, if not found issue a connect.
        match Subsystem::get(
            self.host.as_str(),
            &self.port,
            self.transport,
            self.nqn.as_str(),
        ) {
            Ok(subsystem) => {
                tracing::info!(?subsystem, "Subsystem already present, skipping connect");
                Ok(())
            }
            Err(NvmeError::SubsystemNotFound { .. }) => {
                // The default reconnect delay in linux kernel is set to 10s. Use the
                // same default value unless the timeout is less or equal to 10.
                let reconnect_delay = match (self.io_tmo, self.reconnect_delay) {
                    (Some(io_timeout), None) => {
                        if io_timeout <= 10 {
                            Some(1)
                        } else {
                            Some(10)
                        }
                    }
                    _else => self.reconnect_delay,
                };
                let ca = ConnectArgsBuilder::default()
                    .traddr(&self.host)
                    .transport(self.transport)
                    .trsvcid(self.port.to_string())
                    .nqn(&self.nqn)
                    .ctrl_loss_tmo(self.ctrl_loss_tmo)
                    .reconnect_delay(reconnect_delay)
                    .nr_io_queues(self.nr_io_queues)
                    .hostnqn(self.hostnqn.clone())
                    .keep_alive_tmo(self.keep_alive_tmo)
                    .build()?;

                runtime::spawn_blocking(move || {
                    match ca.connect() {
                        // Should we remove this arm?
                        Err(NvmeError::ConnectInProgress) => Ok(()),
                        Err(err) => Err(err.into()),
                        Ok(_) => Ok(()),
                    }
                })
                .await
                .map_err(|error| DeviceError::from(error.to_string()))?
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn find(&self) -> Result<Option<DeviceName>, DeviceError> {
        self.get_device().map(|device_maybe| match device_maybe {
            Some(device) => device
                .property_value("DEVNAME")
                .map(|path| path.to_str().unwrap().into()),
            None => None,
        })
    }

    async fn fixup(&self) -> Result<(), DeviceError> {
        let Some(io_timeout) = self.io_tmo else {
            return Ok(());
        };

        let device = self
            .get_device()?
            .ok_or_else(|| DeviceError::new("NVMe device not found"))?;

        let pattern = block_dev_q(&device, None)?;
        let glob = glob(&pattern).unwrap();
        let result = glob
            .into_iter()
            .map(|glob_result| {
                match glob_result {
                    Ok(path) => {
                        let path_str = path.display();
                        // If the timeout was higher than nexus's timeout then IOs could
                        // error out earlier than they should. Therefore we should make sure
                        // that timeouts in the nexus are set to a very high value.
                        tracing::debug!("Setting IO timeout on \"{path_str}\" to {io_timeout}s");
                        sysfs::write_value(&path, "io_timeout", 1000 * io_timeout).map_err(
                            |error| {
                                tracing::error!(%error, path=%path_str, "Failed to set io_timeout to {io_timeout}s");
                                error.into()
                            },
                        )
                    }
                    Err(error) => {
                        // This should never happen as we should always have permissions to list.
                        tracing::error!(%error, "Unable to collect sysfs for {pattern}");
                        Err(DeviceError::new(error.to_string().as_str()))
                    }
                }
            })
            .collect::<Result<Vec<()>, DeviceError>>();
        match result {
            Ok(r) if r.is_empty() => Err(DeviceError::new(format!(
                "look up of sysfs device directory \"{pattern}\" found 0 entries",
            ))),
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn attach_parameters(&self) -> AttachParameters {
        AttachParameters::Nvmf(super::NvmfAttachParameters {
            _host: self.host.clone(),
            _port: self.port,
            transport: self.transport,
        })
    }
}

pub(super) struct NvmfDetach {
    /// Device name, ex: /dev/nvme4n1
    name: DeviceName,
    /// Subsystem Nqn, ex: nqn.2019-05.io.openebs:a0000000-0000-0000-0000-0000000003ff
    nqn: String,
    /// the sysfs DEVPATH, example: /sys/devices/virtual/nvme-subsystem/nvme-subsys4/nvme4n1/device
    subsys_dev: std::path::PathBuf,
}

const SYSFS: &str = "/sys";

fn volume_nqn(uuid: &Uuid) -> String {
    let prefix = utils::nvme_target_nqn_prefix();
    if std::env::var("MOAC").is_ok() {
        format!("{prefix}:nexus-{uuid}")
    } else {
        format!("{prefix}:{uuid}")
    }
}

// A controller can outlive its namespace, so Device::lookup alone cannot
// establish that an unstage retry is complete.
pub(crate) fn check_detached(uuid: &Uuid) -> Result<(), DeviceError> {
    let nqn = volume_nqn(uuid);
    let controllers = match fs::read_dir("/sys/class/nvme") {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        result => result?,
    };
    for entry in controllers {
        let path = entry?.path();
        let found = match fs::read_to_string(path.join("subsysnqn")) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            result => result?,
        };
        if found.trim() == nqn && fs::read_to_string(path.join("transport"))?.trim() == "tcp" {
            return Err(DeviceError::new(format!(
                "NVMe/TCP controller {} for {nqn} still present",
                path.display()
            )));
        }
    }
    Ok(())
}

// Linux nvme_passthru_cmd (NVME_IOCTL_ADMIN_CMD).
#[repr(C)]
#[derive(Default)]
struct AdminCmd {
    opcode: u8,
    flags: u8,
    reserved: u16,
    nsid: u32,
    cdw2: u32,
    cdw3: u32,
    metadata: u64,
    addr: u64,
    metadata_len: u32,
    data_len: u32,
    cdw10: u32,
    cdw11_15: [u32; 5],
    timeout_ms: u32,
    result: u32,
}
nix::ioctl_readwrite!(admin_command, b'N', 0x41, AdminCmd);

// A pending Keep Alive can time out during synchronous controller removal.
// Check for a round trip on the same admin queue while recovery is still possible.
fn probe_admin(name: &str) -> Result<(), DeviceError> {
    let file = fs::File::open(format!("/dev/{name}"))?;
    let mut cmd = AdminCmd {
        opcode: 0x0a,       // Get Features
        cdw10: 7,           // current Number of Queues
        timeout_ms: 60_000, // only this ioctl, independent of KATO
        ..Default::default()
    };
    // SAFETY: the controller fd stays open and this command uses no data pointers.
    let status = unsafe { admin_command(file.as_raw_fd(), &mut cmd) }.map_err(io::Error::from)?;
    if status != 0 {
        return Err(DeviceError::new(format!("NVMe status {status:#x}")));
    }
    Ok(())
}

async fn disconnect_tcp(controller: &Subsystem, nqn: &str) -> Result<(), DeviceError> {
    if controller.state.starts_with("delet") {
        return Ok(());
    }
    let name = &controller.name;
    let path = Path::new("/sys/class/nvme").join(name);
    // Open before probing so a reused controller number can't redirect the write.
    let mut delete = fs::OpenOptions::new()
        .write(true)
        .open(path.join("delete_controller"))?;
    let verify = || -> Result<(), DeviceError> {
        if fs::read_to_string(path.join("subsysnqn"))?.trim() != nqn
            || fs::read_to_string(path.join("state"))?.trim() != controller.state
        {
            return Err(DeviceError::new(format!(
                "Controller {name} changed during detach"
            )));
        }
        Ok(())
    };
    verify()?;
    if controller.state == "live" {
        let ctrl = name.clone();
        // A cancelled RPC must never continue from a delayed probe into deletion.
        runtime::spawn_blocking(move || probe_admin(&ctrl))
            .await
            .map_err(|e| DeviceError::new(e.to_string()))?
            .map_err(|e| DeviceError::new(format!("Admin probe failed on {name}: {e}")))?;
        verify()?;
        tracing::info!(name, nqn, "Admin probe completed before disconnect");
    } else if controller.state != "connecting" {
        return Err(DeviceError::new(format!("{name} is {}", controller.state)));
    }
    // A reconnecting HA path has no live admin queue to probe.
    runtime::spawn_blocking(move || delete.write_all(b"1"))
        .await
        .map_err(|e| DeviceError::new(e.to_string()))??;
    Ok(())
}

impl NvmfDetach {
    pub(super) fn new(name: DeviceName, uuid: &Uuid, device: &Device) -> NvmfDetach {
        let nqn = volume_nqn(uuid);

        let sys = Path::new(SYSFS);
        let devpath = Path::new(device.devpath());
        let subsys_dev = if !devpath.has_root() {
            sys.join(devpath)
        } else {
            sys.join(devpath.components().skip(1).collect::<std::path::PathBuf>())
        }
        .join("device");

        NvmfDetach {
            name,
            nqn,
            subsys_dev,
        }
    }

    /// Returns a list of nvme controllers.
    /// Unfortunately it's a rather complex type because I/O may fail at multiple levels.
    /// > NOTE: `Subsystem` is a misnomer from the dependency library.
    fn controllers_maybe(&self) -> Vec<Result<Result<Subsystem, NvmeError>, glob::GlobError>> {
        let pattern = format!("{}/nvme*/", self.subsys_dev.display());
        let glob = glob(&pattern).expect("valid pattern");
        glob.into_iter()
            .filter_map(|g| match g {
                Ok(p) if p.is_symlink() => {
                    // todo: change subsystem to allow this path
                    let p = p.file_name().expect("we have the path");
                    let rp = Path::new(nvmeadm::nvmf_subsystem::SYSFS_NVME_CTRLR_PREFIX);
                    Some(Ok(Subsystem::new(&rp.join(p))))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
            .collect()
    }
    /// Get a list of subsystems and the concatenation of any seen errors.
    fn controllers(&self) -> (Vec<Subsystem>, Option<DeviceError>) {
        let mut controllers = vec![];
        let mut error = String::new();

        for controller in self.controllers_maybe() {
            match controller {
                Ok(Ok(controller)) => {
                    controllers.push(controller);
                }
                Ok(Err(nvme)) => {
                    error = format!("{error}, {nvme}");
                }
                Err(glob) => {
                    error = format!("{error}, {glob}");
                }
            }
        }
        let error = if error.is_empty() {
            None
        } else {
            Some(DeviceError::new(error))
        };
        (controllers, error)
    }
}

#[tonic::async_trait]
impl Detach for NvmfDetach {
    async fn detach(&self) -> Result<(), DeviceError> {
        let nqn = self.nqn.clone();
        let name = &self.name;

        tracing::info!(name, nqn, "Disconnecting NVMe subsystem...");

        // Note that we may find multiple controllers in case of ANA
        // We may encounter errors, but we can still clean the ones which we found correctly.
        let (controllers, error) = self.controllers();
        for controller in &controllers {
            if controller.transport == "tcp" {
                disconnect_tcp(controller, &nqn)
                    .await
                    .map_err(|e| DeviceError {
                        message: e.to_string(),
                        source: crate::error::DeviceErrorSource::NvmeDisconnect,
                    })?;
            } else {
                let ctrl = controller.clone();
                runtime::spawn_blocking(move || ctrl.disconnect())
                    .await
                    .map_err(|e| DeviceError::new(e.to_string()))??;
            }
        }

        // A TCP controller stuck in deleting (no IO) still belongs to this volume.
        let deadline = std::time::Duration::from_secs(15);
        let start: std::time::Instant = std::time::Instant::now();
        for mut controller in controllers.into_iter() {
            let traddr = controller.address.clone().to_raw();
            let name = controller.name.to_owned();
            loop {
                if controller.sync().is_err() {
                    tracing::info!(name, traddr, "Controller has been removed");
                    break;
                } else if controller.transport != "tcp" && controller.state.starts_with("delet") {
                    tracing::info!(name, traddr, state = %controller.state, "Controller deleted/deleting");
                    break;
                }
                tracing::debug!(name, traddr, state = %controller.state, "Controller state sync");

                if start.elapsed() >= deadline {
                    return Err(DeviceError::new(format!(
                        "Timeout waiting for {name}/{nqn}/{traddr} to get removed"
                    )));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }

        error.map_or(Ok(()), Err)
    }

    fn devname(&self) -> DeviceName {
        self.name.clone()
    }

    fn devnqn(&self) -> &str {
        &self.nqn
    }
}

/// Get the sysfs block device queue path for the given udev::Device.
fn block_dev_q(device: &Device, multipath: Option<bool>) -> Result<String, DeviceError> {
    let dev_name = device.sysname().to_str().unwrap();
    let captures = DEVICE_REGEX.captures(dev_name).ok_or_else(|| {
        DeviceError::new(format!(
            "NVMe device \"{dev_name}\" does not match \"{}\"",
            *DEVICE_REGEX
        ))
    })?;
    let major = captures.get(1).unwrap().as_str();
    let nid = captures.get(2).unwrap().as_str();
    // without multipath enabled on the system, there's a simpler representation of the namespace
    // since there can't be more than 1 controller.
    Ok(match multipath.unwrap_or(utils::check_nvme_core_ana()?) {
        true => format!("/sys/class/block/nvme{major}c*n{nid}/queue"),
        false => format!("/sys/class/block/nvme{major}n{nid}/queue"),
    })
}

/// Check if the given device is a valid NVMf device.
/// # NOTE
/// In older kernels when a device with an existing mount is lost, the nvmf controller
/// is lost, but the block device remains, in a broken state.
/// On newer kernels, the block device is also gone.
pub(crate) fn match_device<'a>(
    device: &'a Device,
    key: &str,
    multipath: Option<bool>,
    warn_bad: &std::sync::atomic::AtomicBool,
) -> Result<Option<&'a str>, DeviceError> {
    let Some(devname) = match_nvmf_device(device, key) else {
        return Ok(None);
    };

    let glob = glob(&block_dev_q(device, multipath)?).unwrap();
    if !glob.into_iter().any(|glob_result| glob_result.is_ok()) {
        if warn_bad.load(std::sync::atomic::Ordering::Relaxed) {
            let name = device.sysname().to_string_lossy();
            warn!("Block device {name} for volume {key} has no controller!");
            // todo: shoot-down the stale mounts?
            warn_bad.store(false, std::sync::atomic::Ordering::Relaxed);
        }
        return Ok(None);
    }

    Ok(Some(devname))
}

/// Check for the presence of nvme tcp kernel module.
pub(crate) fn check_nvme_tcp_module() -> Result<(), std::io::Error> {
    let path = "/sys/module/nvme_tcp";
    std::fs::metadata(path)?;
    Ok(())
}

/// Check for the presence of the `nvme_rdma` kernel module by looking at
/// `/sys/module/nvme_rdma`. Used by the CSI node startup to decide whether
/// this node is RDMA-capable even when `ibv_devinfo` reports HCAs.
///
/// TODO: Handle the case where this (and for that matter nvme_tcp too) could
/// be a builtin module.
pub(crate) fn check_nvme_rdma_module() -> Result<(), std::io::Error> {
    let path = "/sys/module/nvme_rdma";
    std::fs::metadata(path)?;
    Ok(())
}

/// Set the nvme_core module IO timeout
/// (note, this is a system-wide parameter)
pub(crate) fn set_nvmecore_iotimeout(io_timeout_secs: u32) -> Result<(), std::io::Error> {
    let path = Path::new("/sys/module/nvme_core/parameters");
    tracing::debug!(
        "Setting nvme_core IO timeout on \"{path}\" to {io_timeout_secs}s",
        path = path.to_string_lossy(),
    );
    sysfs::write_value(path, "io_timeout", io_timeout_secs)?;
    Ok(())
}

/// Extract uuid from Url string.
pub(crate) fn volume_uuid_from_url_str(url: &str) -> Result<Uuid, DeviceError> {
    let url = Url::parse(url).map_err(|error| error.to_string())?;
    volume_uuid_from_url(&url)
}
/// Extract uuid from Url.
pub(crate) fn volume_uuid_from_url(url: &Url) -> Result<Uuid, DeviceError> {
    let segments: Vec<&str> = url
        .path_segments()
        .ok_or_else(|| DeviceError::new("no path segment"))?
        .collect();

    if segments.is_empty() || (segments.len() == 1 && segments[0].is_empty()) {
        return Err(DeviceError::new("no path segment"));
    }

    if segments.len() > 1 {
        return Err(DeviceError::new("too many path segments"));
    }

    let components: Vec<&str> = segments[0].split(':').collect();

    if components.len() != 2 {
        return Err(DeviceError::new("invalid NQN"));
    }

    extract_uuid(components[1]).map_err(|error| DeviceError::from(format!("invalid UUID: {error}")))
}

/// Extract nvmf fabric transport from Url.
pub(crate) fn transport_from_url(url: &Url) -> Result<TrType, DeviceError> {
    // Shouldn't expect nvmf:// scheme here in reality. However, if control plane is
    // interacting with an old io-engine then old style uri scheme will be received.
    // Default to tcp for handling that case.
    let default_xprt = TrType::tcp.to_string();
    let xprt = url
        .scheme()
        .split('+')
        .nth(1)
        .unwrap_or(default_xprt.as_str());

    let ret_xprt = TrType::from_str(xprt).map_err(|e| DeviceError::new(format!("{e:?}").as_str()));
    let connect_cap_check = RDMA_CONNECT_CHECK.get().unwrap_or(&(false, false));

    if !connect_cap_check.0 {
        ret_xprt
    } else {
        match ret_xprt {
            Ok(t) if t == TrType::rdma && !connect_cap_check.1 => {
                warn!("rdma incapable node, connecting over tcp");
                Ok(TrType::tcp)
            }
            _else => _else,
        }
    }
}
