//! Utility functions for matching a udev record against a known device type.

use crate::error::DeviceError;
use udev::Device;

macro_rules! require {
    (let $name:ident = $attribute:expr) => {
        let $name = match $attribute {
            Some(outer) => match outer.to_str() {
                Some(inner) => inner,
                None => {
                    return None;
                }
            },
            None => {
                return None;
            }
        };
    };
    ($value:ident == $attribute:expr) => {
        match $attribute {
            Some(outer) => match outer.to_str() {
                Some(inner) => {
                    if $value != inner {
                        return None;
                    }
                }
                None => {
                    return None;
                }
            },
            None => {
                return None;
            }
        }
    };
    ($value:literal == $attribute:expr) => {
        match $attribute {
            Some(outer) => match outer.to_str() {
                Some(inner) => {
                    if $value != inner {
                        return None;
                    }
                }
                None => {
                    return None;
                }
            },
            None => {
                return None;
            }
        }
    };
}

pub(super) fn match_iscsi_device(device: &Device) -> Option<(&str, &str)> {
    require!("Nexus_CAS_Driver" == device.property_value("ID_MODEL"));
    require!("scsi" == device.property_value("ID_BUS"));

    require!(let devname = device.property_value("DEVNAME"));
    require!(let path = device.property_value("ID_PATH"));

    Some((devname, path))
}

pub(super) fn match_nvmf_device<'a>(device: &'a Device, key: &str) -> Option<&'a str> {
    let model_id = utils::nvme_controller_model_id();

    require!(let devname = device.property_value("DEVNAME"));

    let id_wwn = device.property_value("ID_WWN");
    let wwid = device.attribute_value("wwid");

    if let Some(wwid) = &wwid {
        // this is our device, matching only via the wwid attribute and not the ID_WWN property
        if *wwid == key {
            // attribute matches but the property doesn't, likely the udev db is bad!?
            if Some(key) != id_wwn.and_then(|s| s.to_str()) {
                tracing::error!(
                    initialized = device.is_initialized(),
                    "{devname} has wwid of {key} != ID_WWN of {id_wwn:?}, is udev bad?",
                );
            }

            // since we don't trust udev properties, we match the model using the attributes
            if let Some(parent) = device.parent() {
                if let Some(model) = parent.attribute_value("model") {
                    if model.to_string_lossy().starts_with(model_id.as_str()) {
                        return Some(devname);
                    }
                }
            }
        }
    }

    require!(key == id_wwn);
    require!(model_id == device.property_value("ID_MODEL"));

    // A stale udev record must not override a different namespace UUID reported by sysfs.
    let namespace_uuid = |id: &str| uuid::Uuid::try_parse(id.strip_prefix("uuid.")?).ok();
    let sysfs_uuid = wwid.and_then(|id| id.to_str()).and_then(namespace_uuid);
    match (sysfs_uuid, namespace_uuid(key)) {
        (Some(actual), Some(requested)) if actual != requested => {
            tracing::error!(
                initialized = device.is_initialized(),
                "Skipping {devname} because udev ID_WWN is {key} and sysfs wwid is uuid.{actual}",
            );
            None
        }
        _ => Some(devname),
    }
}

/// Match the device, if it's a nvmef device, but only if it's a valid block device.
/// See [`super::dev::nvmf::match_device`].
pub(super) fn match_nvmf_device_valid<'a>(
    device: &'a Device,
    key: &str,
    multipath: Option<bool>,
) -> Result<Option<&'a str>, DeviceError> {
    let cell = std::sync::atomic::AtomicBool::new(true);
    super::dev::nvmf::match_device(device, key, multipath, &cell)
}
