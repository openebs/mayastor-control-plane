use crate::{
    operations::{Create, Delete, Get, GetWithArgs, List, ListWithArgs, PluginResult},
    resources::{
        utils,
        utils::{optional_cell, CreateRow, GetHeaderRow},
        DrPairId, Error, VolumeId,
    },
    rest_wrapper::RestClient,
};
use async_trait::async_trait;
use openapi::apis::StatusCode;
use prettytable::Row;

/// Dr cluster pairs resource.
#[derive(clap::Args, Debug)]
pub struct DrPairs {}

/// Dr cluster pair resource.
#[derive(clap::Args, Debug)]
pub struct DrPair {}

/// Arguments used when getting all dr cluster pairs.
#[derive(Debug, Clone, clap::Args)]
pub struct GetDrPairsArgs {
    /// Show the store secrets rather than leaving them out.
    #[clap(long)]
    pub(crate) show_secrets: bool,
}

/// Arguments used when getting a dr cluster pair.
#[derive(Debug, Clone, clap::Args)]
pub struct GetDrPairArgs {
    /// Id of the dr cluster pair.
    pub(crate) pair_id: DrPairId,
    /// Show the store secret rather than leaving it out.
    #[clap(long)]
    pub(crate) show_secrets: bool,
}

/// Arguments used when deleting a dr cluster pair.
#[derive(Debug, Clone, clap::Args)]
pub struct DeleteDrPairArgs {
    /// Id of the dr cluster pair.
    pub(crate) pair_id: DrPairId,
}

/// How a relationship moves data between the two clusters.
///
/// Only `s3` is implemented. It is still named rather than assumed, so the options that
/// belong to a transport are scoped to it and a second one can be added without changing
/// what the existing flags mean.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum DrTransportKind {
    /// An s3-compatible object store both clusters can reach.
    S3,
}

/// Which credentials the pair names, if any.
///
/// Clap has already refused the combinations that are not one of these: a key without its
/// pair, or keys alongside a name. Nothing named at all is the agent's own environment.
fn credentials(args: &CreateDrPairArgs) -> Option<openapi::models::DrS3Credentials> {
    match (
        &args.s3_access_key,
        &args.s3_secret_key,
        &args.s3_credentials,
    ) {
        (Some(access_key), Some(secret_key), _) => Some(openapi::models::DrS3Credentials::keys(
            openapi::models::DrS3Keys::new(access_key.clone(), secret_key.clone()),
        )),
        (_, _, Some(name)) => Some(openapi::models::DrS3Credentials::named(name.clone())),
        _ => None,
    }
}

/// Arguments used when creating a dr cluster pair.
#[derive(Debug, Clone, clap::Args)]
pub struct CreateDrPairArgs {
    /// Id of the dr cluster pair.
    pub(crate) pair_id: DrPairId,
    /// Name this cluster is known by within the relationship.
    pub(crate) cluster: String,
    /// Name of the peer cluster.
    #[clap(long)]
    pub(crate) peer: String,
    /// How the relationship moves data between the clusters.
    #[clap(long, value_enum, default_value_t = DrTransportKind::S3)]
    pub(crate) transport: DrTransportKind,
    /// Endpoint of the object store. Required by, and only used by, `--transport s3`.
    #[clap(long)]
    pub(crate) s3_endpoint: Option<String>,
    /// Bucket within the store. Required by, and only used by, `--transport s3`.
    #[clap(long)]
    pub(crate) s3_bucket: Option<String>,
    /// Key prefix within the bucket.
    #[clap(long, requires = "s3_endpoint")]
    pub(crate) s3_prefix: Option<String>,
    /// Region the bucket lives in.
    #[clap(long, requires = "s3_endpoint")]
    pub(crate) s3_region: Option<String>,
    /// Access key id, carried by the pair. Used with `--s3-secret-key`.
    #[clap(long, requires = "s3_secret_key", conflicts_with = "s3_credentials")]
    pub(crate) s3_access_key: Option<String>,
    /// Secret access key, carried by the pair. Used with `--s3-access-key`.
    #[clap(long, requires = "s3_access_key", conflicts_with = "s3_credentials")]
    pub(crate) s3_secret_key: Option<String>,
    /// Name of credentials the agent has mounted, rather than carrying them here: a secret
    /// under its credentials directory, holding `accessKey` and `secretKey` and, for a
    /// store whose CA the system does not trust, `ca.crt`. This is what lets one cluster
    /// hold relationships over several stores without any of their secrets being stored.
    #[clap(long)]
    pub(crate) s3_credentials: Option<String>,
}

// CreateRow being implemented for DrClusterPair creates the rows from the pairs
// returned from the REST call.
impl CreateRow for openapi::models::DrClusterPair {
    fn row(&self) -> Row {
        // S3 is the only transport, so the store columns are its endpoint, bucket and
        // prefix. A transport that is not an object store would want its own columns
        // rather than borrowing these.
        let Some(openapi::models::DrTransport::s3(s3)) = self.transport.as_ref() else {
            // Only s3 exists, so this is unreachable today; when it is not, the columns
            // for a transport that is not an object store belong to that transport.
            return row![
                self.id,
                self.cluster,
                self.cluster_uid,
                self.peer,
                "-",
                "-",
                "-"
            ];
        };
        row![
            self.id,
            self.cluster,
            self.cluster_uid,
            self.peer,
            s3.endpoint,
            s3.bucket,
            optional_cell(s3.prefix.as_ref()),
        ]
    }
}

impl GetHeaderRow for openapi::models::DrClusterPair {
    fn get_header_row(&self) -> Row {
        utils::DR_PAIR_HEADERS.clone()
    }
}

#[async_trait(?Send)]
impl ListWithArgs for DrPairs {
    type Args = GetDrPairsArgs;
    async fn list(args: &Self::Args, output: &utils::OutputFormat) -> PluginResult {
        // The secret is left out by the api unless asked for, so the flag is a request
        // rather than a rendering choice - nothing here could unmask what never arrived.
        match RestClient::dr_api()
            .get_dr_pairs(Some(args.show_secrets))
            .await
        {
            Ok(pairs) => {
                utils::print_table(output, pairs.into_body());
                Ok(())
            }
            Err(source) => Err(Error::ListDrPairsError { source }),
        }
    }
}

#[async_trait(?Send)]
impl GetWithArgs for DrPair {
    type ID = DrPairId;
    type Args = GetDrPairArgs;
    async fn get(id: &Self::ID, args: &Self::Args, output: &utils::OutputFormat) -> PluginResult {
        match RestClient::dr_api()
            .get_dr_pair(id, Some(args.show_secrets))
            .await
        {
            Ok(pair) => {
                utils::print_table(output, pair.into_body());
                Ok(())
            }
            Err(source) => Err(Error::GetDrPairError {
                id: id.to_owned(),
                source,
            }),
        }
    }
}

#[async_trait(?Send)]
impl Delete for DrPair {
    type ID = DrPairId;
    async fn del(
        id: &Self::ID,
        ignore_not_found: bool,
        _output: &utils::OutputFormat,
    ) -> PluginResult {
        match RestClient::dr_api().del_dr_pair(id).await {
            Ok(_) => Ok(()),
            Err(source) if ignore_not_found && source.status() == Some(StatusCode::NOT_FOUND) => {
                Ok(())
            }
            Err(source) => Err(Error::DelDrPairError {
                id: id.to_string(),
                source,
            }),
        }
    }
}

#[async_trait(?Send)]
impl Create for DrPair {
    type Args = CreateDrPairArgs;
    async fn create(args: &Self::Args, output: &utils::OutputFormat) -> PluginResult {
        // Not `required_if_eq`: that only fires when `--transport` is given explicitly.
        let transport = match args.transport {
            DrTransportKind::S3 => {
                let (Some(endpoint), Some(bucket)) = (&args.s3_endpoint, &args.s3_bucket) else {
                    return Err(Error::MissingTransportOptions {
                        transport: "s3",
                        options: "--s3-endpoint and --s3-bucket",
                    });
                };
                openapi::models::DrTransport::s3(openapi::models::DrS3Transport::new_all(
                    endpoint.clone(),
                    bucket.clone(),
                    args.s3_prefix.clone(),
                    args.s3_region.clone(),
                    credentials(args),
                ))
            }
        };
        let body = openapi::models::CreateDrClusterPairBody::new_all(
            args.cluster.clone(),
            args.peer.clone(),
            Some(transport),
        );
        match RestClient::dr_api().put_dr_pair(&args.pair_id, body).await {
            Ok(pair) => {
                utils::print_table(output, pair.into_body());
                Ok(())
            }
            Err(source) => Err(Error::CreateDrPairError {
                id: args.pair_id.to_string(),
                source,
            }),
        }
    }
}

/// Dr volumes resource.
#[derive(clap::Args, Debug)]
pub struct DrVolumes {}

/// Dr volume resource: a volume's dr entry.
#[derive(clap::Args, Debug)]
pub struct DrVolume {}

/// Arguments used when getting a dr volume.
#[derive(Debug, Clone, clap::Args)]
pub struct GetDrVolumeArgs {
    /// Id of the volume.
    pub(crate) volume_id: VolumeId,
}

/// Arguments used when disabling dr on a volume.
#[derive(Debug, Clone, clap::Args)]
pub struct DeleteDrVolumeArgs {
    /// Id of the volume.
    pub(crate) volume_id: VolumeId,
}

/// Which end of the relationship a volume holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum DrRoleArg {
    /// The volume replication is enabled on, whose points are written to the store.
    Source,
    /// A volume the source's points are applied to.
    Destination,
}

impl From<DrRoleArg> for openapi::models::DrRole {
    fn from(role: DrRoleArg) -> Self {
        match role {
            DrRoleArg::Source => Self::Source,
            DrRoleArg::Destination => Self::Destination,
        }
    }
}

/// Arguments used when enabling dr on a volume.
#[derive(Debug, Clone, clap::Args)]
pub struct CreateDrVolumeArgs {
    /// Id of the volume, which must exist.
    pub(crate) volume_id: VolumeId,
    /// Id of the dr cluster pair to replicate over, which must exist.
    #[clap(long)]
    pub(crate) pair: DrPairId,
    /// Which end of the relationship this volume holds.
    #[clap(long, value_enum)]
    pub(crate) role: DrRoleArg,
    /// How often the source takes a recovery point, eg: 15m.
    #[clap(long)]
    pub(crate) schedule: String,
    /// How long recovery points are kept, eg: 24h.
    #[clap(long)]
    pub(crate) ttl: String,
    /// The lag past which the source stops committing, eg: 1h. Absent, it never stops.
    #[clap(long)]
    pub(crate) max_lag: Option<String>,
    /// Let a demoted side found to have diverged discard its un-replicated writes, rather
    /// than wait for an operator. Destructive, hence off unless stated.
    #[clap(long)]
    pub(crate) auto_resync: bool,
}

// CreateRow being implemented for DrVolume creates the rows from the entries returned
// from the REST call.
impl CreateRow for openapi::models::DrVolume {
    fn row(&self) -> Row {
        row![
            self.volume,
            self.dr,
            self.pair,
            self.source_volume,
            optional_cell(self.target_volume.as_ref()),
            self.role,
            self.policy.schedule,
            self.policy.ttl,
            self.status,
        ]
    }
}

impl GetHeaderRow for openapi::models::DrVolume {
    fn get_header_row(&self) -> Row {
        utils::DR_VOLUME_HEADERS.clone()
    }
}

#[async_trait(?Send)]
impl List for DrVolumes {
    async fn list(output: &utils::OutputFormat) -> PluginResult {
        match RestClient::dr_api().get_dr_volumes().await {
            Ok(volumes) => {
                utils::print_table(output, volumes.into_body());
                Ok(())
            }
            Err(source) => Err(Error::ListDrVolumesError { source }),
        }
    }
}

#[async_trait(?Send)]
impl Get for DrVolume {
    type ID = VolumeId;
    async fn get(id: &Self::ID, output: &utils::OutputFormat) -> PluginResult {
        match RestClient::dr_api().get_dr_volume(id).await {
            Ok(volume) => {
                utils::print_table(output, volume.into_body());
                Ok(())
            }
            Err(source) => Err(Error::GetDrVolumeError {
                id: id.to_string(),
                source,
            }),
        }
    }
}

#[async_trait(?Send)]
impl Delete for DrVolume {
    type ID = VolumeId;
    async fn del(
        id: &Self::ID,
        ignore_not_found: bool,
        _output: &utils::OutputFormat,
    ) -> PluginResult {
        match RestClient::dr_api().del_dr_volume(id).await {
            Ok(_) => Ok(()),
            Err(source) if ignore_not_found && source.status() == Some(StatusCode::NOT_FOUND) => {
                Ok(())
            }
            Err(source) => Err(Error::DelDrVolumeError {
                id: id.to_string(),
                source,
            }),
        }
    }
}

#[async_trait(?Send)]
impl Create for DrVolume {
    type Args = CreateDrVolumeArgs;
    async fn create(args: &Self::Args, output: &utils::OutputFormat) -> PluginResult {
        // The intervals are passed as given: rest parses them, and refuses what is not one.
        let policy = openapi::models::DrPolicy::new_all(
            args.auto_resync.then_some(true),
            args.schedule.clone(),
            args.ttl.clone(),
            args.max_lag.clone(),
        );
        let body =
            openapi::models::EnableDrVolumeBody::new_all(args.pair.clone(), args.role, policy);
        match RestClient::dr_api()
            .put_dr_volume(&args.volume_id, body)
            .await
        {
            Ok(volume) => {
                utils::print_table(output, volume.into_body());
                Ok(())
            }
            Err(source) => Err(Error::CreateDrVolumeError {
                id: args.volume_id.to_string(),
                source,
            }),
        }
    }
}
