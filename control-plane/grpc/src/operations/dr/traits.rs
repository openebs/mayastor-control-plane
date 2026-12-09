use crate::{common, context::Context, dr};
use chrono::{DateTime, Utc};
use std::time::{Duration, SystemTime};
use stor_port::{
    transport_api::{ReplyError, ResourceKind},
    types::v0::transport::{
        CreateDrClusterPair, DemoteDrVolume, DestroyDrClusterPair, DisableDrVolume, DrClusterPair,
        DrClusterPairs, DrId, DrPitId, DrPitMark, DrPoint, DrPoints, DrPolicy, DrReport,
        DrResyncStatus, DrRole, DrS3Credentials, DrS3Keys, DrS3Transport, DrState, DrTransport,
        DrVolume, DrVolumeObserved, DrVolumes, EnableDrVolume, GetDrClusterPair, GetDrPoint,
        GetDrVolume, ListDrPoints, PromoteDrVolume, ResyncDrVolume, VolumeId,
    },
};

/// All dr agent operations.
///
/// One trait for one agent: the liveness probe every service here has, the cluster pairs
/// it holds, and the volumes replicated over them. Failover joins them as it is built.
#[tonic::async_trait]
pub trait DrOperations: Send + Sync {
    /// Liveness probe for the dr service.
    async fn probe(&self, ctx: Option<Context>) -> Result<bool, ReplyError>;
    /// Create a pair, or adopt one that already exists with the same terms.
    async fn create_pair(
        &self,
        req: &CreateDrClusterPair,
        ctx: Option<Context>,
    ) -> Result<DrClusterPair, ReplyError>;
    /// Fetch a single pair.
    async fn get_pair(
        &self,
        req: &GetDrClusterPair,
        ctx: Option<Context>,
    ) -> Result<DrClusterPair, ReplyError>;
    /// List the pairs.
    async fn list_pairs(&self, ctx: Option<Context>) -> Result<DrClusterPairs, ReplyError>;
    /// Remove a pair.
    async fn destroy_pair(
        &self,
        req: &DestroyDrClusterPair,
        ctx: Option<Context>,
    ) -> Result<(), ReplyError>;
    /// Enable replication on a volume, or amend the policy of one already enabled.
    async fn enable_volume(
        &self,
        req: &EnableDrVolume,
        ctx: Option<Context>,
    ) -> Result<DrVolume, ReplyError>;
    /// Fetch a single volume's entry.
    async fn get_volume(
        &self,
        req: &GetDrVolume,
        ctx: Option<Context>,
    ) -> Result<DrVolume, ReplyError>;
    /// List every volume's entry.
    async fn list_volumes(&self, ctx: Option<Context>) -> Result<DrVolumes, ReplyError>;
    /// Disable replication on a volume.
    async fn disable_volume(
        &self,
        req: &DisableDrVolume,
        ctx: Option<Context>,
    ) -> Result<(), ReplyError>;
    /// List a volume's committed recovery points.
    async fn points(
        &self,
        req: &ListDrPoints,
        ctx: Option<Context>,
    ) -> Result<DrPoints, ReplyError>;
    /// Fetch one of a volume's committed recovery points.
    async fn point(&self, req: &GetDrPoint, ctx: Option<Context>) -> Result<DrPoint, ReplyError>;
    /// Make a volume the source of its relationship.
    ///
    /// Answers `Unavailable` while it is not ready to, and `FailedPrecondition` only when
    /// it never will be without `force`.
    async fn promote_volume(
        &self,
        req: &PromoteDrVolume,
        ctx: Option<Context>,
    ) -> Result<DrVolume, ReplyError>;
    /// Make a volume the destination of its relationship, with the same two answers as
    /// promoting.
    async fn demote_volume(
        &self,
        req: &DemoteDrVolume,
        ctx: Option<Context>,
    ) -> Result<DrVolume, ReplyError>;
    /// Bring a diverged destination back in line, and say whether it is.
    async fn resync_volume(
        &self,
        req: &ResyncDrVolume,
        ctx: Option<Context>,
    ) -> Result<DrResyncStatus, ReplyError>;
}

// ---- transport -> grpc -------------------------------------------------------------------

impl From<DrS3Transport> for dr::S3Transport {
    fn from(src: DrS3Transport) -> Self {
        Self {
            endpoint: src.endpoint,
            bucket: src.bucket,
            prefix: src.prefix,
            region: src.region,
            credentials: src.credentials.map(Into::into),
        }
    }
}

impl From<DrS3Credentials> for dr::S3Credentials {
    fn from(src: DrS3Credentials) -> Self {
        Self {
            credentials: Some(match src {
                DrS3Credentials::Keys(keys) => dr::s3_credentials::Credentials::Keys(dr::S3Keys {
                    access_key: keys.access_key,
                    secret_key: keys.secret_key,
                }),
                DrS3Credentials::Named(name) => {
                    dr::s3_credentials::Credentials::Named(dr::NamedCredentials { name })
                }
            }),
        }
    }
}

impl From<DrTransport> for dr::Transport {
    fn from(src: DrTransport) -> Self {
        let DrTransport::S3(s3) = src;
        Self {
            transport: Some(dr::transport::Transport::S3(s3.into())),
        }
    }
}

impl From<DrClusterPair> for dr::ClusterPair {
    fn from(src: DrClusterPair) -> Self {
        Self {
            id: src.id.to_string(),
            cluster: src.cluster.to_string(),
            cluster_uid: src.cluster_uid.to_string(),
            peer: src.peer.to_string(),
            transport: Some(src.transport.into()),
        }
    }
}

// ---- grpc -> transport -------------------------------------------------------------------

impl From<dr::S3Transport> for DrS3Transport {
    fn from(src: dr::S3Transport) -> Self {
        Self {
            endpoint: src.endpoint,
            bucket: src.bucket,
            prefix: src.prefix,
            region: src.region,
            credentials: src.credentials.and_then(credentials),
        }
    }
}

/// A credentials envelope with no variant set names no way to authenticate, which is the
/// same as not having said anything: the agent's own environment.
fn credentials(src: dr::S3Credentials) -> Option<DrS3Credentials> {
    match src.credentials? {
        dr::s3_credentials::Credentials::Keys(keys) => Some(DrS3Credentials::Keys(DrS3Keys {
            access_key: keys.access_key,
            secret_key: keys.secret_key,
        })),
        dr::s3_credentials::Credentials::Named(named) => Some(DrS3Credentials::Named(named.name)),
    }
}

impl TryFrom<dr::Transport> for DrTransport {
    type Error = ReplyError;
    fn try_from(src: dr::Transport) -> Result<Self, Self::Error> {
        match src.transport {
            Some(dr::transport::Transport::S3(s3)) => Ok(DrTransport::S3(s3.into())),
            // A transport with no variant set is a caller that did not say where the store
            // is, which there is no sensible default for.
            None => Err(ReplyError::missing_argument(
                ResourceKind::DrClusterPair,
                "transport",
            )),
        }
    }
}

impl TryFrom<dr::ClusterPair> for DrClusterPair {
    type Error = ReplyError;
    fn try_from(src: dr::ClusterPair) -> Result<Self, Self::Error> {
        Ok(Self {
            id: src.id.into(),
            cluster: src.cluster.into(),
            cluster_uid: src.cluster_uid.into(),
            peer: src.peer.into(),
            transport: src
                .transport
                .ok_or_else(|| {
                    ReplyError::missing_argument(ResourceKind::DrClusterPair, "transport")
                })?
                .try_into()?,
        })
    }
}

impl TryFrom<dr::ClusterPairs> for DrClusterPairs {
    type Error = ReplyError;
    fn try_from(src: dr::ClusterPairs) -> Result<Self, Self::Error> {
        Ok(Self {
            entries: src
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, ReplyError>>()?,
        })
    }
}

impl From<&CreateDrClusterPair> for dr::CreateClusterPairRequest {
    fn from(src: &CreateDrClusterPair) -> Self {
        Self {
            id: src.id.to_string(),
            cluster: src.cluster.to_string(),
            peer: src.peer.to_string(),
            transport: Some(src.transport.clone().into()),
        }
    }
}

impl TryFrom<dr::CreateClusterPairRequest> for CreateDrClusterPair {
    type Error = ReplyError;
    fn try_from(src: dr::CreateClusterPairRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            id: src.id.into(),
            cluster: src.cluster.into(),
            peer: src.peer.into(),
            transport: src
                .transport
                .ok_or_else(|| {
                    ReplyError::missing_argument(ResourceKind::DrClusterPair, "transport")
                })?
                .try_into()?,
        })
    }
}

// ---- dr volumes --------------------------------------------------------------------------

/// A volume uuid off the wire.
pub fn volume_id(field: &str, src: &str) -> Result<VolumeId, ReplyError> {
    VolumeId::try_from(src).map_err(|error| {
        ReplyError::invalid_argument(ResourceKind::DrVolume, field, error.to_string())
    })
}

/// A relationship's uuid off the wire.
fn dr_id(src: &str) -> Result<DrId, ReplyError> {
    DrId::try_from(src).map_err(|error| {
        ReplyError::invalid_argument(ResourceKind::DrVolume, "dr", error.to_string())
    })
}

/// A duration on the wire, saturating rather than wrapping: neither end has a use for
/// one past `i64::MAX` seconds.
fn duration(src: Duration) -> prost_types::Duration {
    prost_types::Duration::try_from(src).unwrap_or(prost_types::Duration {
        seconds: i64::MAX,
        nanos: 0,
    })
}

/// A duration off the wire, which has to be stated and cannot be negative.
fn duration_from(field: &str, src: Option<prost_types::Duration>) -> Result<Duration, ReplyError> {
    let src = src.ok_or_else(|| ReplyError::missing_argument(ResourceKind::DrVolume, field))?;
    Duration::try_from(src).map_err(|error| {
        ReplyError::invalid_argument(ResourceKind::DrVolume, field, error.to_string())
    })
}

impl From<DrRole> for dr::Role {
    fn from(src: DrRole) -> Self {
        match src {
            DrRole::Source => Self::Source,
            DrRole::Destination => Self::Destination,
        }
    }
}

impl From<dr::Role> for DrRole {
    fn from(src: dr::Role) -> Self {
        match src {
            dr::Role::Source => Self::Source,
            dr::Role::Destination => Self::Destination,
        }
    }
}

/// A role off the wire, where an unknown value is a newer peer's role this side cannot
/// act on.
fn role(src: i32) -> Result<DrRole, ReplyError> {
    dr::Role::try_from(src).map(Into::into).map_err(|_| {
        ReplyError::invalid_argument(
            ResourceKind::DrVolume,
            "role",
            format!("unknown role {src}"),
        )
    })
}

impl From<DrPolicy> for dr::Policy {
    fn from(src: DrPolicy) -> Self {
        Self {
            auto_resync: src.auto_resync,
            schedule: Some(duration(src.schedule)),
            ttl: Some(duration(src.ttl)),
            max_lag: src.max_lag.map(duration),
        }
    }
}

impl TryFrom<dr::Policy> for DrPolicy {
    type Error = ReplyError;
    fn try_from(src: dr::Policy) -> Result<Self, Self::Error> {
        Ok(Self {
            auto_resync: src.auto_resync,
            schedule: duration_from("policy.schedule", src.schedule)?,
            ttl: duration_from("policy.ttl", src.ttl)?,
            max_lag: src
                .max_lag
                .map(|lag| duration_from("policy.max_lag", Some(lag)))
                .transpose()?,
        })
    }
}

/// A policy off the wire, which has to be stated: there is no schedule to default to.
fn policy(src: Option<dr::Policy>) -> Result<DrPolicy, ReplyError> {
    src.ok_or_else(|| ReplyError::missing_argument(ResourceKind::DrVolume, "policy"))?
        .try_into()
}

impl From<DrVolume> for dr::Volume {
    fn from(src: DrVolume) -> Self {
        Self {
            volume: src.volume.to_string(),
            dr: src.dr.to_string(),
            pair: src.pair.to_string(),
            source_volume: src.source_volume.to_string(),
            target_volume: src.target_volume.map(|target| target.to_string()),
            role: dr::Role::from(src.role) as i32,
            policy: Some(src.policy.into()),
            status: common::SpecStatus::from(&src.status) as i32,
            observed: Some(src.observed.into()),
        }
    }
}

impl TryFrom<dr::Volume> for DrVolume {
    type Error = ReplyError;
    fn try_from(src: dr::Volume) -> Result<Self, Self::Error> {
        Ok(Self {
            volume: volume_id("volume", &src.volume)?,
            dr: dr_id(&src.dr)?,
            pair: src.pair.into(),
            source_volume: volume_id("source_volume", &src.source_volume)?,
            target_volume: src
                .target_volume
                .map(|target| volume_id("target_volume", &target))
                .transpose()?,
            role: role(src.role)?,
            policy: policy(src.policy)?,
            status: common::SpecStatus::try_from(src.status)
                .map_err(|_| {
                    ReplyError::invalid_argument(
                        ResourceKind::DrVolume,
                        "status",
                        format!("unknown status {}", src.status),
                    )
                })?
                .into(),
            // An agent from before entries were observed sends none: nothing is known of
            // how the volume stands, which is not the same as a malformed entry.
            observed: match src.observed {
                Some(observed) => observed.try_into()?,
                None => DrVolumeObserved {
                    state: DrState::Unknown,
                    side: Default::default(),
                    report: DrReport::default(),
                },
            },
        })
    }
}

impl TryFrom<dr::Volumes> for DrVolumes {
    type Error = ReplyError;
    fn try_from(src: dr::Volumes) -> Result<Self, Self::Error> {
        Ok(Self {
            entries: src
                .entries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, ReplyError>>()?,
        })
    }
}

impl From<&EnableDrVolume> for dr::EnableVolumeRequest {
    fn from(src: &EnableDrVolume) -> Self {
        Self {
            volume: src.volume.to_string(),
            pair: src.pair.to_string(),
            role: dr::Role::from(src.role) as i32,
            policy: Some(src.policy.into()),
        }
    }
}

impl TryFrom<dr::EnableVolumeRequest> for EnableDrVolume {
    type Error = ReplyError;
    fn try_from(src: dr::EnableVolumeRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            volume: volume_id("volume", &src.volume)?,
            pair: src.pair.into(),
            role: role(src.role)?,
            policy: policy(src.policy)?,
        })
    }
}

// ---- what the loops report ---------------------------------------------------------------

fn timestamp(src: DateTime<Utc>) -> prost_types::Timestamp {
    SystemTime::from(src).into()
}

/// A timestamp off the wire, which has to be stated and has to be one.
fn timestamp_from(
    field: &str,
    src: Option<prost_types::Timestamp>,
) -> Result<DateTime<Utc>, ReplyError> {
    let src = src.ok_or_else(|| ReplyError::missing_argument(ResourceKind::DrVolume, field))?;
    SystemTime::try_from(src).map(Into::into).map_err(|error| {
        ReplyError::invalid_argument(ResourceKind::DrVolume, field, error.to_string())
    })
}

impl From<DrState> for dr::State {
    fn from(src: DrState) -> Self {
        match src {
            DrState::Enabling => Self::Enabling,
            DrState::InSync => Self::InSync,
            DrState::Degraded => Self::Degraded,
            DrState::Resyncing => Self::Resyncing,
            DrState::Unknown => Self::Unknown,
            DrState::Disabled => Self::Disabled,
        }
    }
}

/// A state off the wire. One this side does not know is a newer agent's, and the honest
/// reading of it here is that the state is not known - never that it is in sync.
fn state(src: i32) -> DrState {
    match dr::State::try_from(src) {
        Ok(dr::State::Enabling) => DrState::Enabling,
        Ok(dr::State::InSync) => DrState::InSync,
        Ok(dr::State::Degraded) => DrState::Degraded,
        Ok(dr::State::Resyncing) => DrState::Resyncing,
        Ok(dr::State::Disabled) => DrState::Disabled,
        Ok(dr::State::Unknown) | Err(_) => DrState::Unknown,
    }
}

impl From<DrPitMark> for dr::PitMark {
    fn from(src: DrPitMark) -> Self {
        Self {
            seq: src.seq,
            at: Some(timestamp(src.at)),
        }
    }
}

fn pit_mark(field: &str, src: dr::PitMark) -> Result<DrPitMark, ReplyError> {
    Ok(DrPitMark {
        seq: src.seq,
        at: timestamp_from(&format!("{field}.at"), src.at)?,
    })
}

impl From<DrReport> for dr::Report {
    fn from(src: DrReport) -> Self {
        Self {
            last_uploaded: src.last_uploaded.map(Into::into),
            last_applied: src.last_applied.map(Into::into),
            peer_uid: src.peer_uid.map(|uid| uid.to_string()),
            reported_at: src.reported_at.map(timestamp),
            lag: src.lag.map(duration),
            interval: src.interval.map(duration),
            reason: src.reason,
        }
    }
}

impl TryFrom<dr::Report> for DrReport {
    type Error = ReplyError;
    fn try_from(src: dr::Report) -> Result<Self, Self::Error> {
        let optional_duration = |field: &str, src: Option<prost_types::Duration>| {
            src.map(|src| duration_from(field, Some(src))).transpose()
        };
        Ok(Self {
            last_uploaded: src
                .last_uploaded
                .map(|mark| pit_mark("last_uploaded", mark))
                .transpose()?,
            last_applied: src
                .last_applied
                .map(|mark| pit_mark("last_applied", mark))
                .transpose()?,
            peer_uid: src.peer_uid.map(Into::into),
            reported_at: src
                .reported_at
                .map(|at| timestamp_from("reported_at", Some(at)))
                .transpose()?,
            lag: optional_duration("lag", src.lag)?,
            interval: optional_duration("interval", src.interval)?,
            reason: src.reason,
        })
    }
}

impl From<DrVolumeObserved> for dr::Observed {
    fn from(src: DrVolumeObserved) -> Self {
        Self {
            state: dr::State::from(src.state) as i32,
            side: src.side.to_string(),
            report: Some(src.report.into()),
        }
    }
}

impl TryFrom<dr::Observed> for DrVolumeObserved {
    type Error = ReplyError;
    fn try_from(src: dr::Observed) -> Result<Self, Self::Error> {
        Ok(Self {
            state: state(src.state),
            side: src.side.into(),
            // Nothing reported is an empty report, not a malformed one.
            report: src
                .report
                .map(TryInto::try_into)
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

// ---- recovery points ---------------------------------------------------------------------

impl From<DrPitId> for dr::PitId {
    fn from(src: DrPitId) -> Self {
        Self {
            writer: src.writer.to_string(),
            seq: src.seq,
        }
    }
}

impl From<dr::PitId> for DrPitId {
    fn from(src: dr::PitId) -> Self {
        Self {
            writer: src.writer.into(),
            seq: src.seq,
        }
    }
}

impl From<DrPoints> for dr::Points {
    fn from(src: DrPoints) -> Self {
        Self {
            entries: src.entries.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<dr::Points> for DrPoints {
    fn from(src: dr::Points) -> Self {
        Self {
            entries: src.entries.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<DrPoint> for dr::Point {
    fn from(src: DrPoint) -> Self {
        Self {
            id: Some(src.id.into()),
            epoch: src.epoch,
            volume_size: src.volume_size,
            chunk_size: src.chunk_size,
            allocated: src.allocated,
            changed: src.changed,
            carried: src.carried,
            snapshot: src.snapshot.to_string(),
            replica_snapshot: src.replica_snapshot.to_string(),
        }
    }
}

/// A snapshot's uuid off the wire.
fn snapshot_id(field: &str, src: &str) -> Result<uuid::Uuid, ReplyError> {
    src.parse().map_err(|error: uuid::Error| {
        ReplyError::invalid_argument(ResourceKind::DrVolume, field, error.to_string())
    })
}

impl TryFrom<dr::Point> for DrPoint {
    type Error = ReplyError;
    fn try_from(src: dr::Point) -> Result<Self, Self::Error> {
        Ok(Self {
            id: src
                .id
                .ok_or_else(|| ReplyError::missing_argument(ResourceKind::DrVolume, "id"))?
                .into(),
            epoch: src.epoch,
            volume_size: src.volume_size,
            chunk_size: src.chunk_size,
            allocated: src.allocated,
            changed: src.changed,
            carried: src.carried,
            snapshot: snapshot_id("snapshot", &src.snapshot)?,
            replica_snapshot: snapshot_id("replica_snapshot", &src.replica_snapshot)?,
        })
    }
}
