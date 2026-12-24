use crate::{
    rpc_impl_string_id, rpc_impl_string_id_inner, rpc_impl_string_uuid, rpc_impl_string_uuid_inner,
    types::v0::{store::SpecStatus, transport::VolumeId},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{fmt::Debug, time::Duration};

rpc_impl_string_id!(
    DrPairId,
    "ID of a dr cluster pair: a single path segment, not empty and without a `/`"
);
rpc_impl_string_id!(
    DrClusterId,
    "Name of a cluster within a dr relationship: a single path segment, not empty and \
     without a `/`"
);
rpc_impl_string_id!(
    DrClusterUid,
    "A cluster's own identity, as its control plane keys its persistent store on"
);

/// Where a relationship's store lives, and how it is reached.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub enum DrTransport {
    /// An S3-compatible object store both clusters can reach.
    S3(DrS3Transport),
}

/// Keys for a store, carried by the pair.
///
/// Both or neither: half a credential cannot sign anything.
#[derive(Serialize, Deserialize, Clone, Eq, PartialEq)]
pub struct DrS3Keys {
    /// Access key id.
    pub access_key: String,
    /// Secret access key. Never printed: see this type's [`std::fmt::Debug`].
    pub secret_key: String,
}

impl std::fmt::Debug for DrS3Keys {
    /// The secret as redacted, as the rest model prints it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DrS3Keys")
            .field("access_key", &self.access_key)
            .field("secret_key", &format_args!("<redacted>"))
            .finish()
    }
}

/// Where the agent gets the credentials for a store.
///
/// Absent on the transport means the agent's own environment, which is the single-store
/// case and the one that keeps instance roles working - those refresh, and a key written
/// here would not. That default cannot serve two stores at once, which is what `Named`
/// is for: the pair says which credentials, the agent has them mounted, and a cluster
/// can be party to relationships over different stores without any of their secrets
/// being written down here. Named credentials can also carry the store's CA, for a store
/// whose CA the system does not trust.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub enum DrS3Credentials {
    /// Keys carried by the pair, used for this store alone.
    Keys(DrS3Keys),
    /// A directory under the agent's `--s3-credentials-dir`: a secret, mounted, holding
    /// `accessKey` and `secretKey` (both or neither) and, optionally, the store's CA as
    /// `ca.crt`.
    Named(String),
}

/// An S3-compatible object store.
///
/// The region matters: AWS requires it in the signature, and some stores reject a
/// signature scoped to a region they were not configured with, while others ignore it
/// entirely. Carrying it per store is what lets two pairs live in different regions.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DrS3Transport {
    /// Endpoint URL of the store.
    pub endpoint: String,
    /// Bucket the relationships live in.
    pub bucket: String,
    /// Key prefix within the bucket, when the bucket is shared with something else.
    pub prefix: Option<String>,
    /// Region the bucket lives in.
    pub region: Option<String>,
    /// How the agent authenticates to this store. Absent means its own environment.
    pub credentials: Option<DrS3Credentials>,
}

/// The pairing of this cluster with a peer, and the store they share.
///
/// Cluster-scoped rather than per-volume: a volume's dr entry names a pair, and many
/// volumes name the same one. The two cluster names are the whole handshake - each side
/// writes under its own and reads the other's.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DrClusterPair {
    /// How volumes refer to this pair.
    pub id: DrPairId,
    /// The name of this side's subtree in the store.
    ///
    /// Everything this cluster writes goes under
    /// `<prefix>/dr/<dr-id>/sides/<cluster>/<uid>/`, and the peer's own pair has to carry the same string as its `peer` - otherwise
    /// neither side looks where the other writes.
    pub cluster: DrClusterId,
    /// The uid of the cluster this pair was created on, which is the one its control plane
    /// keys its own persistent store on.
    ///
    /// Filled in by core from the platform it runs on rather than supplied: a name is chosen
    /// by an administrator and two clusters may be given the same one, so this is what
    /// actually distinguishes them, and it is the second half of every store key this side
    /// writes - `<cluster>/<cluster_uid>/`.
    pub cluster_uid: DrClusterUid,
    /// The name of the peer's subtree, which is where this side reads the peer's config
    /// and status from. It mirrors the peer's own `cluster`.
    ///
    /// Named rather than deduced: taking whichever subtree is not ours is correct only
    /// while there are exactly two, and a misconfigured pair is better seen than
    /// converged against.
    pub peer: DrClusterId,
    /// Where the store is.
    pub transport: DrTransport,
}

/// Create a cluster pair, or adopt one that already exists.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct CreateDrClusterPair {
    /// How volumes will refer to this pair.
    pub id: DrPairId,
    /// This side's name in the store for this relationship.
    ///
    /// Not a claim about which cluster this is - that is the cluster's uid, which is not
    /// chosen by hand. So a name other than this cluster's own is allowed, and is what lets
    /// one cluster hold both sides of a relationship: two pairs, `east -> west` and
    /// `west -> east`, over the same store. It must differ from `peer`.
    pub cluster: DrClusterId,
    /// The peer's name in the store.
    pub peer: DrClusterId,
    /// Where the store is.
    pub transport: DrTransport,
}

/// Fetch a single cluster pair.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct GetDrClusterPair {
    /// The pair to fetch.
    pub id: DrPairId,
}

/// Remove a cluster pair.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DestroyDrClusterPair {
    /// The pair to remove.
    pub id: DrPairId,
}

/// Every cluster pair.
///
/// Not a page: pairs are cluster-scoped, one per peer relationship, so a cluster has a
/// handful and there is nothing to paginate over.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq, Default)]
pub struct DrClusterPairs {
    /// The pairs.
    pub entries: Vec<DrClusterPair>,
}

rpc_impl_string_uuid!(
    DrId,
    "UUID of a volume's dr relationship: the source volume's uuid when replication was enabled"
);

/// Which end of a relationship a volume holds.
///
/// Fixed when the entry is created: moving a volume from one end to the other is failover
/// or failback, which are their own operations rather than an edit of the entry.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Eq, PartialEq)]
pub enum DrRole {
    /// Takes the recovery points and uploads them.
    Source,
    /// Applies the source's recovery points.
    Destination,
}

/// How often a volume is replicated, and for how long its points are kept.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Eq, PartialEq)]
pub struct DrPolicy {
    /// Whether a demoted side found to have diverged discards its un-replicated writes
    /// rather than waiting for an operator. Destructive, hence off by default.
    pub auto_resync: bool,
    /// How often the source takes a recovery point.
    pub schedule: Duration,
    /// How long recovery points are kept.
    pub ttl: Duration,
    /// The lag past which the source stops committing. Absent means it never stops.
    pub max_lag: Option<Duration>,
}

/// A volume's part in a dr relationship: the intent, as the api states it.
///
/// One per volume, keyed by its uuid.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct DrVolume {
    /// This cluster's volume, which this entry protects: the source volume on the source,
    /// the target volume on the destination.
    pub volume: VolumeId,
    /// The relationship's id, which the store keys everything under.
    ///
    /// It is the source volume's uuid when replication was enabled, and it never changes:
    /// a failover swaps the source and the target, but the id stays.
    pub dr: DrId,
    /// The cluster pair the relationship runs over.
    pub pair: DrPairId,
    /// The source volume: the one written to, whose points are uploaded to the store.
    /// It is `volume` on the source.
    pub source_volume: VolumeId,
    /// The target volume: the one the source's points are applied to. It is `volume` on
    /// the destination.
    ///
    /// Absent while it is not known. For now both volumes carry the same uuid, so it
    /// always is.
    pub target_volume: Option<VolumeId>,
    /// Which end of the relationship this volume holds.
    ///
    /// # Warning
    ///
    /// What this cluster believes, not a fact: the peer holds its own belief, and after a
    /// forced failover both can claim to be the source. See [`DrVolumeSpec::role`].
    ///
    /// [`DrVolumeSpec::role`]: crate::types::v0::store::dr::DrVolumeSpec::role
    pub role: DrRole,
    /// How often, and for how long.
    pub policy: DrPolicy,
    /// Lifecycle of this entry: `Created` while replication is enabled, `Deleting` once it
    /// was disabled and the relationship is waiting to be purged.
    pub status: SpecStatus<()>,
    /// How the replication stands.
    pub observed: DrVolumeObserved,
}

/// Enable replication on a volume, or amend the policy of one already enabled.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct EnableDrVolume {
    /// The volume to protect. It must exist.
    pub volume: VolumeId,
    /// The cluster pair to replicate over. It must exist.
    pub pair: DrPairId,
    /// Which end of the relationship this volume holds.
    pub role: DrRole,
    /// How often, and for how long.
    pub policy: DrPolicy,
}

/// Fetch a single dr volume.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct GetDrVolume {
    /// The volume whose entry to fetch.
    pub volume: VolumeId,
}

/// Disable replication on a volume.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DisableDrVolume {
    /// The volume whose entry to remove.
    pub volume: VolumeId,
}

/// Every dr volume.
///
/// Not a page yet: one per protected volume, which is a number pagination can be added for
/// when it matters, as it was for volumes.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
pub struct DrVolumes {
    /// The entries.
    pub entries: Vec<DrVolume>,
}

/// A recovery point, and when it got where it is: committed, as the source's last upload,
/// or applied, as the destination's.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Eq, PartialEq)]
pub struct DrPitMark {
    /// The point's sequence under the side that wrote it.
    pub seq: u64,
    /// When it was committed or applied.
    pub at: DateTime<Utc>,
}

/// What the loops report back about a volume's replication, after every round.
///
/// Written by the cycle and the convergence, never by the api: the entry's intent is known
/// the moment it is created, but all of this is only knowable by doing the work. Every
/// round reports, including those that move nothing, so an idle volume reads as idle and
/// not as stalled. Empty until the first round has.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq, Default)]
pub struct DrReport {
    /// The newest point the source committed. Always known locally, on the source.
    pub last_uploaded: Option<DrPitMark>,
    /// The newest point the destination has converged to. Only known from the
    /// destination's own report, so a destination that is down is not read as current.
    pub last_applied: Option<DrPitMark>,
    /// The peer cluster's identity, learned once it has joined the relationship.
    pub peer_uid: Option<DrClusterUid>,
    /// When the peer's progress was last observed. What tells a stale report from a
    /// destination that is caught up.
    pub reported_at: Option<DateTime<Utc>>,
    /// How far the destination is behind: when the source committed its newest point, less
    /// when the destination last applied one. Absent when either side has not said, rather
    /// than guessed at.
    pub lag: Option<Duration>,
    /// The interval between points actually achieved, against the schedule asked for.
    pub interval: Option<Duration>,
    /// Why the volume is where it is, when its state does not say.
    pub reason: Option<String>,
}

/// Where a volume's replication stands, derived from its entry whenever it is read.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Eq, PartialEq)]
pub enum DrState {
    /// The destination has not applied anything yet, including when it has never
    /// reported.
    Enabling,
    /// The destination's lag is within the schedule.
    InSync,
    /// The destination's lag is past the schedule.
    Degraded,
    /// Rebuilding from the source after having diverged from it. Reserved: nothing
    /// resyncs yet.
    Resyncing,
    /// The report is too old to say, or says nothing of the lag. Never read as
    /// `InSync`.
    Unknown,
    /// Replication was disabled: the entry is waiting for its relationship to be purged,
    /// and its last report is no longer where the volume stands.
    Disabled,
}

/// How many schedules a report may age before the state it implies is no longer known.
///
/// A report comes every round, so this is a round missed and the next one late.
pub const DR_STALE_SCHEDULES: u32 = 2;

impl DrReport {
    /// The state this report puts a volume still being replicated in at `now`, for one
    /// replicated every `schedule`.
    ///
    /// Derived rather than stored, so it cannot lag behind the report it comes from, and
    /// so a report that stops arriving ages into `Unknown` on its own.
    pub fn state(&self, schedule: Duration, now: DateTime<Utc>) -> DrState {
        if self.last_applied.is_none() {
            return DrState::Enabling;
        }
        let stale = schedule.saturating_mul(DR_STALE_SCHEDULES);
        let fresh = self.reported_at.is_some_and(|reported| {
            // A report from the future, by a skewed clock, is no staler than one from now.
            (now - reported).to_std().unwrap_or_default() <= stale
        });
        match self.lag {
            _ if !fresh => DrState::Unknown,
            None => DrState::Unknown,
            Some(lag) if lag <= schedule => DrState::InSync,
            Some(_) => DrState::Degraded,
        }
    }
}

/// A volume's replication as it stands: its state, the end it holds, and the report the
/// state is derived from.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DrVolumeObserved {
    /// Derived when the entry was read: from its report, unless it is disabled.
    pub state: DrState,
    /// The end of the relationship this volume holds: its pair's `cluster`. Derived, not
    /// set.
    pub side: DrClusterId,
    /// What the loops last reported.
    pub report: DrReport,
}

/// A recovery point's name: the side that wrote it, and its sequence there.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DrPitId {
    /// The end of the relationship that wrote it.
    pub writer: DrClusterId,
    /// Its sequence under that side.
    pub seq: u64,
}

/// List a volume's recovery points: those of its relationship's source, which is this
/// side on the source and the peer on the destination.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct ListDrPoints {
    /// The volume whose relationship's points to list.
    pub volume: VolumeId,
}

/// A volume's committed recovery points, oldest first.
///
/// Names only: one listing of the store, however many points there are. A point's header
/// is a read of its own.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq, Default)]
pub struct DrPoints {
    /// The points.
    pub entries: Vec<DrPitId>,
}

/// Fetch one of a volume's recovery points.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct GetDrPoint {
    /// The volume whose relationship's point to fetch.
    pub volume: VolumeId,
    /// The point's sequence under the source.
    pub seq: u64,
}

/// A recovery point's header: what it was taken from, and how much it holds. Not its
/// chunk lists, which run to millions of entries on a large volume.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DrPoint {
    /// Its name.
    pub id: DrPitId,
    /// The writer's epoch when it committed the point.
    pub epoch: u64,
    /// The volume's size at this point.
    pub volume_size: u64,
    /// The writer's unit: every offset is a multiple of it.
    pub chunk_size: u64,
    /// Bytes the chunks its cycle changed cover.
    pub allocated: u64,
    /// How many chunks its cycle changed.
    pub changed: u64,
    /// How many chunks it carried forward from the point before: zero unless the
    /// relationship uploads synthetic fulls.
    pub carried: u64,
    /// The volume snapshot it was taken from.
    pub snapshot: uuid::Uuid,
    /// The replica snapshot actually read.
    pub replica_snapshot: uuid::Uuid,
}

/// Make a volume the source of its relationship.
///
/// Declarative, as everything a csi-addons reconciler sends is: promoting a volume that is
/// already the source converges rather than failing.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct PromoteDrVolume {
    /// The volume to promote.
    pub volume: VolumeId,
    /// Promote even though the peer's newest point cannot be reached, accepting the loss
    /// of whatever it held that this side never applied.
    pub force: bool,
}

/// Make a volume the destination of its relationship. Declarative, as promoting is.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct DemoteDrVolume {
    /// The volume to demote.
    pub volume: VolumeId,
    /// Demote even though this side's newest points have not reached the store.
    pub force: bool,
}

/// Bring a destination that diverged back in line with its source, and say whether it is.
///
/// Sent on every reconcile by csi-addons, so it is a poll as much as a request: it answers
/// `ready` rather than waiting for the resync to finish.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub struct ResyncDrVolume {
    /// The volume to resync.
    pub volume: VolumeId,
    /// Discard this side's un-replicated writes to do it.
    pub force: bool,
}

/// Where a resync stands.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Eq, PartialEq)]
pub struct DrResyncStatus {
    /// Whether the volume is back in line with its source.
    pub ready: bool,
}
