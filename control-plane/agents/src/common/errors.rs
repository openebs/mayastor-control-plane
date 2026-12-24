use snafu::{Error, Snafu};
use std::collections::HashMap;
use stor_port::{
    transport_api::{ErrorChain, ReplyError, ReplyErrorKind, ResourceKind},
    types::v0::{
        store::{definitions::StoreError, pool::DrainPhase},
        transport::{
            pool::PoolDeviceUri, ApiVersion, Filter, NodeId, NvmeNqnParseError, PoolDiag, PoolId,
            PoolStatus, ReplicaId, SnapshotLossInfo, VolumeLossInfo,
        },
    },
};

/// Common error type for send/receive
#[derive(Debug, Snafu)]
#[snafu(visibility(pub), context(suffix(false)))]
#[allow(missing_docs)]
pub enum SvcError {
    #[snafu(display("Failed to get node '{node}' from the node agent"))]
    GetNode { node: String, source: ReplyError },
    #[snafu(display("Failed to get nodes from the node agent"))]
    GetNodes { source: ReplyError },
    #[snafu(display("Node '{node}' is not online"))]
    NodeNotOnline { node: NodeId },
    #[snafu(display("Node '{node}' has invalid socket address '{socket}'"))]
    NodeGrpcEndpoint {
        node: NodeId,
        socket: String,
        error: std::net::AddrParseError,
    },
    #[snafu(display("No available online nodes"))]
    NoNodes {},
    #[snafu(display("Node '{node_id}' is cordoned"))]
    CordonedNode { node_id: String },
    #[snafu(display("{resource} {id} is already labelled with labels '{labels}'"))]
    LabelsExists {
        resource: ResourceKind,
        id: String,
        labels: String,
        conflict: bool,
    },
    #[snafu(display("{resource} {id} doesn't have the label key '{label_key}'"))]
    LabelNotFound {
        resource: ResourceKind,
        id: String,
        label_key: String,
    },
    #[snafu(display("Node {node_id} is already cordoned with label '{label}'"))]
    CordonLabel { node_id: String, label: String },
    #[snafu(display("Node {node_id} does not have a cordon label '{label}'"))]
    UncordonLabel { node_id: String, label: String },
    #[snafu(display("{kind} {id} is already cordoned with resources '{resources}'"))]
    CordonResources {
        kind: ResourceKind,
        id: String,
        resources: String,
    },
    #[snafu(display(
        "Uncordon request would not modify {kind} {id} in its current cordon/drain state"
    ))]
    UncordonResources {
        kind: ResourceKind,
        id: String,
        resources: String,
    },
    #[snafu(display(
        "Timed out after '{timeout:?}' attempting to connect to node '{node_id}' via gRPC endpoint '{endpoint}'"
    ))]
    GrpcConnectTimeout {
        node_id: String,
        endpoint: String,
        timeout: std::time::Duration,
    },
    #[snafu(display(
        "Failed to connect to node '{node_id}' via gRPC endpoint '{endpoint}': {source}"
    ))]
    GrpcConnect {
        node_id: String,
        endpoint: String,
        source: grpc::tls::Error,
    },
    #[snafu(display("Node '{node_id}' has invalid gRPC URI '{uri}'"))]
    GrpcConnectUri {
        node_id: String,
        uri: String,
        source: http::Error,
    },
    #[snafu(display(
        "gRPC TLS is enforced but node '{node_id}' does not support TLS on gRPC endpoint '{endpoint}'",
    ))]
    GrpcTlsRequired { node_id: String, endpoint: String },
    #[snafu(display(
        "gRPC request '{}' for '{}' failed with '{}'",
        request,
        resource.to_string(),
        source
    ))]
    GrpcRequestError {
        resource: ResourceKind,
        request: String,
        source: tonic::Status,
    },
    #[snafu(display(
        "Failed to connect to grpc sever via uds socket path '{path}': {}",
        Self::tonic_chain(source)
    ))]
    GrpcUdsConnect {
        path: String,
        source: tonic::transport::Error,
    },
    #[snafu(display("Node '{node_id}' not found"))]
    NodeNotFound { node_id: NodeId },
    #[snafu(display("Pool '{pool_id}' not loaded"))]
    PoolNotLoaded { pool_id: PoolId },
    #[snafu(display("Pool '{pool_id}' not found"))]
    PoolNotFound { pool_id: PoolId },
    #[snafu(display("Disk list should have only 1 device. Received :{disks:?}"))]
    InvalidPoolDeviceNum { disks: Vec<PoolDeviceUri> },
    #[snafu(display("Nexus '{nexus_id}' not found"))]
    NexusNotFound { nexus_id: String },
    #[snafu(display(
        "Nexus '{nexus_id}' resize status not determined. Requested size {requested_size}"
    ))]
    NexusResizeStatusUnknown {
        nexus_id: String,
        requested_size: u64,
    },
    #[snafu(display("VolumeSnapshot '{snap_id}' for volume `{source_id:?}` not found"))]
    VolSnapshotNotFound {
        snap_id: String,
        source_id: Option<String>,
    },
    #[snafu(display(
        "Invalid source Volume: {invalid_source_id} for VolumeSnapshot: {snap_id}, expected source Volume: {correct_source_id}"
    ))]
    InvalidSnapshotSource {
        snap_id: String,
        invalid_source_id: String,
        correct_source_id: String,
    },
    #[snafu(display("Failed to take snapshot on pools '{pools}': {reason}"))]
    VolSnapshotPools {
        pools: String,
        reason: String,
        kind: ResourceKind,
        code: tonic::Code,
    },
    #[snafu(display("{kind} '{id}' not found"))]
    NotFound { kind: ResourceKind, id: String },
    #[snafu(display("{kind} '{id}' is still being created.."))]
    PendingCreation { kind: ResourceKind, id: String },
    #[snafu(display("{kind} '{id}' is being deleted.."))]
    PendingDeletion { kind: ResourceKind, id: String },
    #[snafu(display("Child '{child}' not found in Nexus '{nexus}'"))]
    ChildNotFound { nexus: String, child: String },
    #[snafu(display("Child '{child}' already exists in Nexus '{nexus}'"))]
    ChildAlreadyExists { nexus: String, child: String },
    #[snafu(display("Volume '{vol_id}' not found"))]
    VolumeNotFound { vol_id: String },
    #[snafu(display("Dr cluster pair '{id}' not found"))]
    DrClusterPairNotFound { id: String },
    #[snafu(display("Invalid dr cluster pair: {error}"))]
    InvalidDrClusterPair { error: String },
    #[snafu(display("Dr volume '{vol_id}' not found"))]
    DrVolumeNotFound { vol_id: String },
    #[snafu(display("Dr volume '{vol_id}' has no committed point {seq}"))]
    DrPointNotFound { vol_id: String, seq: u64 },
    /// A dr operation that cannot go ahead yet and will be able to: asked again, it may.
    #[snafu(display("Dr volume '{vol_id}' cannot {operation} yet: {reason}"))]
    DrNotReady {
        vol_id: String,
        operation: String,
        reason: String,
    },
    /// No dr mover is registered on a node: none has yet, or the one there deregistered or
    /// stopped renewing.
    #[snafu(display("No dr mover is registered on node '{node}'"))]
    DrMoverNotRegistered { node: NodeId },
    /// A dr mover this agent cannot authenticate, so must not hand a job to: the job carries
    /// the store's keys.
    #[snafu(display(
        "Cannot authenticate the dr mover on node '{node}': agent-dr has no gRPC TLS CA to verify it with"
    ))]
    DrMoverUnauthenticated { node: NodeId },
    /// A dr operation that cannot go ahead without `force`, ever: what it would lose has
    /// to be accepted by whoever asked. The only failed precondition a dr operation
    /// answers with, since csi-addons retries one with `force` of its own accord.
    #[snafu(display("Dr volume '{vol_id}' cannot {operation} without force: {reason}"))]
    DrForceRequired {
        vol_id: String,
        operation: String,
        reason: String,
    },
    #[snafu(display("Dr volume '{vol_id}' cannot {operation}: not implemented yet"))]
    DrUnimplemented { vol_id: String, operation: String },
    #[snafu(display("Invalid dr volume: {error}"))]
    InvalidDrVolume { error: String },
    #[snafu(display("Dr cluster pair '{pair}' store: {error}"))]
    DrStore {
        pair: String,
        transient: bool,
        error: String,
    },
    #[snafu(display("Affinity Group '{vol_grp_id}' not found"))]
    AffinityGroupNotFound { vol_grp_id: String },
    #[snafu(display("Volume '{vol_id}' not published"))]
    VolumeNotPublished { vol_id: String },
    #[snafu(display("Node '{node}' not allowed to access target for volume '{vol_id}'"))]
    FrontendNodeNotAllowed { node: String, vol_id: String },
    #[snafu(display("{kind} '{id}' cannot be shared over invalid protocol '{share}'"))]
    InvalidShareProtocol {
        kind: ResourceKind,
        id: String,
        share: String,
    },
    #[snafu(display(
        "Volume '{vol_id}' is already published on node '{node}' with protocol '{protocol}'"
    ))]
    VolumeAlreadyPublished {
        vol_id: String,
        node: String,
        protocol: String,
    },
    #[snafu(display(
        "Volume '{vol_id}' is already published as {current} but a {requested} publish was requested; \
         unpublish first before switching access mode"
    ))]
    VolumeAccessModeConflict {
        vol_id: String,
        current: String,
        requested: String,
    },
    #[snafu(display("Volume '{vol_id}' is already published with current context ({current:?}) != requested ({requested:?})"))]
    VolumePublishCtxDiffer {
        vol_id: String,
        current: HashMap<String, String>,
        requested: HashMap<String, String>,
    },
    #[snafu(display("Volume '{vol_id}' is already published for nodes '{nodes:?}'"))]
    VolumePublishSingle { vol_id: String, nodes: Vec<String> },
    #[snafu(display(
        "Volume '{vol_id}' - required size is invalid. Current size: '{current_size}', requested size: '{requested_size}'"
    ))]
    VolumeResizeSize {
        vol_id: String,
        requested_size: u64,
        current_size: u64,
    },
    #[snafu(display("Replica '{replica_id}' not found"))]
    ReplicaNotFound { replica_id: ReplicaId },
    #[snafu(display("{kind} '{id}' is already shared over '{share}'"))]
    AlreadyShared {
        kind: ResourceKind,
        id: String,
        share: String,
    },
    #[snafu(display("{kind} '{id}' is not shared"))]
    NotShared { kind: ResourceKind, id: String },
    #[snafu(display("Invalid filter value: {filter:?}"))]
    InvalidFilter { filter: Filter },
    #[snafu(display("Operation failed due to insufficient resources"))]
    NotEnoughResources { source: NotEnough },
    #[snafu(display("Failed to deserialise JsonRpc response"))]
    JsonRpcDeserialise { source: serde_json::Error },
    #[snafu(display(
        "Json RPC call failed for method '{method}' with parameters '{params}'. Error {error}",
    ))]
    JsonRpc {
        method: String,
        params: String,
        error: String,
    },
    #[snafu(display("Internal error: {details}"))]
    Internal { details: String },
    #[snafu(display("Invalid Arguments"))]
    InvalidArguments {},
    #[snafu(display("IoEngine upgrade is required to rebuild volume with snapshots"))]
    UpgradeRequiredToRebuild {},
    #[snafu(display("Invalid {resource_kind}, labels: {labels}"))]
    InvalidLabel {
        labels: String,
        resource_kind: ResourceKind,
    },
    #[snafu(display("Forbidden {resource_kind}, cannot delete internal labels: {labels}"))]
    ForbiddenUnlabelKey {
        labels: String,
        resource_kind: ResourceKind,
    },
    #[snafu(display("Multiple nexuses not supported"))]
    MultipleNexuses {},
    #[snafu(display("Storage Error: {source}"))]
    Store { source: StoreError },
    #[snafu(display(
        "Storage Error: {kind} Config for Resource id {id} not committed to the store"
    ))]
    StoreDirty { kind: ResourceKind, id: String },
    #[snafu(display("Watch Config Not Found"))]
    WatchNotFound {},
    #[snafu(display("{kind} Resource to be watched does not exist"))]
    WatchResourceNotFound { kind: ResourceKind },
    #[snafu(display("Watch Already Exists"))]
    WatchAlreadyExists {},
    #[snafu(display("Conflicts with existing operation @ {id}/{kind} - please retry"))]
    Conflict { id: String, kind: ResourceKind },
    #[snafu(display("{kind} Resource pending deletion - please retry"))]
    Deleting { kind: ResourceKind },
    #[snafu(display(
        "Retried creation of resource id {id} kind {kind} with different parameters. Existing resource: {resource}, Request: {request}",
    ))]
    ReCreateMismatch {
        id: String,
        kind: ResourceKind,
        resource: String,
        request: String,
    },
    #[snafu(display("{kind} Resource id {id} needs to be reconciled. Please retry"))]
    NotReady { kind: ResourceKind, id: String },
    #[snafu(display(
        "{kind} Resource id {id} still in use{}",
        if matches!(kind, ResourceKind::Pool) { ", consider draining it first" } else { "" }
    ))]
    InUse { kind: ResourceKind, id: String },
    #[snafu(display("{kind} Resource id {id} already exists"))]
    AlreadyExists { kind: ResourceKind, id: String },
    #[snafu(display("Cannot remove the last replica '{replica}' of volume '{volume}'"))]
    LastReplica { replica: String, volume: String },
    #[snafu(display("Cannot remove the last healthy replica '{replica}' of volume '{volume}'"))]
    LastHealthyReplica { replica: String, volume: String },
    #[snafu(display("Replica count of Volume '{id}' is already '{count}'"))]
    ReplicaCountAchieved { id: String, count: u8 },
    #[snafu(display("Replica count only allowed to change by a maximum of one at a time"))]
    ReplicaChangeCount {},
    #[snafu(display(
        "Unable to increase replica count due to volume '{volume_id}' in state '{volume_state}'"
    ))]
    ReplicaIncrease {
        volume_id: String,
        volume_state: String,
    },
    #[snafu(display("Could not get rebuild history for nexus '{nexus_id}'"))]
    RebuildHistoryNotFound { nexus_id: String },
    #[snafu(display("No suitable replica removal candidates found for Volume '{id}'"))]
    ReplicaRemovalNoCandidates { id: String },
    #[snafu(display("Failed to create the desired number of replicas for Volume '{id}'"))]
    ReplicaCreateNumber { id: String },
    #[snafu(display("No online replicas are available for Volume '{id}'"))]
    NoOnlineReplicas { id: String },
    #[snafu(display("No healthy replicas are available for Volume '{id}'"))]
    NoHealthyReplicas { id: String },
    #[snafu(display("Pool not ready to take clone of snapshot '{id}'"))]
    NoSnapshotPools { id: String },
    #[snafu(display("Cannot scale down volume due to affinity group restrictions"))]
    RestrictedReplicaCount {},
    #[snafu(display("Entry with key '{key}' not found in the persistent store."))]
    StoreMissingEntry { key: String },
    #[snafu(display("The uuid '{uuid}' for kind '{kind}' is not valid."))]
    InvalidUuid { uuid: String, kind: ResourceKind },
    #[snafu(display(
        "Unable to start rebuild. Maximum number of rebuilds permitted is {max_rebuilds}"
    ))]
    MaxRebuilds { max_rebuilds: u32 },
    #[snafu(display("The api version: {api_version:?} is not valid"))]
    InvalidApiVersion { api_version: Option<ApiVersion> },
    #[snafu(display("The subsystem with nqn: {nqn} is not found, {details}"))]
    SubsystemNotFound { nqn: String, details: String },
    #[snafu(display("Can't add new path to subsystem with nqn: {nqn} as it is not present"))]
    ReplaceNqnNotFound { nqn: String },
    #[snafu(display(
        "The subsystem {path} has unexpected Nqn ({nqn}), expected ({expected_nqn})"
    ))]
    UnexpectedSubsystemNqn {
        nqn: String,
        expected_nqn: String,
        path: String,
    },
    #[snafu(display("The nqn couldnt be parsed"))]
    NvmeParseError {},
    #[snafu(display("Nvme connect failed: {details}"))]
    NvmeConnectError { details: String },
    #[snafu(display(
        "Remaining pool {pool_id} free space {free_space} not enough to online child '{child}' as we required {required}"
    ))]
    NoCapacityToOnline {
        pool_id: String,
        child: String,
        free_space: u64,
        required: u64,
    },
    #[snafu(display(
        "Replicas {replica_ids:?}, can't be resized due to required capacity ({required}) or state(Online) not met."
    ))]
    ResizeReplError {
        replica_ids: Vec<String>,
        required: u64,
    },
    #[snafu(display(
        "Service for request '{request}' for '{resource}' is unimplemented with '{source}'"
    ))]
    Unimplemented {
        resource: ResourceKind,
        request: String,
        source: tonic::Status,
    },
    #[snafu(display("Replica's {replica} snapshot was unexpectedly skipped"))]
    ReplicaSnapSkipped { replica: String },
    #[snafu(display("Replica's {replica} snapshot was unexpectedly not taken"))]
    ReplicaSnapMiss { replica: String },
    #[snafu(display("Failed to snapshot replicas {failed_replicas:?}"))]
    ReplicaSnapError {
        failed_replicas: Vec<(String, nix::errno::Errno)>,
    },
    #[snafu(display("The service is busy, cannot process request"))]
    ServiceBusy {},
    #[snafu(display("The service is shutdown, cannot process request"))]
    ServiceShutdown {},
    #[snafu(display("The snapshot is not created, and its parent volume is gone"))]
    SnapshotNotCreatedNoVolume {},
    #[snafu(display(
        "Reached maximum transactions for snapshot: {snap_id}, needs to be reconciled"
    ))]
    SnapshotMaxTransactions { snap_id: String },
    #[snafu(display("Cloned snapshot volumes must be thin provisioned"))]
    ClonedSnapshotVolumeThin {},
    #[snafu(display("Cloned snapshot volume must match the snapshot size"))]
    ClonedSnapshotVolumeSize {},
    #[snafu(display("Cloned snapshot volume only supported for 1 replica"))]
    ClonedSnapshotVolumeRepl {},
    #[snafu(display("The source snapshot is not created"))]
    SnapshotNotCreated {},
    #[snafu(display("Draining is not allowed without HA"))]
    DrainNotAllowedWhenHAisDisabled {},
    #[snafu(display("Target switchover is not allowed without HA"))]
    SwitchoverNotAllowedWhenHAisDisabled {},
    #[snafu(display(
        "An offline rebuild cannot be requested while the offline rebuild reconciler is disabled"
    ))]
    OfflineRebuildDisabled {},
    #[snafu(display(
        "Volume '{vol_id}' is published; rebuilds for a published volume are already driven \
        automatically and have no grace period to skip"
    ))]
    RebuildTriggerVolumePublished { vol_id: String },
    #[snafu(display("Volume '{vol_id}' is not degraded, so there is nothing to rebuild"))]
    RebuildTriggerVolumeNotDegraded { vol_id: String },
    #[snafu(display(
        "Volume '{vol_id}' cannot be rebuilt right now: it needs a healthy replica to copy \
        from and somewhere to put the replacement"
    ))]
    RebuildTriggerNotViable { vol_id: String },
    #[snafu(display(
        "Volume '{vol_id}' cannot be rebuilt right now because the configured rebuild limits \
        are reached; retry without 'now' to queue it, or with 'force' to start it anyway"
    ))]
    RebuildTriggerLimited { vol_id: String },
    #[snafu(display(
        "The volume would exceed the cluster capacity limit of {cluster_capacity_limit}B by {excess}B"
    ))]
    CapacityLimitExceeded {
        cluster_capacity_limit: u64,
        excess: u64,
    },
    #[snafu(display(
        "The number of healthy replicas does not match the expected replica count of volume '{id}'"
    ))]
    InsufficientHealthyReplicas { id: String },
    #[snafu(display(
        "Reached maximum snapshots limit {max_snapshots} for volume {volume_id}, delete unused snapshots to continue"))]
    SnapshotMaxLimit {
        max_snapshots: u32,
        volume_id: String,
    },
    #[snafu(display("Invalid property name '{property_name}' for the volume '{id}'"))]
    InvalidSetProperty { property_name: String, id: String },
    #[snafu(display(
        "The number of available snapshots for cloning ({snapshots}) does not match the number of replicas ({replicas}) for the clone volume '{id}'"
    ))]
    InsufficientSnapshotsForClone {
        snapshots: u8,
        replicas: u8,
        id: String,
    },
    #[snafu(display("Cannot set '{attribute}' on Replica '{replica}: {source}'"))]
    ReplicaSetPropertyFailed {
        attribute: String,
        replica: String,
        source: tonic::Status,
    },
    #[snafu(display("Invalid devlink, use a persistent devlink for pool creation"))]
    InvalidDevlink {},
    #[snafu(display("Pool {name} underlying disk exceeded max expandable size"))]
    DiskBeyondMaxSize { name: PoolId },
    #[snafu(display("Pool {name} underlying disk has not been extended"))]
    DiskNotExtended { name: PoolId },
    #[snafu(display("Pool {name} underlying disk rescan failed"))]
    DiskRescanFailed { name: PoolId },
    #[snafu(display(
        "Cannot purge pool {pool_id}: pool state is {state}, purge only allowed when state is Offline or Unknown",
    ))]
    PoolStateNotOfflineOrUnknown { pool_id: PoolId, state: PoolStatus },

    #[snafu(display(
        "Cannot purge pool {pool_id}: pool must be cordoned for replicas and snapshots first",
    ))]
    PoolNotCordonedForPurge { pool_id: PoolId },

    #[snafu(display(
        "Cannot purge pool {pool_id}: pool cordon must block both replicas and snapshots scheduling",
    ))]
    PoolCordonInsufficientForPurge { pool_id: PoolId },

    #[snafu(display(
        "Cannot purge pool {pool_id}: pool has {replica_count} replica(s), accept=true required",
    ))]
    PoolPurgeAcceptRequired {
        pool_id: PoolId,
        replica_count: usize,
    },

    #[snafu(display(
        "Cannot purge pool {pool_id}: {volume_count} volume(s) would lose their last healthy replica, accept_volume_loss=true required",
    ))]
    PoolPurgeVolumeLossAcceptRequired {
        pool_id: PoolId,
        volume_count: usize,
        volume_loss: VolumeLossInfo,
    },

    #[snafu(display(
        "Cannot purge pool {pool_id}: {snapshot_count} snapshot(s) would lose their last replica snapshot, accept_snapshot_loss=true required",
    ))]
    PoolPurgeSnapshotLossAcceptRequired {
        pool_id: PoolId,
        snapshot_count: usize,
        snapshot_loss: SnapshotLossInfo,
    },

    #[snafu(display("Cannot delete node {node_id}: node is online"))]
    NodeIsOnline { node_id: NodeId },

    #[snafu(display("Cannot delete node {node_id}: node must be cordoned first"))]
    NodeNotCordoned { node_id: NodeId },

    #[snafu(display(
        "Cannot delete node {node_id}: node has resources. purge=true required to delete all resources"
    ))]
    NodeHasResources { node_id: NodeId },

    #[snafu(display(
        "Cannot delete node {node_id}: node has {pool_count} pool(s), accept=true required"
    ))]
    NodePurgeAcceptRequired { node_id: NodeId, pool_count: usize },

    #[snafu(display(
        "Cannot delete node {node_id}: {volume_count} volume(s) across {pool_count} pool(s) would lose their last healthy replica, accept_volume_loss=true required"
    ))]
    NodePurgeVolumeLossAcceptRequired {
        node_id: NodeId,
        pool_count: usize,
        volume_count: usize,
        volume_loss: VolumeLossInfo,
    },

    #[snafu(display(
        "Cannot delete node {node_id}: {snapshot_count} snapshot(s) across {pool_count} pool(s) would lose their last replica snapshot, accept_snapshot_loss=true required"
    ))]
    NodePurgeSnapshotLossAcceptRequired {
        node_id: NodeId,
        pool_count: usize,
        snapshot_count: usize,
        snapshot_loss: SnapshotLossInfo,
    },
    #[snafu(display("Failed to create pool: {diag}"))]
    PoolCreateError {
        diag: PoolDiag,
        code: tonic::Code,
        kind: ReplyErrorKind,
    },
    #[snafu(display("No changes on existing policy on ongoing drain of {name}"))]
    NoPolicyUpdateOnDrain { name: PoolId },
    #[snafu(display("Cannot update policy, Pool {name} is already in a {phase} state"))]
    AlreadyTerminal { name: PoolId, phase: DrainPhase },
    #[snafu(display("Cannot update {name} drain spec as its already in Draining state"))]
    PoolAlreadyDraining { name: PoolId },
    #[snafu(display("Either one of unsafe evict option can be used"))]
    UnsafeEvictPolicyConflict {},
    #[snafu(display("Volume is waiting for one of its replicas to move"))]
    VolumeReplicaMoveInProgress {},
}

impl SvcError {
    /// Get comparable [`tonic::Code`].
    /// todo: use existing conversion Self->ReplyError->tonic instead.
    pub fn tonic_code(&self) -> tonic::Code {
        match self {
            Self::NotFound { .. } => tonic::Code::NotFound,
            Self::NexusNotFound { .. } => tonic::Code::NotFound,
            Self::NexusResizeStatusUnknown { .. } => tonic::Code::Unknown,
            Self::PoolNotFound { .. } => tonic::Code::NotFound,
            Self::DrClusterPairNotFound { .. } => tonic::Code::NotFound,
            Self::InvalidDrClusterPair { .. } => tonic::Code::InvalidArgument,
            Self::DrVolumeNotFound { .. } => tonic::Code::NotFound,
            Self::DrPointNotFound { .. } => tonic::Code::NotFound,
            Self::DrNotReady { .. } => tonic::Code::Unavailable,
            Self::DrMoverNotRegistered { .. } => tonic::Code::Unavailable,
            Self::DrMoverUnauthenticated { .. } => tonic::Code::Unauthenticated,
            Self::DrForceRequired { .. } => tonic::Code::FailedPrecondition,
            Self::DrUnimplemented { .. } => tonic::Code::Unimplemented,
            Self::InvalidDrVolume { .. } => tonic::Code::InvalidArgument,
            Self::DrStore { transient, .. } => match transient {
                true => tonic::Code::Unavailable,
                false => tonic::Code::FailedPrecondition,
            },
            Self::ReplicaNotFound { .. } => tonic::Code::NotFound,
            Self::PoolNotLoaded { .. } => tonic::Code::FailedPrecondition,
            Self::ChildNotFound { .. } => tonic::Code::NotFound,
            Self::AlreadyExists { .. } => tonic::Code::AlreadyExists,
            Self::GrpcRequestError { source, .. } => source.code(),
            Self::GrpcConnectTimeout { .. } => tonic::Code::DeadlineExceeded,
            Self::GrpcConnect { .. } => tonic::Code::Unavailable,
            Self::GrpcUdsConnect { .. } => tonic::Code::Unavailable,
            Self::GrpcTlsRequired { .. } => tonic::Code::FailedPrecondition,
            Self::Internal { .. } => tonic::Code::Internal,
            Self::Unimplemented { .. } => tonic::Code::Unimplemented,
            Self::RestrictedReplicaCount { .. } => tonic::Code::FailedPrecondition,
            Self::ReplicaSetPropertyFailed { .. } => tonic::Code::DataLoss,
            Self::ReplaceNqnNotFound { .. } => tonic::Code::FailedPrecondition,
            Self::PoolCreateError { code, .. } => *code,
            Self::MaxRebuilds { .. } => tonic::Code::OutOfRange,
            Self::NoPolicyUpdateOnDrain { .. } => tonic::Code::InvalidArgument,
            Self::AlreadyTerminal { .. } => tonic::Code::FailedPrecondition,
            Self::PoolAlreadyDraining { .. } => tonic::Code::FailedPrecondition,
            Self::UnsafeEvictPolicyConflict { .. } => tonic::Code::InvalidArgument,
            Self::VolumeReplicaMoveInProgress { .. } => tonic::Code::FailedPrecondition,
            _ => tonic::Code::Internal,
        }
    }
    /// Get comparable [`tonic::Code`] and [`nix::Error`].
    /// # NOTE
    /// The `nix::Error` is retrievable only if the io-engine set the errno metadata field.
    pub fn tonic_errno(&self) -> (tonic::Code, nix::Error) {
        match self {
            Self::GrpcRequestError { source, .. } => {
                let errno = match source.metadata().get("errno") {
                    None => "",
                    Some(x) => x.to_str().unwrap_or(""),
                };
                let errno = nix::Error::from_raw(errno.parse().unwrap_or(1));
                (source.code(), errno)
            }
            _ => (self.tonic_code(), nix::Error::EPERM),
        }
    }
    /// Get the full error chain as a string for the [`tonic::transport::Error`].
    /// If the `tracing` level is set to `TRACE`, the debug representation
    /// of the error is returned instead.
    pub fn tonic_chain(error: &tonic::transport::Error) -> String {
        if tracing::enabled!(tracing::Level::TRACE) {
            return format!("{error:?}");
        }

        let mut chain = error.to_string();
        let mut source = error.source();
        while let Some(error) = source {
            let error_string = error.to_string();
            if !chain.contains(&error_string) {
                chain.push_str(": ");
                chain.push_str(&error_string);
            }
            source = error.source();
        }
        chain
    }
}

impl From<StoreError> for SvcError {
    fn from(source: StoreError) -> Self {
        match source {
            StoreError::MissingEntry { key } => SvcError::StoreMissingEntry { key },
            _ => SvcError::Store { source },
        }
    }
}

impl From<NvmeNqnParseError> for SvcError {
    fn from(_: NvmeNqnParseError) -> Self {
        Self::NvmeParseError {}
    }
}

impl From<NotEnough> for SvcError {
    fn from(source: NotEnough) -> Self {
        Self::NotEnoughResources { source }
    }
}

impl From<SvcError> for ReplyError {
    fn from(error: SvcError) -> Self {
        #[allow(deprecated)]
        let source = error.description();
        let source = format!("{source}: {error}");
        let extra = error.parent_full_string();

        match error {
            SvcError::StoreDirty { kind, .. } => ReplyError {
                kind: ReplyErrorKind::FailedPersist,
                resource: kind,
                source,
                extra,
            },
            SvcError::NotShared { kind, .. } => ReplyError {
                kind: ReplyErrorKind::NotShared,
                resource: kind,
                source,
                extra,
            },
            SvcError::AlreadyShared { kind, .. } => ReplyError {
                kind: ReplyErrorKind::AlreadyShared,
                resource: kind,
                source,
                extra,
            },
            SvcError::InvalidShareProtocol { kind, .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: kind,
                source,
                extra,
            },
            SvcError::ChildNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Child,
                source,
                extra,
            },
            SvcError::ChildAlreadyExists { .. } => ReplyError {
                kind: ReplyErrorKind::AlreadyExists,
                resource: ResourceKind::Child,
                source,
                extra,
            },
            SvcError::InUse { kind, id } => ReplyError {
                kind: ReplyErrorKind::InUse,
                resource: kind,
                source,
                extra: format!("id: {id}"),
            },
            SvcError::AlreadyExists { kind, id } => ReplyError {
                kind: ReplyErrorKind::AlreadyExists,
                resource: kind,
                source,
                extra: format!("id: {id}"),
            },
            SvcError::NotReady { ref kind, .. } => ReplyError {
                kind: ReplyErrorKind::Unavailable,
                resource: kind.clone(),
                source,
                extra,
            },
            SvcError::Conflict { .. } => ReplyError {
                kind: ReplyErrorKind::Conflict,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::Deleting { kind } => ReplyError {
                kind: ReplyErrorKind::Deleting,
                resource: kind,
                source,
                extra,
            },
            SvcError::ReCreateMismatch {
                id: _, ref kind, ..
            } => ReplyError {
                kind: ReplyErrorKind::Conflict,
                resource: kind.clone(),
                source,
                extra,
            },
            SvcError::GetNode { source, .. } => source,
            SvcError::GetNodes { source } => source,
            SvcError::GrpcRequestError {
                source,
                request,
                resource,
            } => grpc_to_reply_error(SvcError::GrpcRequestError {
                source,
                request,
                resource,
            }),

            SvcError::InvalidArguments { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },

            SvcError::UpgradeRequiredToRebuild { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },

            SvcError::NodeNotOnline { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::NodeGrpcEndpoint { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::NoNodes { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::CordonedNode { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::CordonLabel { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::CordonResources { kind, .. } => ReplyError {
                kind: ReplyErrorKind::AlreadyExists,
                resource: kind,
                source,
                extra,
            },

            SvcError::UncordonResources { kind, .. } => ReplyError {
                kind: ReplyErrorKind::AlreadyExists,
                resource: kind,
                source,
                extra,
            },

            SvcError::LabelsExists {
                resource, conflict, ..
            } => ReplyError {
                kind: if conflict {
                    ReplyErrorKind::FailedPrecondition
                } else {
                    ReplyErrorKind::AlreadyExists
                },
                resource,
                source,
                extra,
            },

            SvcError::LabelNotFound { resource, .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource,
                source,
                extra,
            },

            SvcError::UncordonLabel { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::GrpcConnectTimeout { .. } => ReplyError {
                kind: ReplyErrorKind::Timeout,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::GrpcConnectUri { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::GrpcConnect { .. } => ReplyError {
                kind: ReplyErrorKind::Unavailable,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::GrpcTlsRequired { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },

            SvcError::NotEnoughResources { source: rsource } => ReplyError {
                kind: ReplyErrorKind::ResourceExhausted,
                resource: match rsource {
                    NotEnough::OfPools { .. } => ResourceKind::Pool,
                    NotEnough::OfReplicas { .. } => ResourceKind::Replica,
                    NotEnough::OfNexuses { .. } => ResourceKind::Nexus,
                    NotEnough::OfNodes { .. } => ResourceKind::Node,
                    NotEnough::PoolFree {} => ResourceKind::Pool,
                },
                source,
                extra,
            },
            SvcError::JsonRpcDeserialise { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::JsonGrpc,
                source,
                extra,
            },
            SvcError::Store { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPersist,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::StoreMissingEntry { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::JsonRpc { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::JsonGrpc,
                source,
                extra,
            },
            SvcError::NodeNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::PoolNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::DrClusterPairNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::DrClusterPair,
                source,
                extra,
            },
            SvcError::InvalidDrClusterPair { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::DrClusterPair,
                source,
                extra,
            },
            SvcError::DrVolumeNotFound { .. } | SvcError::DrPointNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::DrVolume,
                source,
                extra,
            },
            SvcError::DrNotReady { .. } => ReplyError {
                kind: ReplyErrorKind::Unavailable,
                resource: ResourceKind::DrVolume,
                source,
                extra,
            },
            SvcError::DrMoverNotRegistered { .. } => ReplyError {
                kind: ReplyErrorKind::Unavailable,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::DrMoverUnauthenticated { .. } => ReplyError {
                kind: ReplyErrorKind::Unauthenticated,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::DrForceRequired { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::DrVolume,
                source,
                extra,
            },
            SvcError::DrUnimplemented { .. } => ReplyError {
                kind: ReplyErrorKind::Unimplemented,
                resource: ResourceKind::DrVolume,
                source,
                extra,
            },
            SvcError::InvalidDrVolume { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::DrVolume,
                source,
                extra,
            },
            // A store that could not answer is worth asking again; one that refused, or
            // that the pair cannot reach at all, is not until the pair changes.
            SvcError::DrStore { transient, .. } => ReplyError {
                kind: match transient {
                    true => ReplyErrorKind::Unavailable,
                    false => ReplyErrorKind::FailedPrecondition,
                },
                resource: ResourceKind::DrClusterPair,
                source,
                extra,
            },
            SvcError::PoolNotLoaded { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::InvalidPoolDeviceNum { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::ReplicaNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Replica,
                source,
                extra,
            },
            SvcError::NexusNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Nexus,
                source,
                extra,
            },
            SvcError::NotFound { ref kind, .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: kind.clone(),
                source,
                extra,
            },
            SvcError::PendingCreation { ref kind, .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: kind.clone(),
                source,
                extra,
            },
            SvcError::PendingDeletion { ref kind, .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: kind.clone(),
                source,
                extra,
            },
            SvcError::VolumeNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::VolumeNotPublished { .. } => ReplyError {
                kind: ReplyErrorKind::NotPublished,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::VolumeAlreadyPublished { .. } => ReplyError {
                kind: ReplyErrorKind::AlreadyPublished,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::VolumeAccessModeConflict { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::VolumePublishCtxDiffer { .. } => ReplyError {
                kind: ReplyErrorKind::PublishedCtxDiffer,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::VolumePublishSingle { .. } => ReplyError {
                kind: ReplyErrorKind::FrontendLimitExceeded,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::FrontendNodeNotAllowed { .. } => ReplyError {
                kind: ReplyErrorKind::PermissionDenied,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::WatchResourceNotFound { kind } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: kind,
                source,
                extra,
            },
            SvcError::WatchNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Watch,
                source,
                extra,
            },
            SvcError::WatchAlreadyExists { .. } => ReplyError {
                kind: ReplyErrorKind::AlreadyExists,
                resource: ResourceKind::Watch,
                source,
                extra,
            },
            SvcError::InvalidFilter { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::Internal { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::InvalidLabel { resource_kind, .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: resource_kind,
                source,
                extra,
            },
            SvcError::ForbiddenUnlabelKey { resource_kind, .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: resource_kind,
                source,
                extra,
            },
            SvcError::MultipleNexuses { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::LastReplica { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::LastHealthyReplica { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::ReplicaCountAchieved { .. } => ReplyError {
                kind: ReplyErrorKind::ReplicaCountAchieved,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::ReplicaChangeCount { .. } => ReplyError {
                kind: ReplyErrorKind::ReplicaChangeCount,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::ReplicaIncrease { .. } => ReplyError {
                kind: ReplyErrorKind::ReplicaIncrease,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::RebuildHistoryNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::Nexus,
                source,
                extra,
            },
            SvcError::ReplicaRemovalNoCandidates { .. } => ReplyError {
                kind: ReplyErrorKind::ReplicaChangeCount,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::NoOnlineReplicas { .. } => ReplyError {
                kind: ReplyErrorKind::VolumeNoReplicas,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::NoHealthyReplicas { .. } => ReplyError {
                kind: ReplyErrorKind::VolumeNoReplicas,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::NoSnapshotPools { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::VolumeSnapshotClone,
                source,
                extra,
            },
            SvcError::VolSnapshotPools { code, kind, .. } => ReplyError {
                kind: code.into(),
                resource: kind,
                source,
                extra,
            },
            SvcError::ReplicaCreateNumber { .. } => ReplyError {
                kind: ReplyErrorKind::ReplicaCreateNumber,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::InvalidUuid { ref kind, .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: kind.clone(),
                source,
                extra,
            },
            SvcError::MaxRebuilds { .. } => ReplyError {
                kind: ReplyErrorKind::ResourceExhausted,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::InvalidApiVersion { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::SubsystemNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::NvmeSubsystem,
                source,
                extra,
            },
            SvcError::ReplaceNqnNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::NvmePath,
                source,
                extra,
            },
            SvcError::UnexpectedSubsystemNqn { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::NvmeSubsystem,
                source,
                extra,
            },
            SvcError::NvmeParseError { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::NvmePath,
                source,
                extra,
            },
            SvcError::GrpcUdsConnect { .. } => ReplyError {
                kind: ReplyErrorKind::Unavailable,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::NvmeConnectError { .. } => ReplyError {
                kind: ReplyErrorKind::Aborted,
                resource: ResourceKind::NvmeSubsystem,
                source,
                extra,
            },
            SvcError::NoCapacityToOnline { .. } => ReplyError {
                kind: ReplyErrorKind::ResourceExhausted,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            // We won't ever return this error code back though?
            SvcError::NexusResizeStatusUnknown { .. } => ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::Nexus,
                source,
                extra,
            },
            SvcError::ResizeReplError { .. } => ReplyError {
                kind: ReplyErrorKind::ResourceExhausted,
                resource: ResourceKind::Replica,
                source,
                extra,
            },
            SvcError::VolumeResizeSize { .. } => ReplyError {
                kind: ReplyErrorKind::NotAcceptable,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::Unimplemented { resource, .. } => ReplyError {
                kind: ReplyErrorKind::Unimplemented,
                resource,
                source,
                extra,
            },
            SvcError::AffinityGroupNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::AffinityGroup,
                source,
                extra,
            },
            SvcError::RestrictedReplicaCount { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::ReplicaSnapSkipped { .. } => ReplyError {
                kind: ReplyErrorKind::Aborted,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::ReplicaSnapMiss { .. } => ReplyError {
                kind: ReplyErrorKind::Aborted,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::ReplicaSnapError { .. } => ReplyError {
                kind: ReplyErrorKind::Aborted,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::VolSnapshotNotFound { .. } => ReplyError {
                kind: ReplyErrorKind::NotFound,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::InvalidSnapshotSource { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::SnapshotNotCreatedNoVolume { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::ServiceBusy {} => ReplyError {
                kind: ReplyErrorKind::Aborted,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::ServiceShutdown {} => ReplyError {
                kind: ReplyErrorKind::Unavailable,
                resource: ResourceKind::Unknown,
                source,
                extra,
            },
            SvcError::SnapshotMaxTransactions { .. } => ReplyError {
                kind: ReplyErrorKind::DeadlineExceeded,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::ClonedSnapshotVolumeRepl {} => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::VolumeSnapshotClone,
                source,
                extra,
            },
            SvcError::ClonedSnapshotVolumeSize {} => ReplyError {
                kind: ReplyErrorKind::OutOfRange,
                resource: ResourceKind::VolumeSnapshotClone,
                source,
                extra,
            },
            SvcError::DiskBeyondMaxSize { .. } => ReplyError {
                kind: ReplyErrorKind::OutOfRange,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::DiskNotExtended { .. } => ReplyError {
                kind: ReplyErrorKind::DiskNotExtended,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::DiskRescanFailed { .. } => ReplyError {
                kind: ReplyErrorKind::DiskRescanFailed,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::ClonedSnapshotVolumeThin {} => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::VolumeSnapshotClone,
                source,
                extra,
            },
            SvcError::SnapshotNotCreated {} => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::DrainNotAllowedWhenHAisDisabled {} => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::SwitchoverNotAllowedWhenHAisDisabled {} => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Nexus,
                source,
                extra,
            },
            SvcError::OfflineRebuildDisabled {} => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::RebuildTriggerVolumePublished { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::RebuildTriggerVolumeNotDegraded { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::RebuildTriggerNotViable { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::RebuildTriggerLimited { .. } => ReplyError {
                kind: ReplyErrorKind::ResourceExhausted,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::CapacityLimitExceeded { .. } => ReplyError {
                kind: ReplyErrorKind::CapacityLimitExceeded,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::InsufficientHealthyReplicas { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::SnapshotMaxLimit { .. } => ReplyError {
                kind: ReplyErrorKind::OutOfRange,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::InvalidSetProperty { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
            SvcError::InsufficientSnapshotsForClone { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::VolumeSnapshot,
                source,
                extra,
            },
            SvcError::ReplicaSetPropertyFailed { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPersist,
                resource: ResourceKind::Replica,
                source,
                extra,
            },
            SvcError::InvalidDevlink { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Block,
                source,
                extra,
            },
            SvcError::PoolStateNotOfflineOrUnknown { .. } => ReplyError {
                kind: ReplyErrorKind::PoolNotPurgeable,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::PoolNotCordonedForPurge { .. } => ReplyError {
                kind: ReplyErrorKind::PoolNotCordoned,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::PoolCordonInsufficientForPurge { .. } => ReplyError {
                kind: ReplyErrorKind::PoolCordonInsufficient,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::PoolPurgeAcceptRequired { .. } => ReplyError {
                kind: ReplyErrorKind::PoolPurgeAcceptRequired,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::PoolPurgeVolumeLossAcceptRequired { .. } => ReplyError {
                kind: ReplyErrorKind::PoolPurgeVolumeLossAcceptRequired,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::PoolPurgeSnapshotLossAcceptRequired { .. } => ReplyError {
                kind: ReplyErrorKind::PoolPurgeSnapshotLossAcceptRequired,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::NodeIsOnline { .. } => ReplyError {
                kind: ReplyErrorKind::NodeIsOnline,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::NodeNotCordoned { .. } => ReplyError {
                kind: ReplyErrorKind::NodeNotCordoned,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::NodeHasResources { .. } => ReplyError {
                kind: ReplyErrorKind::NodeHasResources,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::NodePurgeAcceptRequired { .. } => ReplyError {
                kind: ReplyErrorKind::NodePurgeAcceptRequired,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::NodePurgeVolumeLossAcceptRequired { .. } => ReplyError {
                kind: ReplyErrorKind::NodePurgeVolumeLossAcceptRequired,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::NodePurgeSnapshotLossAcceptRequired { .. } => ReplyError {
                kind: ReplyErrorKind::NodePurgeSnapshotLossAcceptRequired,
                resource: ResourceKind::Node,
                source,
                extra,
            },
            SvcError::PoolCreateError { kind, .. } => ReplyError {
                kind,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::NoPolicyUpdateOnDrain { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::AlreadyTerminal { .. } => ReplyError {
                kind: ReplyErrorKind::NotAcceptable,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::PoolAlreadyDraining { .. } => ReplyError {
                kind: ReplyErrorKind::NotAcceptable,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::UnsafeEvictPolicyConflict { .. } => ReplyError {
                kind: ReplyErrorKind::InvalidArgument,
                resource: ResourceKind::Pool,
                source,
                extra,
            },
            SvcError::VolumeReplicaMoveInProgress { .. } => ReplyError {
                kind: ReplyErrorKind::FailedPrecondition,
                resource: ResourceKind::Volume,
                source,
                extra,
            },
        }
    }
}

impl From<SvcError> for grpc::operations::pool::traits::PoolCreateError {
    fn from(error: SvcError) -> Self {
        match &error {
            SvcError::PoolCreateError { diag, .. } => Self {
                diag: Some(diag.clone()),
                error: error.into(),
            },
            _error => Self {
                diag: None,
                error: error.into(),
            },
        }
    }
}

fn tonic_to_kind(code: tonic::Code) -> ReplyErrorKind {
    use tonic::Code;
    match code {
        Code::Ok => ReplyErrorKind::Internal,
        Code::Cancelled => ReplyErrorKind::Cancelled,
        Code::Unknown => ReplyErrorKind::Internal,
        Code::InvalidArgument => ReplyErrorKind::InvalidArgument,
        Code::DeadlineExceeded => ReplyErrorKind::DeadlineExceeded,
        Code::NotFound => ReplyErrorKind::NotFound,
        Code::AlreadyExists => ReplyErrorKind::AlreadyExists,
        Code::PermissionDenied => ReplyErrorKind::PermissionDenied,
        Code::ResourceExhausted => ReplyErrorKind::ResourceExhausted,
        Code::FailedPrecondition => ReplyErrorKind::FailedPrecondition,
        Code::Aborted => ReplyErrorKind::Aborted,
        Code::OutOfRange => ReplyErrorKind::OutOfRange,
        Code::Unimplemented => ReplyErrorKind::Unimplemented,
        Code::Internal => ReplyErrorKind::Internal,
        Code::Unavailable => ReplyErrorKind::Unavailable,
        Code::DataLoss => ReplyErrorKind::Internal,
        Code::Unauthenticated => ReplyErrorKind::Unauthenticated,
    }
}

fn grpc_to_reply_error(error: SvcError) -> ReplyError {
    match error {
        SvcError::GrpcRequestError {
            source,
            request,
            resource,
        } => {
            let extra = format!("{request}::{source}");
            ReplyError {
                kind: tonic_to_kind(source.code()),
                resource,
                source: format!(
                    "SvcError :: GrpcRequestError: {request}: {}",
                    source.message()
                ),
                extra,
            }
        }
        _ => unreachable!("Expected a GrpcRequestError!"),
    }
}

/// Not enough resources available
#[derive(Debug, Snafu)]
#[allow(missing_docs)]
pub enum NotEnough {
    #[snafu(display("Not enough suitable pools available, {}/{}", have, need))]
    OfPools { have: u64, need: u64 },
    #[snafu(display("Not enough replicas available, {}/{}", have, need))]
    OfReplicas { have: u64, need: u64 },
    #[snafu(display("Not enough nexuses available, {}/{}", have, need))]
    OfNexuses { have: u64, need: u64 },
    #[snafu(display("Not enough nodes available, {}/{}", have, need))]
    OfNodes { have: u64, need: u64 },
    #[snafu(display("Not enough free space in the pool"))]
    PoolFree {},
}

#[cfg(test)]
mod tests {
    use super::*;

    /// csi-addons retries a failed precondition on promote with `force` of its own
    /// accord, so "not yet" must never be answered as one.
    #[test]
    fn dr_not_yet_is_not_a_failed_precondition() {
        let not_ready = || SvcError::DrNotReady {
            vol_id: "volume".to_string(),
            operation: "promote".to_string(),
            reason: "the peer has not drained".to_string(),
        };
        assert_eq!(not_ready().tonic_code(), tonic::Code::Unavailable);
        assert_eq!(
            ReplyError::from(not_ready()).kind,
            ReplyErrorKind::Unavailable
        );

        let force_required = || SvcError::DrForceRequired {
            vol_id: "volume".to_string(),
            operation: "promote".to_string(),
            reason: "the peer's newest point cannot be reached".to_string(),
        };
        assert_eq!(
            force_required().tonic_code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            ReplyError::from(force_required()).kind,
            ReplyErrorKind::FailedPrecondition
        );
    }
}
