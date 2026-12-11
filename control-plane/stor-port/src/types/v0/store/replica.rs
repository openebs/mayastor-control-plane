//! Definition of replica types that can be saved to the persistent store.

use crate::{
    types::v0::{
        openapi::models,
        store::{
            definitions::{ObjectKey, StorableObject, StorableObjectType},
            SpecStatus, SpecTransaction,
        },
        transport::{
            self, CreateReplica, HostNqn, NexusId, PoolId, PoolUuid, Protocol, ReplicaId,
            ReplicaKind, ReplicaName, ReplicaOwners, ReplicaShareProtocol, SnapshotCloneSpecParams,
            VolumeId,
        },
    },
    IntoOption,
};
use pstor::ApiVersion;
use serde::{Deserialize, Serialize};

/// Replica information
#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Replica {
    /// Current state of the replica.
    pub state: Option<ReplicaState>,
    /// Desired replica specification.
    pub spec: ReplicaSpec,
}

/// Runtime state of a replica.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone, Default)]
pub struct ReplicaState {
    /// Replica information.
    pub replica: transport::Replica,
}

impl From<transport::Replica> for ReplicaState {
    fn from(replica: transport::Replica) -> Self {
        Self { replica }
    }
}

/// Key used by the store to uniquely identify a ReplicaState structure.
pub struct ReplicaStateKey(ReplicaId);

impl ObjectKey for ReplicaStateKey {
    type Kind = StorableObjectType;

    fn version(&self) -> ApiVersion {
        ApiVersion::V0
    }

    fn key_type(&self) -> StorableObjectType {
        StorableObjectType::ReplicaState
    }

    fn key_uuid(&self) -> String {
        self.0.to_string()
    }
}

impl StorableObject for ReplicaState {
    type Key = ReplicaStateKey;

    fn key(&self) -> Self::Key {
        ReplicaStateKey(self.replica.uuid.clone())
    }
}

/// User specification of a replica.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
pub struct ReplicaSpec {
    /// name of the replica
    pub name: ReplicaName,
    /// uuid of the replica
    pub uuid: ReplicaId,
    /// Actual size of the replica, containing both data and metadata.
    /// This is the size of the replica on disk, barring any cluster-sized adjustments.
    pub size: u64,
    /// Size of the volume owning the replica, if any. This is the user/data size of the replica.
    /// On previous versions the replica and snapshot spec size was the same.
    #[serde(default, skip_serializing_if = "super::is_opt_default")]
    pub vol_size: Option<u64>,
    /// The actual replica size may differ from the replica size due to cluster size adjustements.
    /// This is the actual size of the replica on disk, including any cluster-sized adjustments.
    #[serde(default, skip_serializing_if = "super::is_opt_default")]
    pub actual_size: Option<u64>,
    /// Reference of a pool that the replica should live on.
    pub pool: PoolRef,
    /// Protocol used for exposing the replica.
    pub share: Protocol,
    /// Thin provisioning.
    pub thin: bool,
    /// The status that the replica should eventually achieve.
    pub status: ReplicaSpecStatus,
    /// Managed by our control plane
    pub managed: bool,
    /// Owner Resource
    pub owners: ReplicaOwners,
    /// Record of the operation in progress
    pub operation: Option<ReplicaOperationState>,
    /// List of host nqn's allowed to connect to the shared replica target.
    #[serde(default)]
    pub allowed_hosts: Vec<HostNqn>,
    #[serde(default, skip_serializing_if = "super::is_opt_default")]
    pub kind: Option<ReplicaKind>,
    /// Data encryption.
    #[serde(default)]
    pub encrypted: bool,
    /// Set when the replica was created as a pool drain spare.
    #[serde(skip_serializing_if = "super::is_opt_default")]
    pub spare: Option<transport::ReplicaSpareInfo>,
}

impl ReplicaSpec {
    /// Get the pool name.
    pub fn pool_name(&self) -> &PoolId {
        self.pool.pool_name()
    }
    /// Check if this replica is owned by the volume.
    pub fn owned_by(&self, id: &VolumeId) -> bool {
        self.owners.owned_by(id)
    }
    /// Check if this replica is owned by any of the nexus in volume spec.
    pub fn owned_by_nexus(&self, nexus_id: &[&NexusId]) -> bool {
        self.owners
            .nexuses()
            .iter()
            .any(|owner| nexus_id.contains(&owner))
    }
    /// Total size of the replica, which may be larger than the volume's requested size
    /// since it will contain both data+metadata.
    pub fn size(&self) -> u64 {
        self.size
    }
    /// Actual size of the replica on disk, including cluster-sized adjustments.
    pub fn actual_size(&self) -> Option<u64> {
        self.actual_size
    }
    /// Size of the volume owning the replica.
    pub fn vol_size(&self) -> u64 {
        self.vol_size.unwrap_or(self.size)
    }
    /// Returns true if replica is owned by volume.
    pub fn owned_by_volume(&self) -> bool {
        self.owners.volume().is_some()
    }
    /// Returns the volume owner if applicable.
    pub fn volume_owner(&self) -> Option<&VolumeId> {
        self.owners.volume()
    }
    /// Returns true if replica is a spare of ongoing pool drain.
    pub fn is_spare(&self) -> bool {
        self.spare.is_some()
    }
}

/// Reference of a pool.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
#[serde(untagged)]
pub enum PoolRef {
    /// Name referenced pool.
    Named(PoolId),
    /// Uuid and name referenced pool.
    Uuid(PoolId, PoolUuid),
}

impl Default for PoolRef {
    fn default() -> Self {
        Self::Named("".into())
    }
}

impl PoolRef {
    /// Get the pool name.
    pub fn pool_name(&self) -> &PoolId {
        match &self {
            PoolRef::Named(name) => name,
            PoolRef::Uuid(name, _) => name,
        }
    }

    /// Get the pool uuid.
    pub fn pool_uuid(&self) -> Option<PoolUuid> {
        match &self {
            PoolRef::Named(_) => None,
            PoolRef::Uuid(_, uuid) => Some(uuid.clone()),
        }
    }
}

#[cfg(test)]
mod tests_deserializer {
    use super::*;
    use crate::types::v0::transport::{ReplicaStatus, VolumeId};

    #[test]
    fn test_replica_spec_deserializer() {
        struct Test<'a> {
            input: &'a str,
            expected: ReplicaSpec,
        }
        let tests: Vec<Test> = vec![
            Test {
                input: r#"{"name":"30b1a62e-4301-445b-88af-125eca1dcc6d","uuid":"30b1a62e-4301-445b-88af-125eca1dcc6d", "size":10485761,"pool":"pool-1","share":"none","thin":false,"status":{"Created":"online"},"managed":true,"owners":{"volume":"ec4e66fd-3b33-4439-b504-d49aba53da26","disown_all":false},"operation":null}"#,
                expected: ReplicaSpec {
                    name: "30b1a62e-4301-445b-88af-125eca1dcc6d".into(),
                    uuid: ReplicaId::try_from("30b1a62e-4301-445b-88af-125eca1dcc6d").unwrap(),
                    size: 10485761,
                    vol_size: None,
                    actual_size: None,
                    pool: PoolRef::Named("pool-1".into()),
                    share: Protocol::None,
                    thin: false,
                    status: ReplicaSpecStatus::Created(ReplicaStatus::Online),
                    managed: true,
                    owners: ReplicaOwners::new(
                        Some(VolumeId::try_from("ec4e66fd-3b33-4439-b504-d49aba53da26").unwrap()),
                        vec![],
                    ),
                    operation: None,
                    allowed_hosts: vec![],
                    kind: None,
                    encrypted: false,
                    spare: None,
                },
            },
            Test {
                input: r#"{"name":"30b1a62e-4301-445b-88af-125eca1dcc6d","uuid":"30b1a62e-4301-445b-88af-125eca1dcc6d", "size":10485761,"pool":["pool-1","22ca10d3-4f2b-4b95-9814-9181c025cc1a"],"share":"none","thin":false,"status":{"Created":"online"},"managed":true,"owners":{"volume":"ec4e66fd-3b33-4439-b504-d49aba53da26","disown_all":false},"operation":null}"#,
                expected: ReplicaSpec {
                    name: "30b1a62e-4301-445b-88af-125eca1dcc6d".into(),
                    uuid: ReplicaId::try_from("30b1a62e-4301-445b-88af-125eca1dcc6d").unwrap(),
                    size: 10485761,
                    vol_size: None,
                    actual_size: None,
                    pool: PoolRef::Uuid(
                        "pool-1".into(),
                        PoolUuid::try_from("22ca10d3-4f2b-4b95-9814-9181c025cc1a").unwrap(),
                    ),
                    share: Protocol::None,
                    thin: false,
                    status: ReplicaSpecStatus::Created(ReplicaStatus::Online),
                    managed: true,
                    owners: ReplicaOwners::new(
                        Some(VolumeId::try_from("ec4e66fd-3b33-4439-b504-d49aba53da26").unwrap()),
                        vec![],
                    ),
                    operation: None,
                    allowed_hosts: vec![],
                    kind: None,
                    encrypted: false,
                    spare: None,
                },
            },
        ];

        for test in &tests {
            let replica_spec: ReplicaSpec = serde_json::from_str(test.input).unwrap();
            assert_eq!(test.expected, replica_spec);
        }
    }
}

impl From<ReplicaSpec> for models::ReplicaSpec {
    fn from(src: ReplicaSpec) -> Self {
        Self::new_all(
            src.managed,
            None,
            src.owners,
            src.pool.pool_name(),
            src.pool.pool_uuid().into_opt(),
            src.share,
            src.size,
            src.vol_size,
            src.actual_size,
            src.status,
            src.thin,
            openapi::apis::Uuid::from(src.uuid),
            src.kind.into_opt(),
            src.encrypted,
            src.spare.map(Into::into),
        )
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct ReplicaOperationState {
    /// Record of the operation
    pub operation: ReplicaOperation,
    /// Result of the operation
    pub result: Option<bool>,
}

impl SpecTransaction<ReplicaOperation> for ReplicaSpec {
    fn has_pending_op(&self) -> bool {
        self.operation.is_some()
    }

    fn commit_op(&mut self) {
        if let Some(op) = self.operation.clone() {
            match op.operation {
                ReplicaOperation::Create => {
                    self.status = SpecStatus::Created(transport::ReplicaStatus::Online);
                }
                ReplicaOperation::Destroy => {
                    self.status = SpecStatus::Deleted;
                }
                ReplicaOperation::Share(share, nqns) => {
                    self.share = share.into();
                    self.allowed_hosts = nqns;
                }
                ReplicaOperation::Unshare => {
                    self.share = Protocol::None;
                }
                ReplicaOperation::OwnerUpdate(owners) => {
                    self.owners = owners;
                    if self.owners.volume().is_none() {
                        self.spare = None;
                    }
                }
                ReplicaOperation::Resize(size) => {
                    self.size = size;
                    self.vol_size = Some(size);
                }
                ReplicaOperation::ResizeExt(replica_rsz) => {
                    self.vol_size = replica_rsz.vol_size;
                    self.size = replica_rsz.repl_size;
                }
                ReplicaOperation::ClearSpare => {
                    self.spare = None;
                }
            }
        }
        self.clear_op();
    }

    fn clear_op(&mut self) {
        self.operation = None;
    }

    fn start_op(&mut self, operation: ReplicaOperation) {
        self.operation = Some(ReplicaOperationState {
            operation,
            result: None,
        })
    }

    fn set_op_result(&mut self, result: bool) {
        if let Some(op) = &mut self.operation {
            op.result = Some(result);
        }
    }

    fn allow_op_deleting(&mut self, operation: &ReplicaOperation) -> bool {
        matches!(
            operation,
            ReplicaOperation::OwnerUpdate(_) | ReplicaOperation::ClearSpare
        )
    }

    fn log_op(&self, operation: &ReplicaOperation) -> (bool, bool) {
        match operation {
            ReplicaOperation::Create => (true, true),
            ReplicaOperation::Destroy => (true, true),
            ReplicaOperation::Share(_, _) => (true, true),
            ReplicaOperation::Unshare => (true, true),
            ReplicaOperation::OwnerUpdate(_) => (false, true),
            ReplicaOperation::ClearSpare => (false, true),
            ReplicaOperation::Resize(_) | ReplicaOperation::ResizeExt(_) => (true, true),
        }
    }

    fn pending_op(&self) -> Option<&ReplicaOperation> {
        self.operation.as_ref().map(|o| &o.operation)
    }
}

/// Available Replica Operations
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum ReplicaOperation {
    Create,
    Destroy,
    Share(ReplicaShareProtocol, Vec<HostNqn>),
    Unshare,
    OwnerUpdate(ReplicaOwners),
    Resize(u64),
    ResizeExt(ReplicaRsz),
    /// Clear the pool drain spare marker.
    ClearSpare,
}

/// Replica Resize Operation.
#[derive(Serialize, Deserialize, Default, Debug, Clone, PartialEq)]
pub struct ReplicaRsz {
    /// Requested size of the volume of the replica for resize..
    pub vol_size: Option<u64>,
    /// Required size of the replica for resize.
    pub repl_size: u64,
}

/// Key used by the store to uniquely identify a ReplicaSpec structure.
pub struct ReplicaSpecKey(ReplicaId);

impl ObjectKey for ReplicaSpecKey {
    type Kind = StorableObjectType;

    fn version(&self) -> ApiVersion {
        ApiVersion::V0
    }

    fn key_type(&self) -> StorableObjectType {
        StorableObjectType::ReplicaSpec
    }

    fn key_uuid(&self) -> String {
        self.0.to_string()
    }
}

impl From<&ReplicaId> for ReplicaSpecKey {
    fn from(id: &ReplicaId) -> Self {
        ReplicaSpecKey(id.clone())
    }
}

impl StorableObject for ReplicaSpec {
    type Key = ReplicaSpecKey;

    fn key(&self) -> Self::Key {
        ReplicaSpecKey(self.uuid.clone())
    }
}

/// State of the Replica Spec
pub type ReplicaSpecStatus = SpecStatus<transport::ReplicaStatus>;

impl From<&CreateReplica> for ReplicaSpec {
    fn from(request: &CreateReplica) -> Self {
        Self {
            name: ReplicaName::from_opt_uuid(request.name.as_ref(), &request.uuid),
            uuid: request.uuid.clone(),
            size: request.size,
            vol_size: request.vol_size,
            // filled up after replica is created and the actual size is known!
            actual_size: None,
            pool: match request.pool_uuid.clone() {
                Some(uuid) => PoolRef::Uuid(request.pool_id.clone(), uuid),
                None => PoolRef::Named(request.pool_id.clone()),
            },
            share: request.share,
            thin: request.thin,
            status: ReplicaSpecStatus::Creating,
            managed: request.managed,
            owners: request.owners.clone(),
            operation: None,
            allowed_hosts: request.allowed_hosts.clone(),
            kind: request.kind.clone(),
            encrypted: request.encrypted.unwrap_or_default(),
            spare: request.spare.clone(),
        }
    }
}
impl PartialEq<CreateReplica> for ReplicaSpec {
    fn eq(&self, other: &CreateReplica) -> bool {
        let mut other = ReplicaSpec::from(other);
        other.status = self.status.clone();
        &other == self
    }
}
impl PartialEq<transport::Replica> for ReplicaSpec {
    fn eq(&self, other: &transport::Replica) -> bool {
        let pool = match other.pool_uuid.clone() {
            Some(uuid) => PoolRef::Uuid(other.pool_id.clone(), uuid),
            None => PoolRef::Named(other.pool_id.clone()),
        };
        self.share == other.share && self.pool == pool
    }
}

impl From<&SnapshotCloneSpecParams> for CreateReplica {
    fn from(value: &SnapshotCloneSpecParams) -> Self {
        let request = value.params();
        Self {
            node: value.node().clone(),
            name: Some(ReplicaName::from_string(request.name().to_string())),
            uuid: request.uuid().clone(),
            entity_id: Some(value.uuid().clone()),
            pool_id: value.pool().pool_name().clone(),
            pool_uuid: value.pool().pool_uuid(),
            size: value.repl_size(),
            vol_size: Some(value.vol_size()),
            thin: true,
            share: Default::default(),
            managed: true,
            owners: ReplicaOwners::from_volume(value.uuid()),
            allowed_hosts: vec![],
            kind: Some(ReplicaKind::SnapshotClone),
            encrypted: None,
            spare: None,
        }
    }
}
impl From<&SnapshotCloneSpecParams> for ReplicaSpec {
    fn from(value: &SnapshotCloneSpecParams) -> Self {
        let request = value.params();
        Self {
            name: ReplicaName::from_string(request.name().to_string()),
            uuid: request.uuid().into(),
            size: value.repl_size(),
            vol_size: Some(value.vol_size()),
            // filled up after replica is created and the actual size is known!
            // todo: we know actually, it's the same as the replica state size!
            actual_size: None,
            pool: value.pool().clone(),
            share: Protocol::None,
            thin: true,
            status: ReplicaSpecStatus::Creating,
            managed: true,
            owners: ReplicaOwners::from_volume(value.uuid()),
            operation: None,
            allowed_hosts: vec![],
            kind: Some(ReplicaKind::SnapshotClone),
            encrypted: false,
            spare: None,
        }
    }
}
