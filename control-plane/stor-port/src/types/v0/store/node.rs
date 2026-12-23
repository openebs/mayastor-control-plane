//! Definition of node types that can be saved to the persistent store.
use crate::{
    types::v0::{
        openapi::models,
        store::{
            app_node::TransportCaps,
            definitions::{ObjectKey, StorableObject, StorableObjectType},
            SpecStatus, SpecTransaction,
        },
        transport::{
            self, HostNqn, NexusVersion, NodeBugFix, NodeBugFixes, NodeFeatures, NodeId,
            NvmfTargetInfo, VolumeId,
        },
    },
    IntoOption,
};
use pstor::ApiVersion;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    time::SystemTime,
};

/// Generic labels associated with the node.
pub type NodeLabels = HashMap<String, String>;

/// Data relating to the cordoning of a node.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CordonedState {
    /// Labels used to enforce a node cordon.
    pub cordonlabels: Vec<String>,
}

impl CordonedState {
    /// Create a new CordonedState object.
    pub fn new(cordonlabels: Vec<String>) -> Self {
        Self { cordonlabels }
    }
    /// Create a DrainState from a CordonedState.
    pub fn into_drain(&self, drainlabel: &str) -> DrainState {
        DrainState::new(self.cordonlabels.clone(), vec![String::from(drainlabel)])
    }
    /// Remove a cordon label from a CordonedState object.
    pub fn remove_label(&mut self, label: &str) {
        self.cordonlabels.retain(|l| l != label);
    }
    /// Remove cordon labels from a CordonedState object.
    pub fn remove_labels(&mut self, labels: &[String]) {
        self.cordonlabels.retain(|l| !labels.contains(l));
    }
}

/// Data relating to a draining or drained node, including non-drain cordon labels.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
pub struct DrainState {
    /// Labels used to enforce a node cordon.
    pub cordonlabels: Vec<String>,
    /// Labels used to cordon a node specifically for a drain.
    pub drainlabels: Vec<String>,
}

impl DrainState {
    /// Create a new DrainState object.
    pub fn new(cordonlabels: Vec<String>, drainlabels: Vec<String>) -> Self {
        Self {
            cordonlabels,
            drainlabels,
        }
    }
    /// Remove a label from a DrainState object.
    pub fn remove_label(&mut self, label: &str) {
        self.cordonlabels.retain(|l| l != label);
        self.drainlabels.retain(|l| l != label);
    }
    /// Remove labels from a DrainState object.
    pub fn remove_labels(&mut self, labels: &[String]) {
        self.cordonlabels.retain(|l| !labels.contains(l));
        self.drainlabels.retain(|l| !labels.contains(l));
    }
    /// Add a drain label to a DrainState object.
    pub fn add_drain_label(&mut self, label: &str) {
        self.drainlabels.push(label.to_string());
    }
}

/// Enum variant encompassing data related to a cordoned or draining node.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
pub enum CordonDrainState {
    /// The node is being cordoned.
    Cordoned(CordonedState),
    /// The node is being drained.
    Draining(DrainState),
    /// The drain has completed.
    Drained(DrainState),
}

impl CordonDrainState {
    /// Add the given labels to the cordon labels.
    pub fn add_cordon_labels(&mut self, labels: Vec<String>) {
        for label in labels {
            self.add_cordon_label(label)
        }
    }
    /// Add the given label to the cordon labels.
    pub fn add_cordon_label(&mut self, label: String) {
        match self {
            CordonDrainState::Draining(state) => state.cordonlabels.push(label),
            CordonDrainState::Drained(state) => state.cordonlabels.push(label),
            CordonDrainState::Cordoned(state) => state.cordonlabels.push(label),
        }
    }
    /// Returns a new Cordoned enum with the given cordon label.
    pub fn cordon(labels: Vec<String>) -> Self {
        CordonDrainState::Cordoned(CordonedState::new(labels))
    }

    /// Returns whether the state has the specified cordon label.
    pub fn has_cordon_only_label(&self, label: &str) -> bool {
        match self {
            CordonDrainState::Draining(state) => state.cordonlabels.iter().any(|i| i == label),
            CordonDrainState::Drained(state) => state.cordonlabels.iter().any(|i| i == label),
            CordonDrainState::Cordoned(state) => state.cordonlabels.iter().any(|i| i == label),
        }
    }
    /// Returns whether the state has the specified drain label.
    pub fn has_drain_label(&self, label: &str) -> bool {
        match self {
            CordonDrainState::Draining(state) => state.drainlabels.iter().any(|i| i == label),
            CordonDrainState::Drained(state) => state.drainlabels.iter().any(|i| i == label),
            CordonDrainState::Cordoned(_) => false,
        }
    }
    /// Returns whether the state corresponds to draining.
    pub fn is_draining(&self) -> bool {
        match self {
            CordonDrainState::Cordoned(_) => false,
            CordonDrainState::Draining(_) => true,
            CordonDrainState::Drained(_) => false,
        }
    }
    /// Returns whether the state corresponds to drained.
    pub fn is_drained(&self) -> bool {
        match self {
            CordonDrainState::Cordoned(_) => false,
            CordonDrainState::Draining(_) => false,
            CordonDrainState::Drained(_) => true,
        }
    }
}

/// Node information.
#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Node {
    /// Node state information.
    node: transport::NodeState,
    /// Node labels.
    labels: NodeLabels,
}

/// Node state information.
pub struct NodeState {
    /// Node information.
    pub node: transport::NodeState,
}

/// Default status for NodeSpec when deserializing old entries without a status field.
fn default_node_spec_status() -> SpecStatus<()> {
    SpecStatus::Created(())
}

/// Node spec data, including the cordon/drain state.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct NodeSpec {
    /// Node identification.
    id: NodeId,
    /// Endpoint of the io-engine instance (gRPC).
    endpoint: std::net::SocketAddr,
    /// Node labels.
    #[serde(skip_serializing_if = "NodeLabels::is_empty")]
    #[serde(default)]
    labels: NodeLabels,
    /// Cordon/drain state.
    #[serde(skip_serializing_if = "Option::is_none")]
    cordon_drain_state: Option<CordonDrainState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    node_nqn: Option<HostNqn>,
    #[serde(skip_serializing_if = "HashSet::is_empty")]
    #[serde(default)] // Ensure backwards compatibility.
    draining_volumes: HashSet<VolumeId>,
    #[serde(skip)] // Do not store.
    draining_timestamp: Option<SystemTime>,
    /// Record of the operation in progress.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<NodeOperationState>,
    /// Spec status (Created, Deleting, Purging, Deleted).
    #[serde(default = "default_node_spec_status")]
    pub status: SpecStatus<()>,
    /// Features exposed by the io-engine.
    #[serde(skip_serializing_if = "Option::is_none")]
    features: Option<NodeFeatures>,
    /// BugFixes exposed by the io-engine.
    #[serde(skip_serializing_if = "Option::is_none")]
    bugfixes: Option<NodeBugFixes>,
    /// Version of the io-engine.
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    /// Transport capabilities of the host the io-engine runs on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transport_caps: Option<TransportCaps>,
    /// State of the io-engine's nvmf target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    nvmf_target: Option<NvmfTargetInfo>,
    /// If the node has signaled shutdown by sending deregistration message.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    shutdown: bool,
    /// Node metadata information.
    #[serde(default, skip_serializing_if = "super::is_default")]
    pub metadata: NodeMetadata,
}

/// Node meta information.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
pub struct NodeMetadata {
    /// Persisted metadata information.
    #[serde(default, skip_serializing_if = "super::is_default")]
    pub persisted: NodePersistedMetadata,
    /// Runtime information, useful to quick checks without having to read out from PSTOR
    /// or any other control-plane related registry.
    #[serde(skip)]
    pub runtime: NodeRuntimeMetadata,
}

/// Node meta information.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
pub struct NodePersistedMetadata {}

/// Runtime pool information.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NodeRuntimeMetadata {
    /// How many replica volumes owned by pools in the node.
    /// This value is re-generated from the replicas, and then keep track via create/destroy.
    /// Note that this count may differ from expected, as it tracks resources in
    /// created and deleting states
    pub replica_count: u64,
    /// How many replica snapshots owned by pools in the node.
    /// This value is re-generated from the volume-snapshots, and then keep track via create/destroy.
    /// Note that this count may differ from expected, as it tracks resources in
    /// created and deleting states.
    pub snapshot_count: u64,
    /// How many pools are owned by the node.
    pub pool_count: u64,
}

impl From<&transport::Register> for NodeSpec {
    fn from(node: &transport::Register) -> Self {
        let mut spec = Self::new(
            node.id.clone(),
            node.grpc_endpoint,
            NodeLabels::new(),
            None,
            None,
            None,
            None,
            None,
            false,
        );
        spec.apply_registration(node);
        spec
    }
}

impl NodeSpec {
    /// Return a new `Self`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: NodeId,
        endpoint: std::net::SocketAddr,
        labels: NodeLabels,
        cordon_drain_state: Option<CordonDrainState>,
        node_nqn: Option<HostNqn>,
        features: Option<NodeFeatures>,
        bugfixes: Option<NodeBugFixes>,
        version: Option<String>,
        shutdown: bool,
    ) -> Self {
        Self {
            id,
            endpoint,
            labels,
            cordon_drain_state,
            node_nqn,
            draining_volumes: HashSet::new(),
            draining_timestamp: None,
            operation: None,
            status: SpecStatus::Created(()),
            features,
            bugfixes,
            version,
            transport_caps: None,
            nvmf_target: None,
            shutdown,
            metadata: NodeMetadata::default(),
        }
    }

    /// Check the persisted fields reported by an io-engine heartbeat.
    pub fn matches_registration(&self, node: &transport::Register) -> bool {
        !self.shutdown
            && self.endpoint == node.grpc_endpoint
            && self.node_nqn == node.node_nqn
            && self.features == node.features
            && self.bugfixes == node.bugfixes
            && self.version == node.version
            && self.transport_caps == node.transport_caps
            && self.nvmf_target == node.nvmf_target
    }

    /// Refresh registration fields without changing operator-managed state.
    pub fn apply_registration(&mut self, node: &transport::Register) {
        self.endpoint = node.grpc_endpoint;
        self.node_nqn.clone_from(&node.node_nqn);
        self.features.clone_from(&node.features);
        self.bugfixes.clone_from(&node.bugfixes);
        self.version.clone_from(&node.version);
        self.transport_caps.clone_from(&node.transport_caps);
        self.nvmf_target.clone_from(&node.nvmf_target);
        self.shutdown = false;
    }

    /// Preserve fields that are not stored in etcd when refreshing a registration.
    pub fn copy_runtime_from(&mut self, current: &Self) {
        self.metadata.runtime = current.metadata.runtime.clone();
        self.draining_timestamp = current.draining_timestamp;
    }

    /// Node Nvme HOSTNQN.
    pub fn node_nqn(&self) -> &Option<HostNqn> {
        &self.node_nqn
    }
    /// Node identification.
    pub fn id(&self) -> &NodeId {
        &self.id
    }
    /// Node gRPC endpoint.
    pub fn endpoint(&self) -> std::net::SocketAddr {
        self.endpoint
    }
    /// Node labels.
    pub fn labels(&self) -> &NodeLabels {
        &self.labels
    }
    /// Node labels.
    pub fn cordon_drain_state(&self) -> &Option<CordonDrainState> {
        &self.cordon_drain_state
    }
    /// Node features.
    pub fn features(&self) -> &Option<NodeFeatures> {
        &self.features
    }
    /// Node bugfixes.
    pub fn bugfixes(&self) -> &Option<NodeBugFixes> {
        &self.bugfixes
    }
    /// Node version.
    pub fn version(&self) -> &Option<String> {
        &self.version
    }
    /// Transport capabilities of the host the io-engine runs on.
    pub fn transport_caps(&self) -> &Option<TransportCaps> {
        &self.transport_caps
    }
    /// State of the io-engine's nvmf target.
    pub fn nvmf_target(&self) -> &Option<NvmfTargetInfo> {
        &self.nvmf_target
    }
    /// Node version.
    pub fn label_version(&self) -> NexusVersion {
        self.features
            .as_ref()
            .map_or(NexusVersion::V1, |f| f.nexus_label_version)
    }

    /// Node gRPC endpoint.
    pub fn set_nqn(&mut self, nqn: Option<HostNqn>) {
        self.node_nqn = nqn;
    }
    /// Node gRPC endpoint.
    pub fn set_endpoint(&mut self, endpoint: std::net::SocketAddr) {
        self.endpoint = endpoint;
    }
    /// Set Node features.
    pub fn set_features(&mut self, features: Option<NodeFeatures>) {
        self.features = features;
    }
    /// Set Node bugfixes.
    pub fn set_bugfixes(&mut self, bugfixes: Option<NodeBugFixes>) {
        self.bugfixes = bugfixes;
    }
    /// Set Node version.
    pub fn set_version(&mut self, version: Option<String>) {
        self.version = version;
    }
    /// Set the transport capabilities of the host the io-engine runs on.
    pub fn set_transport_caps(&mut self, transport_caps: Option<TransportCaps>) {
        self.transport_caps = transport_caps;
    }
    /// Set the state of the io-engine's nvmf target.
    pub fn set_nvmf_target(&mut self, nvmf_target: Option<NvmfTargetInfo>) {
        self.nvmf_target = nvmf_target;
    }
    /// Set the transport capabilities, returning `Self`.
    pub fn with_transport_caps(mut self, transport_caps: Option<TransportCaps>) -> Self {
        self.transport_caps = transport_caps;
        self
    }
    /// Set the nvmf target state, returning `Self`.
    pub fn with_nvmf_target(mut self, nvmf_target: Option<NvmfTargetInfo>) -> Self {
        self.nvmf_target = nvmf_target;
        self
    }
    /// Set as true when the node has deregistered itself.
    pub fn set_shutdown(&mut self, shutdown: bool) {
        self.shutdown = shutdown;
    }

    /// Ensure the state is consistent with the labels.
    pub fn resolve(&mut self) {
        if let Some(ds) = &mut self.cordon_drain_state {
            match ds {
                CordonDrainState::Cordoned(state) => {
                    if state.cordonlabels.is_empty() {
                        self.cordon_drain_state = None;
                    }
                }
                CordonDrainState::Draining(state) | CordonDrainState::Drained(state) => {
                    // the drain labels should not be empty, if not - fix the state
                    if state.drainlabels.is_empty() {
                        if state.cordonlabels.is_empty() {
                            self.cordon_drain_state = None;
                        } else {
                            self.cordon_drain_state = Some(CordonDrainState::Cordoned(
                                CordonedState::new(state.cordonlabels.clone()),
                            ));
                        }
                    }
                }
            }
        }
        if !matches!(self.cordon_drain_state, Some(CordonDrainState::Draining(_))) {
            self.remove_all_draining_volumes();
        }
    }

    /// Cordon node by applying the label.
    pub fn cordon(&mut self, label: String) {
        match &mut self.cordon_drain_state {
            Some(ds) => {
                ds.add_cordon_label(label);
            }
            None => {
                //add the label and set the state to cordoned
                self.cordon_drain_state = Some(CordonDrainState::cordon(vec![label]));
            }
        }
        self.resolve();
    }

    /// Label node by applying the label.
    pub fn label(&mut self, label: HashMap<String, String>) {
        self.labels.extend(label);
    }

    /// Remove label from node.
    pub fn unlabel(&mut self, label_key: &str) {
        self.labels.remove(label_key);
    }

    /// Drain node by applying the drain label.
    pub fn set_drain(&mut self, label: String) {
        // the the node has the label, return with an error
        match &mut self.cordon_drain_state {
            Some(ds) => match ds {
                CordonDrainState::Cordoned(state) => {
                    // set state to draining and add label
                    self.cordon_drain_state =
                        Some(CordonDrainState::Draining(state.into_drain(&label)));
                }
                CordonDrainState::Draining(state) => {
                    // add the label
                    state.add_drain_label(&label);
                }
                CordonDrainState::Drained(state) => {
                    // add the label
                    state.add_drain_label(&label);
                }
            },
            None => {
                //add the label and set the state to draining
                let cordonlabels = Vec::<String>::new();
                let drainlabels = vec![label];
                self.cordon_drain_state = Some(CordonDrainState::Draining(DrainState::new(
                    cordonlabels,
                    drainlabels,
                )));
            }
        }
        self.resolve();
    }

    /// Move state from Draining to Drained, no change to the labels.
    pub fn set_drained(&mut self) {
        if let Some(CordonDrainState::Draining(state)) = &mut self.cordon_drain_state {
            self.cordon_drain_state = Some(CordonDrainState::Drained(DrainState::new(
                state.cordonlabels.clone(),
                state.drainlabels.clone(),
            )));
        }
        self.resolve();
    }

    /// Uncordon node by removing the corresponding label.
    pub fn uncordon(&mut self, label: String) {
        match &mut self.cordon_drain_state {
            Some(ds) => match ds {
                CordonDrainState::Cordoned(state) => {
                    state.remove_label(&label);
                }
                CordonDrainState::Draining(state) | CordonDrainState::Drained(state) => {
                    state.remove_label(&label);
                }
            },
            None => {
                // should not be possible
            }
        }
        self.resolve();
    }

    /// Returns whether or not the node is cordoned.
    pub fn cordoned(&self) -> bool {
        self.cordon_drain_state.is_some()
    }

    /// Returns true if it has the label in either of the lists.
    pub fn has_cordon_label(&self, label: &str) -> bool {
        self.has_cordon_only_label(label) || self.has_drain_label(label)
    }

    /// Check if the node has the given topology label key.
    pub fn has_labels_key(&self, key: &str) -> bool {
        self.labels.contains_key(key)
    }
    /// Check if there are key collisions between current topology labels and the given labels.
    pub fn label_collisions<'a>(
        &self,
        labels: &'a HashMap<String, String>,
    ) -> (HashMap<&'a String, &'a String>, bool) {
        let mut conflict = false;
        let existing = labels.iter().filter(|(key, value)| {
            let Some(existing) = self.labels.get(*key) else {
                return false;
            };
            if &existing != value {
                conflict = true;
            }
            true
        });
        (existing.collect(), conflict)
    }

    /// Returns true if it has the label in the cordon list.
    pub fn has_cordon_only_label(&self, label: &str) -> bool {
        match &self.cordon_drain_state {
            Some(ds) => ds.has_cordon_only_label(label),
            None => false,
        }
    }

    /// Returns true if it has the label in the drain list.
    pub fn has_drain_label(&self, label: &str) -> bool {
        match &self.cordon_drain_state {
            Some(ds) => ds.has_drain_label(label),
            None => false,
        }
    }

    /// Returns true if the node is in the draining state.
    pub fn is_draining(&self) -> bool {
        match &self.cordon_drain_state {
            Some(ds) => ds.is_draining(),
            None => false,
        }
    }
    /// Returns true if the node is in the drained state.
    pub fn is_drained(&self) -> bool {
        match &self.cordon_drain_state {
            Some(ds) => ds.is_drained(),
            None => false,
        }
    }

    /// Add the draining volumes to the node spec for checking shutdown nexuses.
    pub fn add_draining_volumes(&mut self, draining_volumes: HashSet<VolumeId>) {
        if !draining_volumes.is_empty() {
            self.draining_volumes.extend(draining_volumes);
            self.draining_timestamp = Some(SystemTime::now())
        }
    }

    /// Get the draining volumes on this node.
    pub fn draining_volumes(&self) -> HashSet<VolumeId> {
        self.draining_volumes.clone()
    }

    /// Get the number of draining volumes on this node.
    pub fn draining_volume_count(&self) -> usize {
        self.draining_volumes.len()
    }

    /// Remove the given volumes from this node.
    pub fn remove_draining_volumes(&mut self, draining_volumes: HashSet<VolumeId>) {
        self.draining_volumes
            .retain(|k| !draining_volumes.contains(k));
        if self.draining_volumes.is_empty() {
            self.draining_timestamp = None;
        }
    }

    /// Remove all volumes from this node.
    pub fn remove_all_draining_volumes(&mut self) {
        self.draining_volumes.clear();
        self.draining_timestamp = None;
    }

    /// Get the draining timestamp on this node.
    pub fn set_draining_timestamp_if_none(&mut self) {
        if self.draining_timestamp.is_none() {
            self.draining_timestamp = Some(SystemTime::now())
        }
    }

    /// Get the draining timestamp on this node.
    pub fn draining_timestamp(&self) -> Option<SystemTime> {
        self.draining_timestamp
    }

    /// Check if node has the given fix.
    pub fn has_fix(&self, fix: &NodeBugFix) -> bool {
        match &self.bugfixes {
            None => false,
            Some(bugfixes) => bugfixes.contains(fix),
        }
    }

    /// Returns whether the node is shutdown.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown
    }
}

impl From<NodeSpec> for models::NodeSpec {
    fn from(src: NodeSpec) -> Self {
        let labels = if src.labels.is_empty() {
            None
        } else {
            Some(src.labels)
        };
        Self::new_all(
            src.endpoint.to_string(),
            src.features.map(Into::into),
            src.id.clone(),
            labels,
            src.cordon_drain_state.into_opt(),
            src.node_nqn.into_opt(),
            src.version,
            src.shutdown,
            src.transport_caps.map(Into::into),
            src.nvmf_target.map(Into::into),
        )
    }
}

impl From<CordonDrainState> for models::CordonDrainState {
    fn from(node_ds: CordonDrainState) -> Self {
        match node_ds {
            CordonDrainState::Cordoned(state) => {
                let cs = models::CordonedState {
                    cordonlabels: state.cordonlabels,
                };
                models::CordonDrainState::cordonedstate(cs)
            }
            CordonDrainState::Draining(state) => {
                let ds = models::DrainState {
                    cordonlabels: state.cordonlabels,
                    drainlabels: state.drainlabels,
                };
                models::CordonDrainState::drainingstate(ds)
            }
            CordonDrainState::Drained(state) => {
                let ds = models::DrainState {
                    cordonlabels: state.cordonlabels,
                    drainlabels: state.drainlabels,
                };
                models::CordonDrainState::drainedstate(ds)
            }
        }
    }
}

/// Key used by the store to uniquely identify a NodeSpec structure.
pub struct NodeSpecKey(NodeId);

impl From<&NodeId> for NodeSpecKey {
    fn from(id: &NodeId) -> Self {
        Self(id.clone())
    }
}

impl ObjectKey for NodeSpecKey {
    type Kind = StorableObjectType;

    fn version(&self) -> ApiVersion {
        ApiVersion::V0
    }

    fn key_type(&self) -> StorableObjectType {
        StorableObjectType::NodeSpec
    }

    fn key_uuid(&self) -> String {
        self.0.to_string()
    }
}

impl StorableObject for NodeSpec {
    type Key = NodeSpecKey;

    fn key(&self) -> Self::Key {
        NodeSpecKey(self.id.clone())
    }
}

/// Parameter for changing the set of draining volumes.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct DrainingVolumes {
    volumes: HashSet<VolumeId>,
}
impl DrainingVolumes {
    /// Create a new DrainingVolumes object.
    pub fn new(volumes: HashSet<VolumeId>) -> Self {
        Self { volumes }
    }
}

/// Available Node Operations.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum NodeOperation {
    Cordon(String),
    Uncordon(String),
    Drain(String),
    AddDrainingVolumes(DrainingVolumes),
    RemoveDrainingVolumes(DrainingVolumes),
    RemoveAllDrainingVolumes(),
    SetDrained(),
    Label(NodeLabelOp),
    Unlabel(NodeUnLabelOp),
    Destroy,
}

/// Parameter for adding node labels.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct NodeLabelOp {
    pub labels: HashMap<String, String>,
    pub overwrite: bool,
}
impl From<(HashMap<String, String>, bool)> for NodeLabelOp {
    fn from((labels, overwrite): (HashMap<String, String>, bool)) -> Self {
        Self { labels, overwrite }
    }
}
/// Parameter for removing node labels.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct NodeUnLabelOp {
    pub label_key: String,
}
impl From<String> for NodeUnLabelOp {
    fn from(label_key: String) -> Self {
        Self { label_key }
    }
}

/// Operation State for a Node spec resource.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct NodeOperationState {
    /// Record of the operation
    pub operation: NodeOperation,
    /// Result of the operation
    pub result: Option<bool>,
}

impl SpecTransaction<NodeOperation> for NodeSpec {
    fn has_pending_op(&self) -> bool {
        self.operation.is_some()
    }

    fn commit_op(&mut self) {
        if let Some(op) = self.operation.clone() {
            match op.operation {
                NodeOperation::Cordon(label) => {
                    self.cordon(label);
                }
                NodeOperation::Drain(label) => {
                    self.set_drain(label);
                }
                NodeOperation::Uncordon(label) => {
                    self.uncordon(label);
                }
                NodeOperation::AddDrainingVolumes(volumes) => {
                    self.add_draining_volumes(volumes.volumes);
                }
                NodeOperation::RemoveDrainingVolumes(volumes) => {
                    self.remove_draining_volumes(volumes.volumes);
                }
                NodeOperation::RemoveAllDrainingVolumes() => {
                    self.remove_all_draining_volumes();
                }
                NodeOperation::SetDrained() => {
                    self.set_drained();
                }
                NodeOperation::Label(NodeLabelOp { labels, .. }) => {
                    self.label(labels);
                }
                NodeOperation::Unlabel(NodeUnLabelOp { label_key }) => {
                    self.unlabel(&label_key);
                }
                NodeOperation::Destroy => {
                    // Destroy is committed by remove_spec / complete_destroy.
                }
            }
        }
        self.clear_op();
    }

    fn clear_op(&mut self) {
        self.operation = None;
    }

    fn start_op(&mut self, operation: NodeOperation) {
        self.operation = Some(NodeOperationState {
            operation,
            result: None,
        })
    }

    fn set_op_result(&mut self, result: bool) {
        if let Some(op) = &mut self.operation {
            op.result = Some(result);
        }
    }

    fn log_op(&self, operation: &NodeOperation) -> (bool, bool) {
        match operation {
            NodeOperation::Cordon(_) => (false, true),
            NodeOperation::Uncordon(_) => (false, true),
            NodeOperation::Drain(_) => (false, true),
            NodeOperation::AddDrainingVolumes(_) => (false, true),
            NodeOperation::RemoveDrainingVolumes(_) => (false, true),
            NodeOperation::RemoveAllDrainingVolumes() => (false, true),
            NodeOperation::SetDrained() => (false, true),
            NodeOperation::Label(_) => (false, true),
            NodeOperation::Unlabel(_) => (false, true),
            NodeOperation::Destroy => (true, true),
        }
    }

    fn pending_op(&self) -> Option<&NodeOperation> {
        self.operation.as_ref().map(|o| &o.operation)
    }
}
