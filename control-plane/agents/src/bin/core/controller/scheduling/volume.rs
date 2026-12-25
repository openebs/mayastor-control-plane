use crate::controller::{
    registry::Registry,
    resources::ResourceMutex,
    scheduling::{
        affinity_group::{get_pool_ag_replica_count, get_restricted_nodes},
        pool::replica_rebuildable,
        resources::{ChildItem, PoolItem, PoolItemLister, ReplicaItem},
        volume_policy::{
            node::{volume_node_spread_labels, volume_node_spread_labels_x, NodeFilters},
            SimplePolicy, ThickPolicy,
        },
        AddReplicaFilters, AddReplicaSorters, ChildSorters, ResourceData, ResourceFilter,
    },
    wrapper::PoolWrapper,
};
use agents::errors::SvcError;
use stor_port::types::v0::{
    store::{
        nexus::NexusSpec, nexus_persistence::NexusInfo, replica::ReplicaSpec,
        snapshots::replica::ReplicaSnapshot, volume::VolumeSpec,
    },
    transport::{NodeId, PoolId, ReplicaId, VolumeState},
};

use crate::controller::scheduling::{affinity_group::ag_restricted_nodes, ResourceExcReason};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Deref,
};
use stor_port::types::v0::store::{
    pool::{DrainConfig, UnwindSpare},
    volume::AffinityGroupSpec,
};

/// Move replica to another pool.
#[derive(Default, Clone)]
pub(crate) struct MoveReplica {
    /// Current replica node.
    node: NodeId,
    /// Current replica pool.
    pool: PoolId,
}
impl MoveReplica {
    /// Return new `Self` from its node and pool.
    pub(crate) fn new(node: &NodeId, pool: &PoolId) -> Self {
        Self {
            node: node.clone(),
            pool: pool.clone(),
        }
    }
    /// Get the replica node.
    pub(crate) fn node(&self) -> &NodeId {
        &self.node
    }
    /// Get the replica pool.
    pub(crate) fn pool(&self) -> &PoolId {
        &self.pool
    }
}

/// Select suitable pools for volume replica creation or replacement/move.
#[derive(Clone)]
pub(crate) struct GetSuitablePools {
    spec: VolumeSpec,
    move_repl: Option<MoveReplica>,
}

impl GetSuitablePools {
    /// Return a new `Self` given the volume and optional replica move params.
    pub(crate) fn new(spec: &VolumeSpec, move_repl: Option<MoveReplica>) -> Self {
        Self {
            spec: spec.clone(),
            move_repl,
        }
    }
}

/// The context to select suitable pools for volume replica creation.
#[derive(Clone)]
pub(crate) struct GetSuitablePoolsContext {
    registry: Registry,
    spec: VolumeSpec,
    allocated_bytes: Option<u64>,
    move_repl: Option<MoveReplica>,
    snap_repl: bool,
    ag_restricted_nodes: Option<Vec<NodeId>>,
    used_spread_labels: std::collections::HashMap<String, Vec<String>>,
}
impl GetSuitablePoolsContext {
    /// Get the registry.
    pub(crate) fn registry(&self) -> &Registry {
        &self.registry
    }
    /// Get the currently allocated bytes (per replica).
    pub(crate) fn allocated_bytes(&self) -> &Option<u64> {
        &self.allocated_bytes
    }
    /// Get the optional replica move request.
    pub(crate) fn move_repl(&self) -> Option<&MoveReplica> {
        self.move_repl.as_ref()
    }
    /// Check if this is a replica snapshot request.
    pub(crate) fn snap_repl(&self) -> bool {
        self.snap_repl
    }
    pub(crate) fn ag_restricted_nodes(&self) -> &Option<Vec<NodeId>> {
        &self.ag_restricted_nodes
    }
    pub fn as_thin(&self) -> bool {
        self.spec.as_thin() || self.snap_repl()
    }
    /// Data encryption.
    pub fn encrypted(&self) -> bool {
        self.spec.encrypted
    }
    /// Helper util for overcommit checks.
    pub(crate) fn overcommit(&self, allowed_commit_percent: u64, pool: &PoolWrapper) -> bool {
        let max_cap_allowed = allowed_commit_percent * pool.capacity;
        (self.size + pool.commitment()) * 100 < max_cap_allowed
    }
    pub(crate) fn spread_labels(&self) -> &std::collections::HashMap<String, Vec<String>> {
        &self.used_spread_labels
    }
}

impl Deref for GetSuitablePoolsContext {
    type Target = VolumeSpec;

    fn deref(&self) -> &Self::Target {
        &self.spec
    }
}
impl Deref for GetSuitablePools {
    type Target = VolumeSpec;

    fn deref(&self) -> &Self::Target {
        &self.spec
    }
}

/// Add replicas to a volume.
/// Selects the best pool candidates to create lvol replicas on.
#[derive(Clone)]
pub(crate) struct AddVolumeReplica {
    data: ResourceData<GetSuitablePoolsContext, PoolItem>,
}

impl AddVolumeReplica {
    // Return max allocated bytes from volume replicas.
    // May return None if the replica nodes are offline.
    async fn allocated_bytes(registry: &Registry, volume: &VolumeSpec) -> Option<u64> {
        let replicas = registry.specs().volume_replicas(&volume.uuid);
        Self::allocated_bytes_repl(registry, &replicas).await
    }
    // Return max allocated bytes from volume replicas.
    // May return None if the replica nodes are offline.
    async fn allocated_bytes_repl(
        registry: &Registry,
        replicas: &Vec<ResourceMutex<ReplicaSpec>>,
    ) -> Option<u64> {
        if replicas.is_empty() {
            return Some(0);
        }

        let mut used_bytes = Vec::with_capacity(replicas.len());
        for spec in replicas {
            if let Ok(state) = registry.replica(spec.uuid()).await {
                if let Some(space) = state.space {
                    used_bytes.push(space.allocated_distinct());
                }
            }
        }
        used_bytes.into_iter().max()
    }
    async fn builder(request: GetSuitablePools, registry: &Registry) -> Self {
        let volume_spec = request.spec;

        let replicas = registry.specs().volume_replicas(&volume_spec.uuid);
        // the spread keys and the currently used values which cannot be reused by new replicas
        let exclude_labels = volume_node_spread_labels(&volume_spec, registry, &replicas);

        let allocated_bytes = Self::allocated_bytes_repl(registry, &replicas).await;

        let mut ag_restricted_nodes: Option<Vec<NodeId>> = None;
        let mut pool_ag_replica_count_map: Option<HashMap<PoolId, u64>> = None;

        if let Some(affinity_group) = &volume_spec.affinity_group {
            if let Ok(affinity_group_spec) =
                registry.specs().affinity_group_spec(affinity_group.id())
            {
                ag_restricted_nodes = Some(get_restricted_nodes(
                    &volume_spec,
                    &affinity_group_spec,
                    registry,
                ));
                pool_ag_replica_count_map =
                    Some(get_pool_ag_replica_count(&affinity_group_spec, registry).await);
            }
        }

        Self {
            data: ResourceData::new(
                GetSuitablePoolsContext {
                    registry: registry.clone(),
                    spec: volume_spec,
                    allocated_bytes,
                    move_repl: request.move_repl,
                    snap_repl: false,
                    ag_restricted_nodes,
                    used_spread_labels: exclude_labels,
                },
                PoolItemLister::list(registry, &pool_ag_replica_count_map).await,
            ),
        }
    }
    fn with_default_policy(self) -> Self {
        match self.data.context.as_thin() {
            true => self.with_simple_policy(),
            false => self.with_thick_policy(),
        }
    }
    fn with_thick_policy(self) -> Self {
        self.policy(ThickPolicy::new())
    }
    fn with_simple_policy(self) -> Self {
        let simple = SimplePolicy::new(&self.data.context().registry);
        self.policy(simple)
    }
    /// Default rules for pool selection when creating replicas for a volume.
    pub(crate) async fn builder_with_defaults(
        request: GetSuitablePools,
        registry: &Registry,
    ) -> Self {
        Self::builder(request, registry).await.with_default_policy()
    }
}

#[async_trait::async_trait(?Send)]
impl ResourceFilter for AddVolumeReplica {
    type Request = GetSuitablePoolsContext;
    type Item = PoolItem;

    fn data(&mut self) -> &mut ResourceData<Self::Request, Self::Item> {
        &mut self.data
    }

    fn collect(self) -> Vec<Self::Item> {
        self.data.list
    }
}

/// Decrease a volume's replicas when it exceeds the required count.
#[derive(Clone)]
pub(crate) struct DecreaseVolumeReplica {
    data: ResourceData<GetChildForRemovalContext, ReplicaItem>,
}

/// Request to decrease volume replicas.
/// Specifies the volume spec, state and whether to only remove currently unused replicas.
#[derive(Clone)]
pub(crate) struct GetChildForRemoval {
    spec: VolumeSpec,
    state: VolumeState,
    /// Used when we have more replicas than we need, so we can be picky and try to remove
    /// unused replicas first (replicas which are not attached to a nexus).
    unused_only: bool,
}

impl GetChildForRemoval {
    /// Return a new `Self` from the provided parameters.
    pub(crate) fn new(spec: &VolumeSpec, state: &VolumeState, unused_only: bool) -> Self {
        Self {
            spec: spec.clone(),
            state: state.clone(),
            unused_only,
        }
    }
}

/// Affinity Group useful information when scaling down.
#[derive(Clone)]
pub(crate) struct AffinityGroupRmCtx {
    _group: AffinityGroupSpec,
    pool_repl_cnt: HashMap<PoolId, u64>,
    restricted_nodes: HashSet<NodeId>,
}
impl AffinityGroupRmCtx {
    /// Get the Affinity Group restricted nodes.
    pub(crate) fn restricted_nodes(&self) -> &HashSet<NodeId> {
        &self.restricted_nodes
    }
}

/// Used to filter nexus children in order to choose the best candidates for removal
/// when the volume's replica count is being reduced.
#[derive(Clone)]
pub(crate) struct GetChildForRemovalContext {
    registry: Registry,
    spec: VolumeSpec,
    state: VolumeState,
    nexus_info: Option<NexusInfo>,
    unused_only: bool,
    affinity_group: Option<AffinityGroupRmCtx>,
}
impl std::fmt::Debug for GetChildForRemovalContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetChildForRemovalContext")
            .field("spec", &self.spec)
            .field("state", &self.state)
            .field("nexus_info", &self.nexus_info)
            .field("unused_only", &self.unused_only)
            .finish()
    }
}

impl GetChildForRemovalContext {
    async fn new(
        registry: &Registry,
        request: &GetChildForRemoval,
        affinity_group: Option<AffinityGroupSpec>,
    ) -> Result<Self, SvcError> {
        let nexus_info = registry
            .nexus_info(
                Some(&request.spec.uuid),
                request.spec.health_info_id(),
                true,
                None,
            )
            .await?;

        Ok(GetChildForRemovalContext {
            registry: registry.clone(),
            spec: request.spec.clone(),
            state: request.state.clone(),
            nexus_info,
            unused_only: request.unused_only,
            affinity_group: match affinity_group {
                None => None,
                Some(group) => Some(AffinityGroupRmCtx {
                    pool_repl_cnt: get_pool_ag_replica_count(&group, registry).await,
                    restricted_nodes: ag_restricted_nodes(&group, registry).await,
                    _group: group,
                }),
            },
        })
    }

    async fn list(&self) -> Vec<ReplicaItem> {
        let pool_ag_rep = self.affinity_group.as_ref().map(|g| &g.pool_repl_cnt);
        let replicas = self.registry.specs().volume_replicas_cln(&self.spec.uuid);
        let nexus = self.registry.specs().volume_target_nexus_rsc(&self.spec);
        let used_node_spread =
            volume_node_spread_labels_x(&self.spec, &self.registry, replicas.iter());

        let replica_states = self.registry.replicas().await;
        replicas
            .into_iter()
            .map(|replica_spec| {
                let replica_node_spec = self.registry.specs().replica_node_spec(&replica_spec.uuid);
                let ag_rep_count = pool_ag_rep
                    .as_ref()
                    .and_then(|map| map.get(replica_spec.pool_name()).cloned());
                let replica_state = replica_states.iter().find(|r| r.uuid == replica_spec.uuid);
                ReplicaItem::new(
                    replica_spec.clone(),
                    replica_state,
                    replica_state.and_then(|replica_state| {
                        nexus.as_ref().and_then(|nexus_spec| {
                            nexus_spec
                                .lock()
                                .children
                                .iter()
                                .find(|child| child.uri() == replica_state.uri)
                                .map(|child| child.uri())
                        })
                    }),
                    replica_state.and_then(|replica_state| {
                        self.state.target.as_ref().and_then(|nexus_state| {
                            nexus_state
                                .children
                                .iter()
                                .find(|child| child.uri.as_str() == replica_state.uri)
                                .cloned()
                        })
                    }),
                    nexus.as_ref().and_then(|nexus_spec| {
                        nexus_spec
                            .lock()
                            .children
                            .iter()
                            .find(|child| {
                                child.as_replica().as_ref().map(|uri| uri.uuid())
                                    == Some(&replica_spec.uuid)
                            })
                            .cloned()
                    }),
                    self.nexus_info.as_ref().and_then(|nexus_info| {
                        nexus_info
                            .children
                            .iter()
                            .find(|child| child.uuid.as_str() == replica_spec.uuid.as_str())
                            .cloned()
                    }),
                    ag_rep_count,
                    replica_node_spec,
                )
                .with_node_topology(|node_spec| {
                    NodeFilters::topology_replica_removal(&self.spec, node_spec, &used_node_spread)
                })
                .with_pool_topology({
                    use crate::controller::scheduling::volume_policy::pool::PoolBaseFilters;
                    Some(PoolBaseFilters::topology_(
                        &self.spec,
                        &self.registry,
                        replica_spec.pool_name(),
                    ))
                })
            })
            .collect::<Vec<_>>()
    }

    /// Get the volume's affinity group.
    pub(crate) fn affinity_group(&self) -> Option<&AffinityGroupRmCtx> {
        self.affinity_group.as_ref()
    }
}

impl DecreaseVolumeReplica {
    async fn builder(request: &GetChildForRemoval, registry: &Registry) -> Result<Self, SvcError> {
        let affinity_group = request.spec.affinity_group.as_ref();
        let affinity_group = affinity_group
            .map(|g| registry.specs().affinity_group_spec(g.id()))
            .transpose()?;

        let context = GetChildForRemovalContext::new(registry, request, affinity_group).await?;
        let list = context.list().await;
        Ok(Self {
            data: ResourceData::new(context, list),
        })
    }
    /// Create new `Self` from the given arguments with a default list of sorting rules.
    pub(crate) async fn builder_with_defaults(
        request: &GetChildForRemoval,
        registry: &Registry,
    ) -> Result<Self, SvcError> {
        let remover = Self::builder(request, registry).await?;
        Ok(remover.sort_ctx(ChildSorters::sort))
    }
    /// Get the `ReplicaRemovalCandidates` for this request, which splits the candidates into
    /// healthy and unhealthy candidates.
    pub(crate) fn candidates(self) -> ReplicaRemovalCandidates {
        ReplicaRemovalCandidates::new(self.data.context, self.data.list)
    }
}

/// Replica Removal Candidates with explicit partitioning between the healthy and unhealthy replicas
/// This way we can make sure we do not unintentionally remove "too many" healthy candidates and
/// risk making the volume degraded, or worst faulted.
#[derive(Debug)]
pub(crate) struct ReplicaRemovalCandidates {
    context: GetChildForRemovalContext,
    healthy: Vec<ReplicaItem>,
    unhealthy: Vec<ReplicaItem>,
}

impl ReplicaRemovalCandidates {
    /// Get the next healthy replica removal candidate.
    fn next_healthy(&mut self) -> Option<ReplicaItem> {
        let replica_count = self.context.spec.desired_num_replicas();
        let healthy_online = self.healthy.iter().filter(|replica| match replica.state() {
            None => false,
            Some(state) => state.online(),
        });
        // removing too many healthy_online replicas could compromise the volume's redundancy
        if healthy_online.into_iter().count() > replica_count as usize {
            match self.healthy.pop() {
                Some(replica) if self.context.unused_only & replica.child_spec().is_none() => {
                    Some(replica)
                }
                replica => replica,
            }
        } else {
            None
        }
    }
    fn ag_restricted_nodes(&self) -> Option<&HashSet<NodeId>> {
        let ag = self.context.affinity_group.as_ref()?;
        if ag.restricted_nodes.is_empty() {
            return None;
        }
        //     N
        // R 1 2 3
        // 1 x x
        // 2 x x
        // 3 x x x
        // todo: In this case, shouldn't we block removal or r3n3 ?
        if self.context.spec.num_replicas > 2 {
            // for now, we only restrict from 2->1
            return None;
        }
        Some(&ag.restricted_nodes)
    }

    /// Get the next unhealthy candidates (any is a good fit).
    fn next_unhealthy(&mut self) -> Option<ReplicaItem> {
        self.unhealthy.pop()
    }
    /// Get the next removal candidate.
    /// Unhealthy replicas are removed before healthy replicas.
    pub(crate) fn next(&mut self) -> Option<ReplicaItem> {
        self.next_unhealthy().or_else(|| self.next_healthy())
    }
    /// Get the next removal candidate.
    /// Unhealthy replicas are removed before healthy replicas.
    /// Use when scaling down the volume where we need to guard against restricted node usage.
    pub(crate) fn next_down(&mut self) -> Option<Option<ReplicaItem>> {
        // we don't want to leave place 1-r affinity volumes in the same node (potentially),
        // so we should check whether we have other replicas available
        let mut replicas_in_unrestricted_nodes = false;

        let candidate = self.next_unhealthy().or_else(|| self.next_healthy())?;

        let Some(restricted_nodes) = self.ag_restricted_nodes() else {
            // no affinity groups, just remove the best candidate
            return Some(Some(candidate));
        };
        // todo: still need a better way of controlling the priority of candidates when
        //  scaling from X -> X-1, where X > 2
        //  also we can block scale down to 1, if we don't have sufficient distinct nodes
        //  to place all the other volume replicas

        tracing::debug!("Restricted Affinity Group Nodes: {restricted_nodes:?}");
        tracing::debug!("Candidate for removal: {}", candidate.spec().uuid);

        for repl in &self.healthy {
            let Some(node) = repl.node_spec() else {
                continue;
            };
            if restricted_nodes.get(node.id()).is_none()
                && (repl.valid_topology() || !candidate.valid_topology())
            {
                replicas_in_unrestricted_nodes = true;
                break;
            }
        }

        if replicas_in_unrestricted_nodes {
            Some(Some(candidate))
        } else {
            Some(None)
        }
    }

    /// Returns the replica of a drain's volume which should be removed now, if any.
    /// While the drain's spare is being unwound, see [`Self::unwind_removal_candidate`],
    /// otherwise see [`Self::moving_removal_candidate`].
    /// Like [`Self::next_down`]: `None` means there are no candidates (yet), `Some(None)` means
    /// that removing the candidate is restricted by the volume's replica count.
    pub(crate) fn next_drain_removal_candidate(
        self,
        drain_config: DrainConfig,
        evict_for_drain: bool,
    ) -> Option<Option<ReplicaItem>> {
        match &drain_config.unwind_spare {
            Some(unwind) => self.unwind_removal_candidate(&drain_config, unwind),
            None => self.moving_removal_candidate(&drain_config, evict_for_drain),
        }
    }

    /// Returns the moving replica of the drain if it is the one which should be removed now.
    /// Returns `Some(None)` if the remaining healthy replicas (excluding the moving one) are fewer
    /// than required: the desired count, or the desired count minus one when `evict_for_drain` is
    /// set. Returns `None` if the moving replica is not a candidate or it is not yet time to
    /// remove it.
    fn moving_removal_candidate(
        &self,
        drain_config: &DrainConfig,
        evict_for_drain: bool,
    ) -> Option<Option<ReplicaItem>> {
        let moving = drain_config.moving_replica();
        let moving_replica_item = self.find(moving)?;
        let num_replicas = self.context.spec.num_replicas as usize;
        // Removing the moving replica must not reduce the healthy count below the desired count,
        // unless the drain was requested to evict without waiting for a spare.
        let required_healthy = match evict_for_drain {
            true => num_replicas.saturating_sub(1),
            false => num_replicas,
        };
        if self.unrelated_healthy_count(moving) < required_healthy {
            return Some(None);
        }
        (evict_for_drain || self.spare_online(drain_config)).then_some(Some(moving_replica_item))
    }

    /// Returns the replica to remove while the drain's spare is being unwound.
    /// Returns `None` if the spare is not a replica of the volume or nothing may be removed yet.
    fn unwind_removal_candidate(
        &self,
        drain_config: &DrainConfig,
        unwind: &UnwindSpare,
    ) -> Option<Option<ReplicaItem>> {
        let spare = self.find(drain_config.spare()?)?;
        let spare_online = self.spare_online(drain_config);
        match unwind {
            UnwindSpare::Cancelled => {
                // We try to find any replica which is not a spare and unhealthy. If we can't
                // find any, then we remove spare irrespective of its state. If we can find and spare
                // is online then remove the unhealthy child.
                let unhealthy_non_spare = self
                    .unhealthy
                    .iter()
                    .find(|r| !drain_config.is_spare(r.spec().uuid.clone()));
                match unhealthy_non_spare {
                    None => Some(Some(spare)),
                    // The spare is not online yet, so there is nothing to remove for now.
                    Some(_) if !spare_online => None,
                    // This essentially replaces the single unhealthy child with spare. When there are
                    // more than one unhealthy child we should not remove among these as we don't know
                    // which may return first. So it's fine to wait until one of them recovers or gets
                    // fully rebuilt and gets online.
                    Some(unhealthy) if self.unhealthy.len() == 1 => Some(Some(unhealthy.clone())),
                    Some(_) => Some(None),
                }
            }
            UnwindSpare::Respare if spare_online => {
                self.moving_removal_candidate(drain_config, false)
            }
            UnwindSpare::Respare => Some(Some(spare)),
        }
    }

    /// Returns true if the spare replica of the drain is healthy and online.
    fn spare_online(&self, drain_config: &DrainConfig) -> bool {
        self.healthy.iter().any(|r| {
            drain_config.is_spare(r.spec().uuid.clone()) && r.state().is_some_and(|s| s.online())
        })
    }

    /// Returns the candidate for the given replica.
    fn find(&self, replica: &ReplicaId) -> Option<ReplicaItem> {
        self.unhealthy
            .iter()
            .chain(&self.healthy)
            .find(|r| r.spec().uuid == *replica)
            .cloned()
    }

    /// Number of healthy replicas which are not the moving replica of a drain.
    fn unrelated_healthy_count(&self, moving: &ReplicaId) -> usize {
        self.healthy
            .iter()
            .filter(|r| r.spec().uuid != *moving)
            .count()
    }

    fn new(context: GetChildForRemovalContext, items: Vec<ReplicaItem>) -> Self {
        let has_info = context.nexus_info.is_some();
        let is_healthy = |item: &&ReplicaItem| -> bool {
            match item.child_info() {
                Some(info) => info.healthy,
                None => !has_info,
            }
        };
        let is_not_healthy = |item: &&ReplicaItem| -> bool { !is_healthy(item) };
        Self {
            context,
            // replicas were sorted with the least preferred replica at the front
            // since we're going to "pop" them here, we now need to move the least preferred to the
            // back and that's why we need the "rev"
            healthy: items.iter().filter(is_healthy).rev().cloned().collect(),
            unhealthy: items.iter().filter(is_not_healthy).rev().cloned().collect(),
        }
    }
}

#[async_trait::async_trait(?Send)]
impl ResourceFilter for DecreaseVolumeReplica {
    type Request = GetChildForRemovalContext;
    type Item = ReplicaItem;

    fn data(&mut self) -> &mut ResourceData<Self::Request, Self::Item> {
        &mut self.data
    }

    fn collect(self) -> Vec<Self::Item> {
        self.data.list
    }
}

/// `VolumeReplicasForNexusCtx` context used by the filter functions for `AddVolumeNexusReplicas`
/// which is used to add replicas to a volume nexus.
#[derive(Clone)]
pub(crate) struct VolumeReplicasForNexusCtx {
    registry: Registry,
    vol_spec: VolumeSpec,
    nexus_spec: NexusSpec,
    nexus_info: Option<NexusInfo>,
    shutdown_failed_nexuses: Vec<ResourceMutex<NexusSpec>>,
    allocated_bytes: u64,
}

impl VolumeReplicasForNexusCtx {
    /// Get the volume spec.
    pub(crate) fn vol_spec(&self) -> &VolumeSpec {
        &self.vol_spec
    }
    /// Get the nexus spec.
    pub(crate) fn nexus_spec(&self) -> &NexusSpec {
        &self.nexus_spec
    }
    /// Get the current nexus persistent information.
    #[allow(dead_code)]
    pub(crate) fn nexus_info(&self) -> &Option<NexusInfo> {
        &self.nexus_info
    }
    /// Get the registry.
    #[allow(dead_code)]
    pub(crate) fn registry(&self) -> &Registry {
        &self.registry
    }
    /// Get the list of nexuses associated to the volume, which failed shutdown.
    pub(crate) fn shutdown_failed_nexuses(&self) -> &Vec<ResourceMutex<NexusSpec>> {
        &self.shutdown_failed_nexuses
    }
}

impl VolumeReplicasForNexusCtx {
    async fn new(
        registry: &Registry,
        vol_spec: &VolumeSpec,
        nx_spec: &NexusSpec,
    ) -> Result<Self, SvcError> {
        let nexus_info = registry
            .nexus_info(Some(&vol_spec.uuid), Some(&nx_spec.uuid), true, None)
            .await?;

        let shutdown_pending_nexuses = registry
            .specs()
            .volume_failed_shutdown_nexuses(&vol_spec.uuid)
            .await;

        let mut allocated_bytes = 0;
        for child in nexus_info.as_ref().map(|n| &n.children).unwrap_or(&vec![]) {
            if let Ok(replica) = registry.replica(&child.uuid).await {
                let bytes = replica.space.map(|s| s.allocated_bytes).unwrap_or_default();
                if bytes > allocated_bytes {
                    allocated_bytes = bytes;
                }
            }
        }

        Ok(Self {
            registry: registry.clone(),
            vol_spec: vol_spec.clone(),
            nexus_spec: nx_spec.clone(),
            nexus_info,
            shutdown_failed_nexuses: shutdown_pending_nexuses,
            allocated_bytes,
        })
    }
    async fn list(&self) -> Vec<ChildItem> {
        // find all replica states
        let state_replicas = self.registry.replicas().await;
        // find all replica specs which are not yet part of the nexus
        let spec_replicas = self
            .registry
            .specs()
            .volume_replicas(&self.vol_spec.uuid)
            .into_iter()
            .filter(|r| !self.nexus_spec.contains_replica(&r.lock().uuid));
        let pool_wrappers = self.registry.pool_wrappers().await;

        spec_replicas
            .filter_map(|replica_spec| {
                let replica_spec = replica_spec.lock().clone();
                let replica_state = state_replicas
                    .iter()
                    .find(|state| state.uuid == replica_spec.uuid);
                let child_info = self.nexus_info.as_ref().and_then(|n| {
                    n.children.iter().find(|c| {
                        if let Some(replica_state) = replica_state {
                            replica_state.uuid == c.uuid
                        } else {
                            false
                        }
                    })
                });

                let pool_id = replica_spec.pool.pool_name().clone();
                pool_wrappers
                    .iter()
                    .find(|p| p.id == pool_id)
                    .and_then(|pool| {
                        replica_state.map(|replica_state| {
                            let rebuild = Some(replica_rebuildable(
                                pool,
                                self.allocated_bytes,
                                replica_state,
                            ));

                            ChildItem::new(&replica_spec, replica_state, child_info, pool, rebuild)
                        })
                    })
            })
            .collect()
    }
}

/// Retrieve a list of healthy replicas to add to a volume nexus.
#[derive(Clone)]
pub(crate) struct AddVolumeNexusReplicas {
    data: ResourceData<VolumeReplicasForNexusCtx, ChildItem>,
}

impl AddVolumeNexusReplicas {
    async fn builder(
        vol_spec: &VolumeSpec,
        nx_spec: &NexusSpec,
        registry: &Registry,
    ) -> Result<Self, SvcError> {
        let context = VolumeReplicasForNexusCtx::new(registry, vol_spec, nx_spec).await?;
        let list = context.list().await;
        Ok(Self {
            data: ResourceData::new(context, list),
        })
    }

    /// Builder used to retrieve a list of healthy replicas to add to a volume nexus.
    /// The list follows a set of filters for replicas according to the following
    /// criteria (any order):
    /// 1. replicas which are not part of the given nexus already
    /// 2. use only replicas which report the status of online by their state
    /// 3. use only replicas which are large enough for the volume
    ///
    /// Sorted by:
    /// 1. nexus local replicas
    /// 2. replicas which have never been marked as faulted by io-engine
    /// 3. replicas from pools with more free space.
    pub(crate) async fn builder_with_defaults(
        vol_spec: &VolumeSpec,
        nx_spec: &NexusSpec,
        registry: &Registry,
    ) -> Result<Self, SvcError> {
        Ok(Self::builder(vol_spec, nx_spec, registry)
            .await?
            .filter(AddReplicaFilters::online)
            .filter(AddReplicaFilters::size)
            .filter(AddReplicaFilters::reservable)
            .sort_ctx(AddReplicaSorters::sort))
    }
}

#[async_trait::async_trait(?Send)]
impl ResourceFilter for AddVolumeNexusReplicas {
    type Request = VolumeReplicasForNexusCtx;
    type Item = ChildItem;

    fn data(&mut self) -> &mut ResourceData<Self::Request, Self::Item> {
        &mut self.data
    }

    fn collect(self) -> Vec<Self::Item> {
        self.data.list
    }
}

/// Snapshot a volume replica.
#[derive(Clone)]
pub(crate) struct SnapshotVolumeReplica {
    data: ResourceData<GetSuitablePoolsContext, PoolItem>,
}

impl SnapshotVolumeReplica {
    async fn builder(registry: &Registry, volume: &VolumeSpec, items: &[ChildItem]) -> Self {
        let allocated_bytes = AddVolumeReplica::allocated_bytes(registry, volume).await;

        Self {
            data: ResourceData::new(
                GetSuitablePoolsContext {
                    registry: registry.clone(),
                    spec: volume.clone(),
                    allocated_bytes,
                    move_repl: None,
                    snap_repl: true,
                    ag_restricted_nodes: None,
                    used_spread_labels: Default::default(),
                },
                PoolItemLister::list_for_snaps(registry, items).await,
            ),
        }
    }
    fn with_default_policy(self) -> Self {
        match self.data.context.as_thin() {
            true => self.with_simple_policy(),
            false => self.with_thick_policy(),
        }
    }
    fn with_thick_policy(self) -> Self {
        self.policy(ThickPolicy::new())
    }
    fn with_simple_policy(self) -> Self {
        let simple = SimplePolicy::new(&self.data.context().registry);
        self.policy(simple)
    }
    /// Default rules for replica snapshot selection when snapshot replicas for a volume.
    pub(crate) async fn builder_with_defaults(
        registry: &Registry,
        volume: &VolumeSpec,
        items: &[ChildItem],
    ) -> Self {
        Self::builder(registry, volume, items)
            .await
            .with_default_policy()
    }
}

#[async_trait::async_trait(?Send)]
impl ResourceFilter for SnapshotVolumeReplica {
    type Request = GetSuitablePoolsContext;
    type Item = PoolItem;

    fn data(&mut self) -> &mut ResourceData<Self::Request, Self::Item> {
        &mut self.data
    }

    fn collect(self) -> Vec<Self::Item> {
        self.data.list
    }
    fn collect_ext(
        self,
    ) -> (
        Vec<Self::Item>,
        BTreeMap<ResourceExcReason, Vec<Self::Item>>,
    ) {
        (self.data.list, self.data.out)
    }
}

/// Clone volume snapshot replicas.
#[derive(Clone)]
pub(crate) struct CloneVolumeSnapshot {
    data: ResourceData<GetSuitablePoolsContext, PoolItem>,
}

impl CloneVolumeSnapshot {
    async fn builder(
        registry: &Registry,
        spec: &VolumeSpec,
        snapshots: &[ReplicaSnapshot],
    ) -> Self {
        Self {
            data: ResourceData::new(
                GetSuitablePoolsContext {
                    registry: registry.clone(),
                    spec: spec.clone(),
                    allocated_bytes: Some(0),
                    move_repl: None,
                    snap_repl: false,
                    ag_restricted_nodes: None,
                    used_spread_labels: Default::default(),
                },
                PoolItemLister::list_for_clones(registry, snapshots).await,
            ),
        }
    }
    fn with_simple_policy(self) -> Self {
        let simple = SimplePolicy::new(&self.data.context().registry);
        self.policy(simple)
    }
    /// Default rules for replica snapshot selection when snapshot replicas for a volume.
    pub(crate) async fn builder_with_defaults(
        registry: &Registry,
        spec: &VolumeSpec,
        snapshots: &[ReplicaSnapshot],
    ) -> Self {
        Self::builder(registry, spec, snapshots)
            .await
            .with_simple_policy()
    }
}

#[async_trait::async_trait(?Send)]
impl ResourceFilter for CloneVolumeSnapshot {
    type Request = GetSuitablePoolsContext;
    type Item = PoolItem;

    fn data(&mut self) -> &mut ResourceData<Self::Request, Self::Item> {
        &mut self.data
    }

    fn collect(self) -> Vec<Self::Item> {
        self.data.list
    }
}

/// The context to check pool capacity for volume replica resize feasibility.
#[derive(Clone)]
pub(crate) struct ReplicaResizePoolsContext {
    registry: Registry,
    spec: VolumeSpec,
    allocated_bytes: Option<u64>,
    required_capacity: u64,
}

impl ReplicaResizePoolsContext {
    /// The additional capacity that we need.
    pub(crate) fn required_capacity(&self) -> u64 {
        self.required_capacity
    }

    /// Spec for the volume undergoing resize.
    pub(crate) fn spec(&self) -> &VolumeSpec {
        &self.spec
    }

    /// Get the currently allocated bytes (per replica).
    pub(crate) fn allocated_bytes(&self) -> &Option<u64> {
        &self.allocated_bytes
    }

    /// Helper util for overcommit checks.
    pub(crate) fn overcommit(&self, allowed_commit_percent: u64, pool: &PoolWrapper) -> bool {
        let max_cap_allowed = allowed_commit_percent * pool.capacity;
        (self.required_capacity + pool.commitment()) * 100 < max_cap_allowed
    }
}

/// Resize the replicas of a volume.
pub(crate) struct ResizeVolumeReplicas {
    data: ResourceData<ReplicaResizePoolsContext, ChildItem>,
}

impl ResizeVolumeReplicas {
    async fn builder(registry: &Registry, spec: &VolumeSpec, required_capacity: u64) -> Self {
        // Reuse the method from AddVolumeReplica even though name doesn't indicate the exact
        // purpose.
        let allocated_bytes = AddVolumeReplica::allocated_bytes(registry, spec).await;
        Self {
            data: ResourceData::new(
                ReplicaResizePoolsContext {
                    registry: registry.clone(),
                    spec: spec.clone(),
                    allocated_bytes,
                    required_capacity,
                },
                PoolItemLister::list_for_resize(registry, spec).await,
            ),
        }
    }

    fn with_default_policy(self) -> Self {
        match self.data.context.spec.as_thin() {
            true => self.with_simple_policy(),
            false => self.with_thick_policy(),
        }
    }
    fn with_thick_policy(self) -> Self {
        self.policy(ThickPolicy::new())
    }
    fn with_simple_policy(self) -> Self {
        let simple = SimplePolicy::new(&self.data.context().registry);
        self.policy(simple)
    }

    /// Default rules for replica filtering when resizing replicas for a volume.
    pub(crate) async fn builder_with_defaults(
        registry: &Registry,
        spec: &VolumeSpec,
        req_capacity: u64,
    ) -> Self {
        Self::builder(registry, spec, req_capacity)
            .await
            .with_default_policy()
    }
}

#[async_trait::async_trait(?Send)]
impl ResourceFilter for ResizeVolumeReplicas {
    type Request = ReplicaResizePoolsContext;
    type Item = ChildItem;

    fn data(&mut self) -> &mut ResourceData<Self::Request, Self::Item> {
        &mut self.data
    }

    fn collect(self) -> Vec<Self::Item> {
        self.data.list
    }
}
