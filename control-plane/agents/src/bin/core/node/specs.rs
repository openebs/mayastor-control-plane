use crate::controller::{
    registry::Registry,
    resources::{
        operations_helper::{
            GuardedOperationsHelper, OperationSequenceGuard, ResourceSpecs, ResourceSpecsLocked,
            SpecOperationsHelper,
        },
        OperationGuardArc, ResourceMutex, UpdateInnerValue,
    },
};
use agents::errors::{NodeNotFound, SvcError};
use snafu::OptionExt;
use stor_port::{
    pstor::StorableObject,
    transport_api::ResourceKind,
    types::v0::{
        store::{
            node::{NodeLabelOp, NodeOperation, NodeSpec, NodeUnLabelOp},
            SpecStatus, SpecTransaction,
        },
        transport::{Deregister, NodeBugFix, NodeId, Register},
    },
};

impl Registry {
    /// Acquire the current node and resolve any unconfirmed registration before a full-spec write.
    pub(crate) async fn guarded_node(
        &self,
        node_id: &NodeId,
    ) -> Result<OperationGuardArc<NodeSpec>, SvcError> {
        let node = self.specs().node_rsc(node_id)?;
        let mut guard = self.specs().guard_current_node(node).await?;
        let pending = guard.lock().store_pending();
        if pending {
            match self.recover_registration(&guard).await {
                Ok((stored, revision)) => self.refresh_node(&mut guard, stored, revision).await?,
                Err(error @ SvcError::NodeNotFound { .. }) => return Err(error),
                Err(SvcError::StoreMissingEntry { .. }) => {
                    self.forget_node(node_id).await;
                    return Err(SvcError::NodeNotFound {
                        node_id: node_id.clone(),
                    });
                }
                Err(error) => {
                    tracing::warn!(%node_id, %error, "Failed to recover node registration");
                    return Err(SvcError::StoreDirty {
                        kind: ResourceKind::Node,
                        id: node_id.to_string(),
                    });
                }
            }
        }
        Ok(guard)
    }

    /// Called under the old generation's guard after etcd confirms its removal.
    async fn forget_node(&self, id: &NodeId) {
        self.nodes().write().await.remove(id);
        self.specs().remove_node(id);
    }

    async fn refresh_node(
        &self,
        guard: &mut OperationGuardArc<NodeSpec>,
        stored: NodeSpec,
        revision: i64,
    ) -> Result<(), SvcError> {
        if guard.lock().mod_revision().is_none() {
            self.specs()
                .write()
                .nodes
                .insert_registered(stored, revision);
        } else {
            let previous_version = guard.as_ref().label_version();
            guard.commit_node(stored, revision);
            guard.update();
            if guard.as_ref().label_version() == previous_version {
                return Ok(());
            }
        }
        // A matching heartbeat will now skip the normal registration path.
        self.update_label_version().await
    }

    /// Only recover in place if the key still belongs to the guarded node.
    async fn load_node(
        &self,
        guard: &OperationGuardArc<NodeSpec>,
    ) -> Result<(NodeSpec, i64), SvcError> {
        let node = guard.as_ref();
        let (stored, revision, created) = self
            .load_obj_with_revisions::<NodeSpec>(&node.key())
            .await?;
        // A key created after our last confirmed write must be a different incarnation,
        // even if its fields are identical. Invalidate this guard and its waiters.
        let cached = guard.lock().mod_revision();
        if cached.is_some_and(|last| created > last) {
            self.nodes().write().await.remove(node.id());
            self.specs()
                .write()
                .nodes
                .insert_registered(stored, revision);
            self.update_label_version().await?;
            return Err(SvcError::NodeNotFound {
                node_id: node.id().clone(),
            });
        }
        Ok((stored, revision))
    }

    async fn recover_registration(
        &self,
        guard: &OperationGuardArc<NodeSpec>,
    ) -> Result<(NodeSpec, i64), SvcError> {
        let (stored, revision) = self.load_node(guard).await?;
        // Advance the revision so a timed-out CAS cannot land after this read.
        let committed = self.store_obj_cas(&stored, revision).await?;
        Ok((stored, committed))
    }
}

impl ResourceSpecsLocked {
    /// Reject a waiter if its node was removed or replaced while it waited.
    async fn guard_current_node(
        &self,
        node: ResourceMutex<NodeSpec>,
    ) -> Result<OperationGuardArc<NodeSpec>, SvcError> {
        let guard = node.operation_guard_wait().await?;
        if !self.read().nodes.is_current(&guard) {
            return Err(SvcError::NodeNotFound {
                node_id: guard.as_ref().id().clone(),
            });
        }
        Ok(guard)
    }

    /// Register the node, returning whether the spec was persisted.
    pub(crate) async fn register_node(
        &self,
        registry: &Registry,
        node: &Register,
    ) -> Result<bool, SvcError> {
        let (guard, next, revision) = loop {
            let resource = {
                let mut specs = self.write();
                let Some(resource) = specs.nodes.get(&node.id).cloned() else {
                    let next = NodeSpec::from(node);
                    let pending = specs.nodes.insert(next.clone());
                    break (pending.operation_guard()?, next, 0);
                };
                resource
            };
            let guard = self.guard_current_node(resource).await?;
            let current = guard.as_ref();
            let pending = guard.lock().store_pending();
            if !pending && current.matches_registration(node) {
                return Ok(false);
            }
            // Refreshing from etcd would discard an operation still awaiting reconciliation.
            current.busy()?;
            let (mut next, revision) = if pending {
                match registry.load_node(&guard).await {
                    Err(SvcError::StoreMissingEntry { .. }) => {
                        // Invalidate old waiters and rebuild from the registration alone.
                        registry.forget_node(&node.id).await;
                        continue;
                    }
                    result => result?,
                }
            } else {
                (current.clone(), guard.confirmed_revision()?)
            };
            next.apply_registration(node);
            break (guard, next, revision);
        };
        guard.persist_node(registry, next, revision).await?;
        Ok(true)
    }

    /// Deregister the node by marking it as shutdown.
    pub(crate) async fn deregister_node(
        &self,
        registry: &Registry,
        node: &Deregister,
    ) -> Result<(), SvcError> {
        let Some(resource) = self.read().nodes.get(&node.id).cloned() else {
            return Ok(());
        };
        let guard = self.guard_current_node(resource).await?;
        if guard.as_ref().is_shutdown() && !guard.lock().store_pending() {
            return Ok(());
        }
        let mut next = guard.as_ref().clone();
        next.busy()?;
        next.set_shutdown(true);
        guard
            .persist_node(registry, next, guard.confirmed_revision()?)
            .await
    }

    /// Get node spec by its `NodeId`
    pub(crate) fn node_rsc(&self, node_id: &NodeId) -> Result<ResourceMutex<NodeSpec>, SvcError> {
        self.read()
            .nodes
            .get_registered(node_id)
            .cloned()
            .context(NodeNotFound {
                node_id: node_id.to_owned(),
            })
    }

    /// Get cloned node spec by its `NodeId`
    pub(crate) fn node(&self, node_id: &NodeId) -> Result<NodeSpec, SvcError> {
        self.node_rsc(node_id).map(|n| n.lock().clone())
    }

    /// Get all locked node specs
    pub(crate) fn nodes_rsc(&self) -> Vec<ResourceMutex<NodeSpec>> {
        self.read().nodes.registered().cloned().collect()
    }

    /// Get all node specs cloned
    pub(crate) fn nodes(&self) -> Vec<NodeSpec> {
        self.nodes_rsc()
            .into_iter()
            .map(|n| n.lock().clone())
            .collect()
    }

    /// Worker that reconciles dirty NodeSpec's with the persistent store.
    /// This is useful when node operations are performed but we fail to
    /// update the spec with the persistent store.
    pub(crate) async fn reconcile_dirty_nodes(&self, registry: &Registry) -> bool {
        let mut pending_ops = false;

        // A first registration can commit but lose its reply and never send another heartbeat.
        let mut nodes = self.read().nodes.to_vec();
        nodes.retain(|node| {
            let current = node.lock();
            current.has_pending_op() || current.mod_revision().is_none()
        });
        for node in nodes {
            if let Ok(mut guard) = node.operation_guard() {
                if !self.read().nodes.is_current(&guard) {
                    continue;
                }
                // A failed write may have committed, or another writer may have won.
                // Only retry the pending operation against its original revision.
                let id = guard.as_ref().id().clone();
                match registry.load_node(&guard).await {
                    Ok((stored, revision)) if guard.lock().mod_revision() != Some(revision) => {
                        pending_ops |= stored.has_pending_op();
                        if let Err(error) =
                            registry.refresh_node(&mut guard, stored, revision).await
                        {
                            tracing::warn!(%id, %error, "Failed to refresh node label version");
                            pending_ops = true;
                        }
                        continue;
                    }
                    Ok(_) => {}
                    Err(SvcError::NodeNotFound { .. }) => continue,
                    Err(SvcError::StoreMissingEntry { .. }) => {
                        registry.forget_node(&id).await;
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(%id, %error, "Failed to reload dirty node");
                        pending_ops = true;
                        continue;
                    }
                }
                if !guard.handle_incomplete_ops(registry).await {
                    pending_ops = true;
                }
            }
        }
        pending_ops
    }

    /// Get all cordoned nodes.
    pub(crate) fn cordoned_nodes(&self) -> Vec<NodeSpec> {
        self.nodes_rsc()
            .into_iter()
            .filter_map(|node_spec| {
                let spec = node_spec.lock();
                spec.cordoned().then(|| spec.clone())
            })
            .collect()
    }

    /// Remove the Node `id` from the spec list.
    pub(crate) fn remove_node(&self, id: &NodeId) {
        self.write().nodes.remove(id);
    }

    /// On replica creation, update the node's replica count.
    pub(crate) fn node_on_repl_create(&self, node_id: &NodeId) {
        let Ok(node) = self.node_rsc(node_id) else {
            return;
        };

        let mut node = node.lock();
        node.metadata.runtime.replica_count += 1;
    }
    /// On replica deletion, update the node's replica count.
    pub(crate) fn node_on_repl_destroy(&self, node_id: &NodeId) {
        let Ok(node) = self.node_rsc(node_id) else {
            return;
        };

        let mut node = node.lock();
        node.metadata.runtime.replica_count = node.metadata.runtime.replica_count.saturating_sub(1);
    }

    /// On replica snapshot creation, update the node's snapshot count.
    pub(crate) fn node_on_snap_create(&self, node_id: &NodeId) {
        let Ok(node) = self.node_rsc(node_id) else {
            return;
        };

        let mut node = node.lock();
        node.metadata.runtime.snapshot_count += 1;
    }
    /// On replica snapshot deletion, update the node's snapshot count.
    pub(crate) fn node_on_snap_destroy(&self, node_id: &NodeId) {
        let Ok(node) = self.node_rsc(node_id) else {
            return;
        };

        let mut node = node.lock();
        node.metadata.runtime.snapshot_count =
            node.metadata.runtime.snapshot_count.saturating_sub(1);
    }

    /// On pool creation, update the node's pool count.
    pub(crate) fn on_pool_create(&self, node_id: &NodeId) {
        let Ok(node) = self.node_rsc(node_id) else {
            return;
        };

        let mut node = node.lock();
        node.metadata.runtime.pool_count += 1;
    }
    /// On pool deletion, update the node's pool count.
    pub(crate) fn on_pool_destroy(&self, node_id: &NodeId) {
        let Ok(node) = self.node_rsc(node_id) else {
            return;
        };

        let mut node = node.lock();
        node.metadata.runtime.pool_count = node.metadata.runtime.pool_count.saturating_sub(1);
    }
}

impl OperationGuardArc<NodeSpec> {
    pub(super) async fn persist_node(
        &self,
        registry: &Registry,
        next: NodeSpec,
        revision: i64,
    ) -> Result<(), SvcError> {
        let recovering_create = {
            let mut current = self.lock();
            let recovering_create = current.store_pending() && current.mod_revision().is_none();
            current.mark_store_pending();
            recovering_create
        };
        let committed = registry.store_obj_cas(&next, revision).await?;
        if recovering_create {
            registry
                .specs()
                .write()
                .nodes
                .insert_registered(next, committed);
        } else {
            self.commit_node(next, committed);
        }
        Ok(())
    }

    fn commit_node(&self, mut next: NodeSpec, revision: i64) {
        // Counts and the drain timestamp live only in memory and can change during the RPC.
        let mut current = self.lock();
        next.copy_runtime_from(&current);
        *current = next;
        current.confirm_store(revision);
    }

    pub(super) fn confirmed_revision(&self) -> Result<i64, SvcError> {
        self.lock()
            .mod_revision()
            .ok_or_else(|| SvcError::Conflict {
                kind: ResourceKind::Node,
                id: self.as_ref().id().to_string(),
            })
    }
}

impl ResourceSpecs {
    /// Check if the given node has the given fix.
    pub(crate) fn node_has_fix(&self, node_id: &NodeId, fix: &NodeBugFix) -> Result<(), SvcError> {
        if let Some(node) = self.nodes.get_registered(node_id) {
            if !node.lock().has_fix(fix) {
                return Err(SvcError::UpgradeRequiredToRebuild {});
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl GuardedOperationsHelper for OperationGuardArc<NodeSpec> {
    type Create = NodeSpec;
    type Owners = ();
    type Status = ();
    type State = NodeSpec;
    type UpdateOp = NodeOperation;
    type Inner = NodeSpec;

    fn remove_spec(&self, registry: &Registry) {
        let id = self.lock().id().clone();
        registry.specs().remove_node(&id);
    }
}

#[async_trait::async_trait]
impl SpecOperationsHelper for NodeSpec {
    type Create = NodeSpec;
    type Owners = ();
    type Status = ();
    type State = NodeSpec;
    type UpdateOp = NodeOperation;

    async fn start_update_op(
        &mut self,
        _: &Registry,
        _state: &Self::State,
        op: Self::UpdateOp,
    ) -> Result<(), SvcError> {
        match &op {
            NodeOperation::Cordon(label) | NodeOperation::Drain(label) => {
                // Do not allow the same label to be applied more than once.
                if self.has_cordon_label(label) {
                    Err(SvcError::CordonLabel {
                        node_id: self.id().to_string(),
                        label: label.clone(),
                    })
                } else {
                    self.start_op(op);
                    Ok(())
                }
            }
            NodeOperation::Uncordon(label) => {
                // Check that the label is present.
                if !self.has_cordon_label(label) {
                    Err(SvcError::UncordonLabel {
                        node_id: self.id().to_string(),
                        label: label.clone(),
                    })
                } else {
                    self.start_op(op);
                    Ok(())
                }
            }
            NodeOperation::Label(NodeLabelOp { labels, overwrite }) => {
                let (existing, conflict) = self.label_collisions(labels);
                if !*overwrite && !existing.is_empty() {
                    Err(SvcError::LabelsExists {
                        resource: ResourceKind::Node,
                        id: self.id().to_string(),
                        labels: format!("{existing:?}"),
                        conflict,
                    })
                } else {
                    self.start_op(op);
                    Ok(())
                }
            }
            NodeOperation::Unlabel(NodeUnLabelOp { label_key }) => {
                // Check that the label is present.
                match self.has_labels_key(label_key) {
                    false => Err(SvcError::LabelNotFound {
                        resource: ResourceKind::Node,
                        id: self.id().to_string(),
                        label_key: label_key.to_string(),
                    }),
                    true => {
                        self.start_op(op);
                        Ok(())
                    }
                }
            }
            _ => {
                self.start_op(op);
                Ok(())
            }
        }
    }
    fn start_create_op(&mut self, _request: &Self::Create) {
        unimplemented!();
    }
    fn start_destroy_op(&mut self) {
        self.start_op(NodeOperation::Destroy);
    }

    fn dirty(&self) -> bool {
        self.has_pending_op()
    }
    fn kind(&self) -> ResourceKind {
        ResourceKind::Node
    }
    fn uuid_str(&self) -> String {
        self.id().to_string()
    }
    fn status(&self) -> SpecStatus<Self::Status> {
        self.status.clone()
    }
    fn set_status(&mut self, status: SpecStatus<Self::Status>) {
        self.status = status;
    }
    fn operation_result(&self) -> Option<Option<bool>> {
        self.operation.as_ref().map(|r| r.result)
    }
}
