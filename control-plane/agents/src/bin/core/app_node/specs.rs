use crate::controller::{
    registry::Registry,
    resources::operations_helper::{OperationSequenceGuard, ResourceSpecs, ResourceSpecsLocked},
};
use agents::errors::SvcError;
use grpc::operations::{PaginatedResult, Pagination};
use stor_port::{
    pstor::{ObjectKey, StorableObject},
    transport_api::ResourceKind,
    types::v0::{
        store::app_node::AppNodeSpec,
        transport::{AppNodeId, DeregisterAppNode, RegisterAppNode},
    },
};

impl ResourceSpecs {
    /// Get a copy of all app node specs.
    pub(crate) fn app_node_specs(&self) -> Vec<AppNodeSpec> {
        self.app_nodes
            .registered()
            .map(|v| v.lock().clone())
            .collect()
    }
    /// Get a subset of app node specs based on the pagination argument.
    pub(crate) fn paginated_app_node_specs(
        &self,
        pagination: &Pagination,
    ) -> PaginatedResult<AppNodeSpec> {
        let mut nodes = self
            .app_nodes
            .registered()
            .skip(pagination.starting_token() as usize);
        let entries = nodes
            .by_ref()
            .take(pagination.max_entries() as usize)
            .map(|v| v.lock().clone())
            .collect();
        PaginatedResult::new(entries, nodes.next().is_none())
    }
}
impl ResourceSpecsLocked {
    /// Get a subset of app nodes based on the pagination argument.
    pub(crate) fn paginated_app_node_specs(
        &self,
        pagination: &Pagination,
    ) -> PaginatedResult<AppNodeSpec> {
        let specs = self.read();
        specs.paginated_app_node_specs(pagination)
    }

    /// Get a copy of all app node specs.
    pub(crate) fn app_node_specs(&self) -> Vec<AppNodeSpec> {
        let specs = self.read();
        specs.app_node_specs()
    }

    /// Get an app node spec using id.
    pub(crate) fn app_node_spec(&self, id: &AppNodeId) -> Option<AppNodeSpec> {
        let specs = self.read();
        specs
            .app_nodes
            .get_registered(id)
            .map(|spec| spec.lock().clone())
    }

    /// Register an app node from a CSI instance.
    pub(crate) async fn register_app_node(
        &self,
        registry: &Registry,
        req: &RegisterAppNode,
    ) -> Result<(), SvcError> {
        let next = AppNodeSpec::new(
            req.id.clone(),
            req.endpoint,
            req.labels.clone(),
            req.transport_caps.clone(),
        );
        let guard = loop {
            let resource = {
                let mut specs = self.write();
                let Some(resource) = specs.app_nodes.get(&req.id).cloned() else {
                    let pending = specs.app_nodes.insert(next.clone());
                    break pending.operation_guard()?;
                };
                resource
            };
            let guard = resource.operation_guard_wait().await?;
            // Retry the lookup if this entry was removed or replaced while we waited.
            if self.read().app_nodes.is_current(&guard) {
                break guard;
            }
        };
        let (cached, pending) = {
            let mut current = guard.lock();
            let cached = current.mod_revision();
            let pending = current.store_pending();
            if cached.is_some() && !pending && next == *current {
                return Ok(());
            }
            current.mark_store_pending();
            (cached, pending)
        };
        let revision = if pending {
            match registry.load_obj::<AppNodeSpec>(&next.key()).await {
                Ok((_, revision)) => revision,
                Err(SvcError::StoreMissingEntry { .. }) => 0,
                Err(error) => return Err(error),
            }
        } else {
            cached.unwrap_or(0)
        };
        let committed = registry.store_obj_cas(&next, revision).await?;
        // Only the original create can safely keep a delete queued on this resource.
        if !pending && cached.is_none() {
            guard.lock().confirm_store(committed);
        } else {
            self.write().app_nodes.insert_registered(next, committed);
        }
        Ok(())
    }

    /// Delete an app node while holding the same guard used by registration.
    pub(crate) async fn deregister_app_node(
        &self,
        registry: &Registry,
        req: &DeregisterAppNode,
    ) -> Result<(), SvcError> {
        let Some(resource) = self.read().app_nodes.get(&req.id).cloned() else {
            return Ok(());
        };
        let guard = resource.operation_guard_wait().await?;
        if !self.read().app_nodes.is_current(&guard) {
            return Ok(());
        }
        // A retry must target the same generation even if a replacement has identical fields.
        let revision = {
            let mut current = guard.lock();
            let revision = current.mod_revision().ok_or_else(|| SvcError::Conflict {
                kind: ResourceKind::AppNode,
                id: req.id.to_string(),
            })?;
            current.mark_store_pending();
            revision
        };
        registry
            .delete_kv_cas(&guard.as_ref().key().key(), revision)
            .await?;
        self.write().app_nodes.remove(&req.id);
        Ok(())
    }
}
