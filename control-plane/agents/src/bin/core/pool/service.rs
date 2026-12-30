use crate::controller::{
    registry::Registry,
    resources::{
        operations::{
            ResourceDrain, ResourceLabel, ResourceLifecycle, ResourceResize, ResourceSharing,
        },
        operations_helper::{OperationSequenceGuard, ResourceSpecsLocked},
        OperationGuardArc, ResourceMutex,
    },
    wrapper::GetterOps,
};
use agents::errors::{PoolNotFound, ReplicaNotFound, SvcError};
use grpc::{
    context::Context,
    operations::{
        pool::traits::{
            CreatePoolInfo, DestroyPoolInfo, ExpandPoolInfo, LabelPoolInfo, PoolDrainRequest,
            PoolOperations, UnlabelPoolInfo,
        },
        replica::traits::{
            CreateReplicaInfo, DestroyReplicaInfo, ReplicaOperations, ResizeReplicaInfo,
            ShareReplicaInfo, UnshareReplicaInfo,
        },
    },
};
use stor_port::{
    transport_api::{
        v0::{Pools, Replicas},
        ReplyError, ResourceKind,
    },
    types::v0::{
        store::{pool::PoolSpec, replica::ReplicaSpec},
        transport::{
            CreatePool, CreateReplica, DestroyPool, DestroyReplica, DiskSmart, ExpandPool, Filter,
            GetPools, GetPoolsSmartResponse, GetReplicas, LabelPool, NodeId, Pool,
            PoolDeleteResult, PoolError, PoolErrorCode, PoolId, PoolSmart, Replica, ResizeReplica,
            ShareReplica, UnlabelPool, UnshareReplica, VolumeId,
        },
    },
};

use crate::controller::{
    io_engine::PoolApi,
    resources::{operations::ResourceCordon, ResourceUid},
};
use grpc::operations::pool::traits::{
    ClearErrorsRequest, GetPoolsSmartFilter, GetPoolsSmartRequest, PoolCordonRequest,
    PoolCreateError,
};
use snafu::OptionExt;

#[derive(Debug, Clone)]
pub(super) struct Service {
    registry: Registry,
}

#[tonic::async_trait]
impl PoolOperations for Service {
    async fn create(
        &self,
        pool: &dyn CreatePoolInfo,
        _ctx: Option<Context>,
    ) -> Result<Pool, PoolCreateError> {
        let mut req: CreatePool = pool.into();
        let service = self.clone();
        // Set the cluster_size which is potentially configured via cli args.
        // Setting it as early as possible otherwise we'll have to make CreatePool
        // request mutable in the ResourceLifecycle trait.
        req.cluster_size = pool.cluster_size().or(self.registry.pool_cluster_size());
        let pool = Context::spawn(async move { service.create_pool(&req).await }).await??;
        Ok(pool)
    }

    async fn destroy(
        &self,
        pool: &dyn DestroyPoolInfo,
        _ctx: Option<Context>,
    ) -> Result<Option<PoolDeleteResult>, ReplyError> {
        let req = pool.into();
        let service = self.clone();
        let result = Context::spawn(async move { service.destroy_pool(&req).await }).await??;
        Ok(result)
    }

    async fn get(&self, filter: Filter, _ctx: Option<Context>) -> Result<Pools, ReplyError> {
        let req = GetPools { filter };
        let pools = self.get_pools(&req).await?;
        Ok(pools)
    }

    async fn label(
        &self,
        pool: &dyn LabelPoolInfo,
        _ctx: Option<Context>,
    ) -> Result<Pool, ReplyError> {
        let req = pool.into();
        let service = self.clone();
        let pool = Context::spawn(async move { service.label(&req).await }).await??;
        Ok(pool)
    }

    /// Remove the specified label key from the pool.
    async fn unlabel(
        &self,
        pool: &dyn UnlabelPoolInfo,
        _ctx: Option<Context>,
    ) -> Result<Pool, ReplyError> {
        let req: UnlabelPool = pool.into();
        let service = self.clone();
        if req.label_key().is_empty() {
            return Err(SvcError::InvalidLabel {
                labels: req.label_key(),
                resource_kind: ResourceKind::Pool,
            }
            .into());
        }
        let pool = Context::spawn(async move { service.unlabel(&req).await }).await??;
        Ok(pool)
    }

    async fn cordon(&self, info: PoolCordonRequest) -> Result<Pool, ReplyError> {
        let service = self.clone();
        let pool = Context::spawn(async move { service.cordon(info).await }).await??;
        Ok(pool)
    }

    async fn uncordon(&self, info: PoolCordonRequest) -> Result<Pool, ReplyError> {
        let service = self.clone();
        let pool = Context::spawn(async move { service.uncordon(info).await }).await??;
        Ok(pool)
    }

    async fn expand(&self, request: &dyn ExpandPoolInfo) -> Result<Pool, ReplyError> {
        let req: ExpandPool = request.into();
        let service = self.clone();
        let pool = Context::spawn(async move { service.expand(&req).await }).await??;
        Ok(pool)
    }

    async fn clear_errors(&self, request: &ClearErrorsRequest) -> Result<Pool, ReplyError> {
        let request = request.clone();
        let service = self.clone();
        let pool = Context::spawn(async move { service.clear_errors(request).await }).await??;
        Ok(pool)
    }

    async fn drain(&self, request: &PoolDrainRequest) -> Result<Pool, ReplyError> {
        let request = request.clone();
        let service = self.clone();
        let pool = Context::spawn(async move { service.drain(request).await }).await??;
        Ok(pool)
    }
    async fn get_pools_smart(
        &self,
        request: &GetPoolsSmartRequest,
    ) -> Result<GetPoolsSmartResponse, ReplyError> {
        let request = request.clone();
        let service = self.clone();
        let response =
            Context::spawn(async move { service.get_pools_smart_inner(&request).await }).await??;
        Ok(response)
    }
}

#[tonic::async_trait]
impl ReplicaOperations for Service {
    async fn create(
        &self,
        req: &dyn CreateReplicaInfo,
        _ctx: Option<Context>,
    ) -> Result<Replica, ReplyError> {
        let create_replica = req.into();
        let service = self.clone();
        let replica =
            Context::spawn(async move { service.create_replica(&create_replica).await }).await??;
        Ok(replica)
    }

    async fn get(&self, filter: Filter, _ctx: Option<Context>) -> Result<Replicas, ReplyError> {
        let req = GetReplicas { filter };
        let replicas = self.get_replicas(&req).await?;
        Ok(replicas)
    }

    async fn destroy(
        &self,
        req: &dyn DestroyReplicaInfo,
        _ctx: Option<Context>,
    ) -> Result<(), ReplyError> {
        let destroy_replica = req.into();
        let service = self.clone();
        Context::spawn(async move { service.destroy_replica(&destroy_replica).await }).await??;
        Ok(())
    }

    async fn share(
        &self,
        req: &dyn ShareReplicaInfo,
        _ctx: Option<Context>,
    ) -> Result<String, ReplyError> {
        let share_replica = req.into();
        let service = self.clone();
        let response =
            Context::spawn(async move { service.share_replica(&share_replica).await }).await??;
        Ok(response)
    }

    async fn unshare(
        &self,
        req: &dyn UnshareReplicaInfo,
        _ctx: Option<Context>,
    ) -> Result<(), ReplyError> {
        let unshare_replica = req.into();
        let service = self.clone();
        Context::spawn(async move { service.unshare_replica(&unshare_replica).await }).await??;
        Ok(())
    }

    async fn resize(
        &self,
        req: &dyn ResizeReplicaInfo,
        _ctx: Option<Context>,
    ) -> Result<Replica, ReplyError> {
        let resize_replica = req.into();
        let service = self.clone();
        let replica =
            Context::spawn(async move { service.resize_replica(&resize_replica).await }).await??;
        Ok(replica)
    }
}

impl Service {
    pub(super) fn new(registry: Registry) -> Self {
        Self { registry }
    }
    fn specs(&self) -> &ResourceSpecsLocked {
        self.registry.specs()
    }

    /// Get pools according to the filter
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id))]
    pub(super) async fn get_pools(&self, request: &GetPools) -> Result<Pools, SvcError> {
        let filter = request.filter.clone();
        match filter {
            Filter::None => self.node_pools(None, None).await,
            Filter::Node(node_id) => self.node_pools(Some(node_id), None).await,
            Filter::NodePool(node_id, pool_id) => {
                tracing::Span::current().record("pool.id", pool_id.as_str());
                self.node_pools(Some(node_id), Some(pool_id)).await
            }
            Filter::Pool(pool_id) => {
                tracing::Span::current().record("pool.id", pool_id.as_str());
                self.node_pools(None, Some(pool_id)).await
            }
            Filter::Volume(volume_id) => self.volume_pools(Some(volume_id)).await,
            _ => Err(SvcError::InvalidFilter { filter }),
        }
    }

    /// Get pools associated with the volume.
    async fn volume_pools(&self, volume_id: Option<VolumeId>) -> Result<Pools, SvcError> {
        let pools = match volume_id {
            Some(vid) => self.registry.get_volume_opts_pools(vid).await?,
            None => self.registry.get_node_opt_pools(None).await?,
        };
        Ok(Pools(pools))
    }

    /// Get pools from nodes.
    async fn node_pools(
        &self,
        node_id: Option<NodeId>,
        pool_id: Option<PoolId>,
    ) -> Result<Pools, SvcError> {
        let pools = match pool_id {
            Some(id) if node_id.is_none() => {
                vec![self.registry.ctrl_pool(&id).await?]
            }
            Some(id) => {
                let pools = self.registry.get_node_opt_pools(node_id).await?;
                let pools: Vec<Pool> = pools.iter().filter(|p| p.id() == &id).cloned().collect();
                if pools.is_empty() {
                    return Err(SvcError::PoolNotFound { pool_id: id });
                }
                pools
            }
            None => self.registry.get_node_opt_pools(node_id).await?,
        };
        Ok(Pools(pools))
    }

    /// Get replicas according to the filter
    #[tracing::instrument(level = "info", skip(self), err)]
    pub(super) async fn get_replicas(&self, request: &GetReplicas) -> Result<Replicas, SvcError> {
        let filter = request.filter.clone();
        match filter {
            Filter::None => Ok(self.registry.replicas().await),
            Filter::Node(node_id) => self.registry.node_replicas(&node_id).await,
            Filter::NodePool(node_id, pool_id) => {
                let node = self.registry.node_wrapper(&node_id).await?;
                let pool_wrapper = node
                    .pool_wrapper(&pool_id)
                    .await
                    .context(PoolNotFound { pool_id })?;
                Ok(pool_wrapper.replicas().clone())
            }
            Filter::Pool(pool_id) => {
                let pool_wrapper = self.registry.pool_wrapper(&pool_id).await?;
                Ok(pool_wrapper.replicas().clone())
            }
            Filter::NodePoolReplica(node_id, pool_id, replica_id) => {
                let node = self.registry.node_wrapper(&node_id).await?;
                let pool_wrapper = node
                    .pool_wrapper(&pool_id)
                    .await
                    .context(PoolNotFound { pool_id })?;
                let replica = pool_wrapper
                    .replica(&replica_id)
                    .context(ReplicaNotFound { replica_id })?;
                Ok(vec![replica.clone()])
            }
            Filter::NodeReplica(node_id, replica_id) => {
                let node = self.registry.node_wrapper(&node_id).await?;
                let replica = node
                    .replica(&replica_id)
                    .await
                    .context(ReplicaNotFound { replica_id })?;
                Ok(vec![replica])
            }
            Filter::PoolReplica(pool_id, replica_id) => {
                let pool_wrapper = self.registry.pool_wrapper(&pool_id).await?;
                let replica = pool_wrapper
                    .replica(&replica_id)
                    .context(ReplicaNotFound { replica_id })?;
                Ok(vec![replica.clone()])
            }
            Filter::Replica(replica_id) => {
                let replica = self.registry.replica(&replica_id).await?;
                Ok(vec![replica])
            }
            Filter::Volume(volume_id) => {
                let volume = self.registry.volume_state(&volume_id).await?;
                let replicas = self.registry.replicas().await.into_iter();
                let replicas = replicas
                    .filter(|r| {
                        if let Some(spec) = self.specs().replica_rsc(&r.uuid) {
                            let spec = spec.lock().clone();
                            spec.owners.owned_by(&volume.uuid)
                        } else {
                            false
                        }
                    })
                    .collect();
                Ok(replicas)
            }
            _ => Err(SvcError::InvalidFilter { filter }),
        }
        .map(Replicas)
    }

    /// Get the resourced PoolSpec for the given pool `id`, if any exists.
    pub(crate) fn locked_pool(&self, pool: &PoolId) -> Option<ResourceMutex<PoolSpec>> {
        self.specs().pool_rsc(pool)
    }
    /// Get the guarded PoolSpec for the given pool `id`, if any exists.
    pub(crate) async fn pool_opt(
        &self,
        pool: &PoolId,
    ) -> Result<Option<OperationGuardArc<PoolSpec>>, SvcError> {
        Ok(match self.locked_pool(pool) {
            None => None,
            Some(pool) => Some(pool.operation_guard_wait().await?),
        })
    }
    /// Get the guarded PoolSpec for the given pool `id`, which must reside on the given node,
    /// if a node is specified. A pool which exists but resides elsewhere is reported as not found.
    pub(crate) async fn guarded_pool_on_node(
        &self,
        pool: &PoolId,
        node: Option<&NodeId>,
    ) -> Result<OperationGuardArc<PoolSpec>, SvcError> {
        let guarded_pool = self.specs().guarded_pool(pool).await?;
        match node {
            Some(node) if &guarded_pool.as_ref().node != node => Err(SvcError::PoolNotFound {
                pool_id: pool.to_owned(),
            }),
            _ => Ok(guarded_pool),
        }
    }

    /// Create a pool using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.id))]
    pub(super) async fn create_pool(&self, request: &CreatePool) -> Result<Pool, SvcError> {
        OperationGuardArc::<PoolSpec>::create(&self.registry, request).await
    }

    /// Destroy a pool using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.id))]
    pub(super) async fn destroy_pool(
        &self,
        request: &DestroyPool,
    ) -> Result<Option<PoolDeleteResult>, SvcError> {
        let mut pool = self.pool_opt(&request.id).await?;
        pool.destroy(&self.registry, request).await
    }

    /// Create a replica using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(replica.uuid = %request.uuid))]
    pub(super) async fn create_replica(
        &self,
        request: &CreateReplica,
    ) -> Result<Replica, SvcError> {
        OperationGuardArc::<ReplicaSpec>::create(&self.registry, request).await
    }

    /// Destroy a replica using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(replica.uuid = %request.uuid))]
    pub(super) async fn destroy_replica(&self, request: &DestroyReplica) -> Result<(), SvcError> {
        let mut replica = self.specs().replica_opt(&request.uuid).await?;
        replica.as_mut().destroy(&self.registry, request).await
    }

    /// Share a replica using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(replica.uuid = %request.uuid))]
    pub(super) async fn share_replica(&self, request: &ShareReplica) -> Result<String, SvcError> {
        let mut replica = self.specs().replica_opt(&request.uuid).await?;
        replica.as_mut().share(&self.registry, request).await
    }

    /// Unshare a replica using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(replica.uuid = %request.uuid))]
    pub(super) async fn unshare_replica(&self, request: &UnshareReplica) -> Result<(), SvcError> {
        let mut replica = self.specs().replica_opt(&request.uuid).await?;
        replica.as_mut().unshare(&self.registry, request).await?;
        Ok(())
    }

    /// Resize a replica using the given parameters.
    #[tracing::instrument(level = "info", skip(self), err, fields(replica.uuid = %request.uuid))]
    pub(super) async fn resize_replica(
        &self,
        request: &ResizeReplica,
    ) -> Result<Replica, SvcError> {
        let mut replica = self.specs().replica(&request.uuid).await?;
        replica.resize(&self.registry, request).await
    }

    /// Label the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.pool_id))]
    async fn label(&self, request: &LabelPool) -> Result<Pool, SvcError> {
        let mut guarded_pool = self.specs().guarded_pool(&request.pool_id).await?;
        let spec = guarded_pool
            .label(&self.registry, request.labels(), request.overwrite())
            .await?;
        let state = self.registry.ctrl_pool_state(&request.pool_id).await.ok();
        Ok(Pool::new(spec, state))
    }

    /// Remove the specified label from  the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.pool_id))]
    async fn unlabel(&self, request: &UnlabelPool) -> Result<Pool, SvcError> {
        let mut guarded_pool = self.specs().guarded_pool(&request.pool_id).await?;
        let spec = guarded_pool
            .unlabel(&self.registry, request.label_key())
            .await?;
        let state = self.registry.ctrl_pool_state(&request.pool_id).await.ok();
        Ok(Pool::new(spec, state))
    }

    /// Cordon the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.pool_id))]
    async fn cordon(&self, request: PoolCordonRequest) -> Result<Pool, SvcError> {
        let mut guarded_pool = self.specs().guarded_pool(&request.pool_id).await?;
        let spec = guarded_pool.cordon(&self.registry, request).await?;
        let state = self.registry.ctrl_pool_state(guarded_pool.uid()).await.ok();
        Ok(Pool::new(spec, state))
    }

    /// Uncordon the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.pool_id))]
    async fn uncordon(&self, request: PoolCordonRequest) -> Result<Pool, SvcError> {
        let mut guarded_pool = self.specs().guarded_pool(&request.pool_id).await?;
        let spec = guarded_pool.uncordon(&self.registry, request).await?;
        let state = self.registry.ctrl_pool_state(guarded_pool.uid()).await.ok();
        Ok(Pool::new(spec, state))
    }

    /// Expands the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.id))]
    async fn expand(&self, request: &ExpandPool) -> Result<Pool, SvcError> {
        let mut pool = self.pool_opt(&request.id).await?;
        let pool = pool.resize(&self.registry, request).await?;
        Ok(pool)
    }

    /// Clear errors from the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.pool_id))]
    async fn clear_errors(&self, request: ClearErrorsRequest) -> Result<Pool, SvcError> {
        let mut guarded_pool = self.specs().guarded_pool(&request.pool_id).await?;
        let pool = guarded_pool.clear_errors(&self.registry, &request).await?;
        Ok(pool)
    }

    /// Drain the specified pool.
    #[tracing::instrument(level = "info", skip(self), err, fields(pool.id = %request.pool_id))]
    async fn drain(&self, request: PoolDrainRequest) -> Result<Pool, SvcError> {
        let mut guarded_pool = self
            .guarded_pool_on_node(&request.pool_id, request.node_id.as_ref())
            .await?;
        let spec = guarded_pool.drain(&self.registry, request).await?;
        guarded_pool.unwind_spares(&self.registry).await;
        let state = self.registry.ctrl_pool_state(guarded_pool.uid()).await.ok();
        Ok(Pool::new(spec, state))
    }

    /// Get SMART / health information for pools, dispatched by filter.
    /// Pools which are not loaded, eg: because their disk is gone, are reported from their specs.
    #[tracing::instrument(level = "info", skip(self), err)]
    async fn get_pools_smart_inner(
        &self,
        request: &GetPoolsSmartRequest,
    ) -> Result<GetPoolsSmartResponse, SvcError> {
        let (node_id, pool_id) = match &request.filter {
            GetPoolsSmartFilter::Node(node_id) => (node_id.clone(), None),
            GetPoolsSmartFilter::Pool(pool_id) => {
                (self.smart_pool_node(pool_id).await?, Some(pool_id))
            }
            GetPoolsSmartFilter::NodePool(node_id, pool_id) => {
                if &self.smart_pool_node(pool_id).await? != node_id {
                    return Err(SvcError::PoolNotFound {
                        pool_id: pool_id.clone(),
                    });
                }
                (node_id.clone(), Some(pool_id))
            }
        };

        // Fails if the node is not online.
        let node = self.registry.node_wrapper(&node_id).await?;
        let mut response = node.get_pools_smart(request).await?;

        // The io-engine leaves out the pools it has not loaded.
        let unloaded = self
            .specs()
            .pools()
            .into_iter()
            .filter(|spec| spec.node == node_id && pool_id.is_none_or(|id| id == &spec.id))
            .filter(|spec| !response.pools.iter().any(|p| p.name == spec.id.as_str()))
            .map(|spec| unloaded_pool_smart(&spec))
            .collect::<Vec<_>>();
        response.pools.extend(unloaded);

        Ok(response)
    }

    /// Get the node of the pool, using its spec when the pool is not loaded on any node.
    async fn smart_pool_node(&self, pool_id: &PoolId) -> Result<NodeId, SvcError> {
        match self.registry.pool_node(pool_id).await {
            Some(node_id) => Ok(node_id),
            None => self.specs().spec_pool_node(pool_id).context(PoolNotFound {
                pool_id: pool_id.clone(),
            }),
        }
    }
}

/// SMART response for a pool which is not loaded by the io-engine: there is no SMART data, only
/// the reason why the pool is not loaded, when known.
fn unloaded_pool_smart(spec: &PoolSpec) -> PoolSmart {
    let diag = spec.metadata.runtime.diag.as_ref();
    let error = diag
        .and_then(|diag| diag.error.as_ref())
        // The node has just replied, so these are left over from when it was not online.
        .filter(|error| {
            !matches!(
                error.code,
                PoolErrorCode::NodeIsOffline | PoolErrorCode::NodeIsUnknown
            )
        });
    let error = match error {
        Some(PoolError {
            code,
            msg: Some(msg),
        }) => format!("pool is not loaded: {code:?}: {msg}"),
        Some(PoolError { code, msg: None }) => format!("pool is not loaded: {code:?}"),
        None => "pool is not loaded".to_string(),
    };
    PoolSmart {
        name: spec.id.to_string(),
        node: spec.node.clone(),
        // Only the io-engine knows the pool uuid.
        uuid: String::new(),
        disks: spec
            .disks
            .iter()
            .map(|disk| DiskSmart {
                disk_uri: disk.to_string(),
                supported: false,
                smart: None,
                error: Some(error.clone()),
            })
            .collect(),
    }
}
