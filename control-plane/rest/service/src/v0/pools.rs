use super::*;
use grpc::operations::{
    pool::traits::{
        ClearErrors, ClearErrorsRequest, GetPoolsSmartFilter, GetPoolsSmartRequest,
        PoolCordonRequest, PoolDrainRequest, PoolOperations,
    },
    volume::traits::VolumeOperations,
};
use openapi::apis::pools_api::actix::server::{delNodePoolResponse, delPoolResponse};
use rest_client::versions::v0::{apis::Uuid, models::PoolClearErr};
use std::{collections::HashMap, convert::TryFrom};
use stor_port::{
    transport_api::{ReplyError, ReplyErrorKind, ResourceKind},
    types::v0::{
        openapi,
        store::pool::DrainPolicy,
        transport::{DestroyPool, ExpandPool, Filter, PoolSmart, UnlabelPool},
    },
    IntoOption,
};

fn client() -> impl PoolOperations {
    core_grpc().pool()
}

/// Get the volume replicas of the pool, each along with the properties of the volume owning it.
async fn pool_replicas_info(
    pool_id: String,
) -> Result<Vec<models::PoolReplicaInfo>, RestError<RestJsonError>> {
    let info = core_grpc()
        .volume()
        .get_pool_replicas_info(&pool_id.into(), None)
        .await?;

    Ok(info
        .replicas
        .into_iter()
        .map(|info| models::PoolReplicaInfo {
            id: info.replica.into(),
            kind: info.kind.into(),
            pool: info.pool.into(),
            node: info.node.into(),
            size: info.size,
            thin: info.thin,
            encrypted: info.encrypted,
            protocol: info.protocol.into(),
            usage: info.usage.into_opt(),
            volume: models::VolumeInfo {
                uuid: info.volume.uuid.into(),
                size: info.volume.size,
                thin: info.volume.thin,
                encrypted: info.volume.encrypted,
                cluster_size: info.volume.cluster_size,
                num_replicas: info.volume.num_replicas,
                labels: info.volume.labels,
                topology: info.volume.topology.into_opt(),
                affinity_group: info.volume.affinity_group.into_opt(),
            },
        })
        .collect())
}

/// Shared pool deletion logic. Returns `Some(result)` for purge, `None` for normal delete.
async fn destroy_pool(
    filter: Filter,
    body: Option<models::DeletePoolBody>,
) -> Result<Option<models::PoolDeleteResult>, RestError<RestJsonError>> {
    let body = body.unwrap_or_default();

    let destroy = match filter.clone() {
        Filter::NodePool(node_id, pool_id) => DestroyPool::new(node_id, pool_id)
            .with_purge(body.purge.unwrap_or(false))
            .with_accept(body.accept.unwrap_or(false))
            .with_accept_volume_loss(body.accept_volume_loss.unwrap_or(false))
            .with_accept_snapshot_loss(body.accept_snapshot_loss.unwrap_or(false)),
        Filter::Pool(pool_id) => {
            let node_id = match client().get(filter, None).await {
                Ok(pools) => pool(pool_id.to_string(), pools.into_inner().first())?.node(),
                Err(error) => return Err(RestError::from(error)),
            };
            DestroyPool::new(node_id, pool_id)
                .with_purge(body.purge.unwrap_or(false))
                .with_accept(body.accept.unwrap_or(false))
                .with_accept_volume_loss(body.accept_volume_loss.unwrap_or(false))
                .with_accept_snapshot_loss(body.accept_snapshot_loss.unwrap_or(false))
        }
        _ => {
            return Err(RestError::from(ReplyError {
                kind: ReplyErrorKind::Internal,
                resource: ResourceKind::Pool,
                source: "destroy_pool".to_string(),
                extra: "invalid filter for resource".to_string(),
            }))
        }
    };
    let result = client().destroy(&destroy, None).await?;

    Ok(result.map(Into::into))
}

#[async_trait::async_trait]
impl apis::actix_server::Pools for RestApi {
    async fn del_node_pool(
        Path((node_id, pool_id)): Path<(String, String)>,
        Body(body): Body<Option<models::DeletePoolBody>>,
    ) -> Result<delNodePoolResponse, RestError<RestJsonError>> {
        match destroy_pool(Filter::NodePool(node_id.into(), pool_id.into()), body).await? {
            Some(result) => Ok(delNodePoolResponse::Ok(result)),
            None => Ok(delNodePoolResponse::NoContent),
        }
    }

    async fn del_pool(
        Path(pool_id): Path<String>,
        Body(body): Body<Option<models::DeletePoolBody>>,
    ) -> Result<delPoolResponse, RestError<RestJsonError>> {
        match destroy_pool(Filter::Pool(pool_id.into()), body).await? {
            Some(result) => Ok(delPoolResponse::Ok(result)),
            None => Ok(delPoolResponse::NoContent),
        }
    }

    async fn get_node_pool(
        Path((node_id, pool_id)): Path<(String, String)>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let pool = pool(
            pool_id.clone(),
            client()
                .get(Filter::NodePool(node_id.into(), pool_id.into()), None)
                .await?
                .into_inner()
                .first(),
        )?;
        Ok(pool.into())
    }

    async fn get_node_pools(
        Path(id): Path<String>,
    ) -> Result<Vec<models::Pool>, RestError<RestJsonError>> {
        let pools = client().get(Filter::Node(id.into()), None).await?;
        Ok(pools.into_inner().into_iter().map(From::from).collect())
    }

    async fn get_pool(
        Path(pool_id): Path<String>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let pool = pool(
            pool_id.clone(),
            client()
                .get(Filter::Pool(pool_id.clone().into()), None)
                .await?
                .into_inner()
                .first(),
        )?;
        Ok(pool.into())
    }

    async fn get_pools(
        Query(volume_id): Query<Option<Uuid>>,
    ) -> Result<Vec<models::Pool>, RestError<RestJsonError>> {
        let pools = match volume_id {
            Some(vol_id) => client().get(Filter::Volume(vol_id.into()), None).await?,
            None => client().get(Filter::None, None).await?,
        };
        Ok(pools.into_inner().into_iter().map(From::from).collect())
    }

    async fn get_node_pools_smart(
        Path(id): Path<String>,
    ) -> Result<Vec<models::PoolSmart>, RestError<RestJsonError>> {
        let request = GetPoolsSmartRequest {
            filter: GetPoolsSmartFilter::Node(id.into()),
        };
        let pools = client().get_pools_smart(&request).await?;
        Ok(pools.pools.into_iter().map(From::from).collect())
    }

    async fn get_node_pool_smart(
        Path((node_id, pool_id)): Path<(String, String)>,
    ) -> Result<models::PoolSmart, RestError<RestJsonError>> {
        let request = GetPoolsSmartRequest {
            filter: GetPoolsSmartFilter::NodePool(node_id.into(), pool_id.clone().into()),
        };
        let pool = pool_smart(
            pool_id,
            client().get_pools_smart(&request).await?.pools.first(),
        )?;
        Ok(pool.into())
    }

    async fn get_pool_smart(
        Path(pool_id): Path<String>,
    ) -> Result<models::PoolSmart, RestError<RestJsonError>> {
        let request = GetPoolsSmartRequest {
            filter: GetPoolsSmartFilter::Pool(pool_id.clone().into()),
        };
        let pool = pool_smart(
            pool_id,
            client().get_pools_smart(&request).await?.pools.first(),
        )?;
        Ok(pool.into())
    }

    async fn get_pool_replicas_info(
        Path(pool_id): Path<String>,
    ) -> Result<Vec<models::PoolReplicaInfo>, RestError<RestJsonError>> {
        pool_replicas_info(pool_id).await
    }

    async fn put_node_pool(
        Path((node_id, pool_id)): Path<(String, String)>,
        Body(create_pool_body): Body<models::CreatePoolBody>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let create =
            CreatePoolBody::from(create_pool_body).to_request(node_id.into(), pool_id.into());
        let pool = match client().create(&create, None).await {
            Ok(pool) => Ok(pool),
            Err(create_error) => Err(stor_port::types::rest_error_from(
                create_error.error,
                create_error.diag,
            )),
        }?;
        Ok(pool.into())
    }

    async fn put_pool_label(
        Path((pool_id, key, value)): Path<(String, String, String)>,
        Query(overwrite): Query<Option<bool>>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let labels = HashMap::from([(key, value)]);
        let label_pool_request = LabelPool {
            pool_id: pool_id.into(),
            labels,
            overwrite: overwrite.unwrap_or(false),
        };

        let pool = client().label(&label_pool_request, None).await?;
        Ok(pool.into())
    }

    async fn del_pool_label(
        Path((pool_id, label_key)): Path<(String, String)>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let unlabel_pool_request = UnlabelPool {
            pool_id: pool_id.into(),
            label_key,
        };

        let pool = client().unlabel(&unlabel_pool_request, None).await?;
        Ok(pool.into())
    }

    async fn put_pool_cordon(
        Path(pool_id): Path<String>,
        Body(body): Body<models::PoolCordonReq>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let request = PoolCordonRequest {
            node_id: None,
            pool_id: pool_id.into(),
            replicas: body.replicas,
            snapshots: body.snapshots,
            restores: body.restores,
            import: body.import,
            drain: None,
        };
        let pool = client().cordon(request).await?;
        Ok(pool.into())
    }

    async fn del_pool_cordon(
        Path(pool_id): Path<String>,
        Body(body): Body<models::PoolCordonReq>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let request = PoolCordonRequest {
            node_id: None,
            pool_id: pool_id.into(),
            replicas: body.replicas,
            snapshots: body.snapshots,
            restores: body.restores,
            import: body.import,
            drain: body.drain,
        };
        let pool = client().uncordon(request).await?;
        Ok(pool.into())
    }

    async fn put_node_pool_drain(
        Path((node_id, pool_id)): Path<(String, String)>,
        Body(body): Body<models::PoolDrainReq>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let request = PoolDrainRequest {
            node_id: Some(node_id.into()),
            pool_id: pool_id.into(),
            policy: DrainPolicy::try_from(body)?,
        };
        let pool = client().drain(&request).await?;
        Ok(pool.into())
    }

    async fn put_pool_drain(
        Path(pool_id): Path<String>,
        Body(body): Body<models::PoolDrainReq>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let request = PoolDrainRequest {
            node_id: None,
            pool_id: pool_id.into(),
            policy: DrainPolicy::try_from(body)?,
        };
        let pool = client().drain(&request).await?;
        Ok(pool.into())
    }

    async fn get_drain_pools() -> Result<Vec<models::PoolDrainStateExt>, RestError<RestJsonError>> {
        let pools = client().get(Filter::None, None).await?;
        Ok(pools
            .into_inner()
            .into_iter()
            .filter(|p| p.config.as_ref().is_some_and(|c| c.drain_state_exist()))
            .map(models::PoolDrainStateExt::try_from)
            .collect::<Result<_, _>>()?)
    }

    async fn get_drain_pool(
        Path(pool_id): Path<String>,
    ) -> Result<models::PoolDrainStateExt, RestError<RestJsonError>> {
        let pool = pool(
            pool_id.clone(),
            client()
                .get(Filter::Pool(pool_id.into()), None)
                .await?
                .into_inner()
                .first(),
        )?;
        Ok(models::PoolDrainStateExt::try_from(pool)?)
    }

    async fn put_pool_expand(
        Path(pool_id): Path<String>,
    ) -> Result<models::Pool, RestError<models::RestJsonError>> {
        let expand_request = ExpandPool { id: pool_id.into() };
        let pool = client().expand(&expand_request).await?;
        Ok(pool.into())
    }

    async fn del_pool_errors(
        Path(pool_id): Path<String>,
        Body(body): Body<Option<models::PoolClearErrReq>>,
    ) -> Result<models::Pool, RestError<RestJsonError>> {
        let request = if let Some(body) = body {
            let clear = match body.clear {
                PoolClearErr::All => ClearErrors::All,
                PoolClearErr::IoErrors => ClearErrors::IoErrors,
                PoolClearErr::IoStallTransitions => ClearErrors::IoStallTransitions,
            };
            ClearErrorsRequest::new_ext(pool_id.into(), body.disks, clear)
        } else {
            ClearErrorsRequest::new(pool_id.into())
        };
        let pool = client().clear_errors(&request).await?;
        Ok(pool.into())
    }
}

/// Returns the SMART info of the pool or a not found error.
pub fn pool_smart(pool_id: String, pool: Option<&PoolSmart>) -> Result<PoolSmart, ReplyError> {
    match pool {
        Some(pool) => Ok(pool.clone()),
        None => Err(ReplyError {
            kind: ReplyErrorKind::NotFound,
            resource: ResourceKind::Pool,
            source: "Requested pool was not found".to_string(),
            extra: format!("Pool id : {pool_id}"),
        }),
    }
}

pub fn pool(pool_id: String, pool: Option<&Pool>) -> Result<Pool, ReplyError> {
    match pool {
        Some(pool) => Ok(pool.clone()),
        None => Err(ReplyError {
            kind: ReplyErrorKind::NotFound,
            resource: ResourceKind::Pool,
            source: "Requested pool was not found".to_string(),
            extra: format!("Pool id : {pool_id}"),
        }),
    }
}
