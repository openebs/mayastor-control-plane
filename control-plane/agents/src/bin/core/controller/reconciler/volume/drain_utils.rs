use crate::{
    controller::{
        resources::{OperationGuardArc, TraceSpan, TraceStrLog},
        task_poller::{PollContext, PollResult, PollerState},
    },
    volume::volume_replica_remove_candidate,
};
use agents::errors::SvcError;
use stor_port::{
    transport_api::ErrorChain,
    types::v0::{
        store::{
            nexus::NexusSpec,
            pool::{DrainConfig, DrainProgressOp, PoolSpec, UnwindSpare},
            volume::{OverReplicationRequester, VolumeSpec},
        },
        transport::{ReplicaId, ReplicaSpareInfo, VolumeState, VolumeStatus},
    },
};
use tracing::{error, info};

/// If the drain config records a spare replica which is no longer a replica of this volume (its
/// child was removed and the replica destroyed), forget it so that a fresh
/// spare gets placed. If the drain was cancelled, the replica move is ended instead. If moving
/// replica is removed then we end the move itself.
pub(crate) async fn check_move_participants(
    volume: &mut OperationGuardArc<VolumeSpec>,
    context: &PollContext,
) {
    let Some(mut drain_cfg) = volume.as_ref().metadata.drain_config() else {
        return;
    };
    if let Ok(Some(pool)) = context.specs().pool_guard(&drain_cfg.pool).await.as_mut() {
        let moving_replica_in_volume = context
            .specs()
            .replica_rsc(&drain_cfg.moving_replica)
            .is_some_and(|replica| replica.lock().owned_by(volume.uuid()));
        if !moving_replica_in_volume {
            volume.info_span(|| {
                info!(
                    replica.uuid = %drain_cfg.moving_replica,
                    pool.id = %drain_cfg.pool,
                    "Moving replica already removed from the volume"
                )
            });
            remove_replica_move(context, drain_cfg, volume, pool).await;
            return;
        }
        // A spare may have been created without its id making it into the drain spec, eg: the core
        // agent crashed in between. The replica spec carries a marker so we can adopt it here.
        if drain_cfg.spare_not_placed() && !drain_cfg.unsafe_evict() {
            let unrecorded_spare = context
                .specs()
                .volume_replicas_cln(volume.uuid())
                .into_iter()
                .find(|replica| {
                    replica.spare.as_ref().is_some_and(|spare| {
                        spare.pool == drain_cfg.pool
                            && spare.moving_replica == drain_cfg.moving_replica
                    })
                });
            if let Some(replica) = unrecorded_spare {
                volume.info_span(|| {
                    info!(
                        replica.uuid = %replica.uuid,
                        pool.id = %drain_cfg.pool,
                        "Adopting spare replica which was not recorded in the drain config"
                    )
                });
                drain_cfg.update_spare(Some(replica.uuid));
                update_replica_move(context, drain_cfg.clone(), volume, pool).await;
            }
        }
        let pool_cancelled = context
            .specs()
            .pool(&drain_cfg.pool)
            .is_ok_and(|pool| pool.is_drain_cancelled());
        if pool_cancelled || drain_cfg.drain_cancelled() {
            // The replica may have already been removed by the unwind, without the move being
            // cleared, eg: the core agent crashed in between. There's no extra replica left to
            // remove, so only the move itself has to be removed.
            let over_replicated = context.specs().volume_replicas(volume.uuid()).len()
                > volume.as_ref().num_replicas as usize;
            if drain_cfg.spare_not_placed() || !over_replicated {
                volume.info_span(|| {
                    info!(
                        pool.id = %drain_cfg.pool,
                        "Drain cancelled, no extra replica to unwind, removing the replica move"
                    )
                });
                remove_replica_move(context, drain_cfg, volume, pool).await;
                return;
            }
        }
        if pool_cancelled && !drain_cfg.drain_cancelled() {
            volume.info_span(|| {
                info!(
                    pool.id = %drain_cfg.pool,
                    "Drain cancelled, spare placed, unwinding it"
                )
            });
            drain_cfg.unwind_spare = Some(UnwindSpare::Cancelled);
            volume
                .update_over_replication(OverReplicationRequester::PoolDrain(drain_cfg.clone()))
                .await;
        }
        let Some(spare) = drain_cfg.spare().cloned() else {
            return;
        };
        let Some(spare_pool) = context.specs().volume_replica_pool(volume.uuid(), &spare) else {
            if drain_cfg.drain_cancelled() {
                // Drain cancelled and its spare is not part of volume: end the move instead of
                // placing a new spare.
                volume.info_span(|| {
                info!(
                    replica.uuid = %spare,
                    pool.id = %drain_cfg.pool,
                    "Drain cancelled and spare replica no longer exists, ending the replica move"
                )
            });
                remove_replica_move(context, drain_cfg, volume, pool).await;
                return;
            }
            volume.info_span(|| {
            info!(replica.uuid = %spare, "Spare replica no longer exists, removing it from the replica move")
        });
            drain_cfg.remove_spare();
            update_replica_move(context, drain_cfg, volume, pool).await;
            return;
        };
        if drain_cfg.unwind_spare.is_some() {
            return;
        }
        let spare_pool_draining = context
            .specs()
            .pool(&spare_pool)
            .is_ok_and(|pool| pool.drain_state().is_some() && !pool.is_drain_cancelled());
        if spare_pool_draining {
            volume.info_span(|| {
                info!(
                    pool.id = %spare_pool,
                    replica.uuid = %spare,
                    "Pool hosting the spare replica is being drained, unwinding it"
                )
            });
            drain_cfg.unwind_spare = Some(UnwindSpare::Respare);
            volume
                .update_over_replication(OverReplicationRequester::PoolDrain(drain_cfg))
                .await;
        }
    }
}

/// Creates spare replica for the volume. If fails to do so, then check if it needs to be
/// evicted as per unsafe evict policy.
pub(crate) async fn create_spare_replica(
    volume: &mut OperationGuardArc<VolumeSpec>,
    context: &PollContext,
    mut drain_cfg: Option<DrainConfig>,
    nexus: Option<&mut OperationGuardArc<NexusSpec>>,
) -> PollResult {
    let Some(drain_cfg) = drain_cfg.as_mut() else {
        return Ok(PollerState::Idle);
    };
    if let Ok(Some(pool)) = context.specs().pool_guard(&drain_cfg.pool).await.as_mut() {
        if pool.as_ref().is_drain_cancelled() {
            return Ok(PollerState::Idle);
        }
        if drain_cfg.placement_started_at.is_none() {
            drain_cfg.update_placement_started_at();
            update_replica_move(context, drain_cfg.clone(), volume, pool).await;
        }

        let spare_info = ReplicaSpareInfo {
            pool: drain_cfg.pool.clone(),
            moving_replica: drain_cfg.moving_replica.clone(),
        };
        match volume
            .create_volume_replicas(context.registry(), 1, Some(spare_info))
            .await
        {
            Ok(result) => {
                if let Some(replica) = result.first() {
                    volume.info_span(
                        || tracing::info!(replica.uuid = %replica, "Spare replica created"),
                    );
                    drain_cfg.update_spare(Some(replica.clone()));
                    update_replica_move(context, drain_cfg.clone(), volume, pool).await;
                    return Ok(PollerState::Idle);
                } else {
                    return evict_if_applicable(context, drain_cfg.clone(), nexus, volume, pool)
                        .await;
                }
            }
            Err(error) => {
                let reason = error.full_string();
                volume.debug(&format!("Spare replica not placed: {reason}"));
                return evict_if_applicable(context, drain_cfg.clone(), nexus, volume, pool).await;
            }
        }
    }
    Ok(PollerState::Idle)
}

/// Checks if the moving replica has to be evicted based on eviction policy.
async fn evict_if_applicable(
    context: &PollContext,
    drain_cfg: DrainConfig,
    nexus: Option<&mut OperationGuardArc<NexusSpec>>,
    volume: &mut OperationGuardArc<VolumeSpec>,
    pool: &mut OperationGuardArc<PoolSpec>,
) -> PollResult {
    if !pool.as_ref().evict_now(drain_cfg.placement_started_at) {
        return Ok(PollerState::Idle);
    }
    let moving_replica = drain_cfg.moving_replica();
    match context.registry().volume(&volume.as_ref().uuid).await {
        Ok(vol) if vol.state().status == VolumeStatus::Online => {
            let candidate =
                drain_removal_candidate(context, volume.as_ref(), &vol.state(), true).await?;
            if candidate.as_ref() != Some(moving_replica) {
                return Ok(PollerState::Busy);
            }
            info!(
                volume.uuid = %volume.as_ref().uuid,
                replica.uuid = %moving_replica,
                pool.id = %drain_cfg.pool,
                "Destroying moving replica without a spare as duration to schedule spare has elapsed"
            );
            remove_drain_replica(nexus, volume, context, moving_replica, pool).await
        }
        _ => Ok(PollerState::Busy),
    }
}

/// Removes the replica from the volume. If the volume is published, the replica's child is first
/// removed from the nexus, otherwise the unused replica is simply removed from the volume.
async fn remove_replica(
    nexus: Option<&mut OperationGuardArc<NexusSpec>>,
    volume: &mut OperationGuardArc<VolumeSpec>,
    context: &PollContext,
    replica: &ReplicaId,
) -> Result<(), SvcError> {
    match nexus {
        Some(nexus) => {
            let nexus_state = context.registry().nexus(nexus.uuid()).await?;
            volume
                .remove_volume_replica_in_use(context.registry(), nexus, &nexus_state, replica)
                .await
        }
        None => {
            volume
                .remove_unused_volume_replica(context.registry(), replica)
                .await
        }
    }
}

/// Removes a replica chosen by the drain removal scheduler from the volume, then updates the
/// replica move accordingly:
/// - the spare of a `Respare` move: the spare is forgotten so that a fresh one gets placed.
/// - any other (moving replica, spare of a cancelled drain or an unhealthy replica of a cancelled
///   drain): the replica move ends.
async fn remove_drain_replica(
    nexus: Option<&mut OperationGuardArc<NexusSpec>>,
    volume: &mut OperationGuardArc<VolumeSpec>,
    context: &PollContext,
    replica: &ReplicaId,
    pool: &mut OperationGuardArc<PoolSpec>,
) -> PollResult {
    let Some(mut drain_cfg) = volume.as_ref().metadata.drain_config() else {
        return Ok(PollerState::Idle);
    };
    if let Err(error) = remove_replica(nexus, volume, context, replica).await {
        volume.warn_span(|| {
            tracing::warn!(
                replica.uuid = %replica,
                error = %error.full_string(),
                "Failed to remove replica of the replica move"
            )
        });
        return Ok(PollerState::Busy);
    }
    if drain_cfg.is_spare(replica.clone()) && drain_cfg.unwind_spare == Some(UnwindSpare::Respare) {
        drain_cfg.remove_spare();
        update_replica_move(context, drain_cfg, volume, pool).await;
    } else {
        remove_replica_move(context, drain_cfg, volume, pool).await;
    }
    Ok(PollerState::Idle)
}

/// Updates drain config in the existing replica move.
async fn update_replica_move(
    context: &PollContext,
    drain_cfg: DrainConfig,
    volume: &mut OperationGuardArc<VolumeSpec>,
    pool: &mut OperationGuardArc<PoolSpec>,
) {
    let request = DrainProgressOp::UpdateReplicaMove(drain_cfg.clone());
    if let Err(error) = pool.update_drain_state(context.registry(), request).await {
        error!(
            pool.id = %pool.id(),
            %error,
            "Failed to update drain config"
        );
    } else {
        info!(pool.id = %pool.id(), "Drain config updated successfully");
        let requester = OverReplicationRequester::PoolDrain(drain_cfg.clone());
        volume.update_over_replication(requester).await;
    }
}

/// Clears the spare marker from every replica of the volume which was created as a spare for
/// this drain.
async fn clear_spare_markers(
    context: &PollContext,
    drain_cfg: &DrainConfig,
    volume: &OperationGuardArc<VolumeSpec>,
) -> Result<(), SvcError> {
    let spares = context
        .specs()
        .volume_replicas_cln(volume.uuid())
        .into_iter()
        .filter(|replica| {
            replica.spare.as_ref().is_some_and(|spare| {
                spare.pool == drain_cfg.pool && spare.moving_replica == drain_cfg.moving_replica
            })
        });
    for replica in spares {
        let mut guard = context.specs().replica(&replica.uuid).await?;
        guard.clear_spare(context.registry()).await?;
    }
    Ok(())
}

/// Removes the move config from Persisted pool metadata and then volume metadata.
async fn remove_replica_move(
    context: &PollContext,
    drain_cfg: DrainConfig,
    volume: &mut OperationGuardArc<VolumeSpec>,
    pool: &mut OperationGuardArc<PoolSpec>,
) {
    // The spare marker on the replica spec must go first. If we fail (or crash) after this the
    // drain config is still around and the next poll retries.
    if let Err(error) = clear_spare_markers(context, &drain_cfg, volume).await {
        volume.warn_span(|| {
            tracing::warn!(
                pool.id = %drain_cfg.pool,
                error = %error.full_string(),
                "Failed to clear the spare marker from the replica spec, will retry"
            )
        });
        return;
    }
    let request = DrainProgressOp::RemoveReplicaMove(drain_cfg.clone());
    if let Err(err) = pool.update_drain_state(context.registry(), request).await {
        error!(
            pool.id = %pool.id(),
            error = %err,
            "Failed to remove move config"
        );
    } else {
        info!(pool.id = %pool.id(), "Move config removed successfully");
        volume.remove_over_replication().await;
    }
}

/// Handles the drain related operations for a volume which already has its effective number of
/// replicas: evicting the moving replica, destroying it once the spare is online, or unwinding
/// the spare of a cancelled drain or of a spare whose pool is being drained.
/// The replica to remove is chosen by the replica removal scheduler.
pub(crate) async fn handle_drain_replica_move(
    volume: &mut OperationGuardArc<VolumeSpec>,
    nexus: Option<&mut OperationGuardArc<NexusSpec>>,
    context: &PollContext,
    config: DrainConfig,
) -> PollResult {
    let vol = context.registry().volume(&volume.as_ref().uuid).await?;
    let moving_replica = config.moving_replica();
    let evict = config.unsafe_evict();

    // Cheap check first, no point asking the scheduler while the spare is still rebuilding,
    // unless the spare is being unwound.
    if config.unwind_spare.is_none() && !evict && !vol.spare_online() {
        return Ok(PollerState::Idle);
    }
    let Some(candidate) =
        drain_removal_candidate(context, volume.as_ref(), &vol.state(), evict).await?
    else {
        return Ok(PollerState::Idle);
    };
    if let Some(unwind) = &config.unwind_spare {
        info!(
            volume.uuid = %volume.as_ref().uuid,
            replica.uuid = %candidate,
            moving.uuid = %moving_replica,
            spare.uuid = ?config.spare(),
            ?unwind,
            "Removing replica to unwind the spare replica of the move"
        );
    } else if evict {
        info!(
            volume.uuid = %volume.as_ref().uuid,
            replica.uuid = %moving_replica,
            pool.id = %config.pool,
            evict,
            "Destroying moving replica with spare as drain was requested without spare"
        );
    } else {
        info!(
            volume.uuid = %volume.as_ref().uuid,
            replica.uuid = %moving_replica,
            spare.uuid = ?config.spare(),
            "Removing the moving replica: its spare replica is healthy, so the move has completed"
        );
    }
    if let Ok(Some(pool)) = context.specs().pool_guard(&config.pool).await.as_mut() {
        return remove_drain_replica(nexus, volume, context, &candidate, pool).await;
    }
    Ok(PollerState::Idle)
}

/// Asks the replica removal scheduler which replica of the drain's volume it would remove from
/// the volume right now, if any.
async fn drain_removal_candidate(
    context: &PollContext,
    volume: &VolumeSpec,
    state: &VolumeState,
    evict: bool,
) -> Result<Option<ReplicaId>, SvcError> {
    match volume_replica_remove_candidate(volume, state, context.registry(), evict).await {
        Ok(candidate) => Ok(Some(candidate.spec().uuid.clone())),
        Err(SvcError::ReplicaRemovalNoCandidates { .. } | SvcError::RestrictedReplicaCount {}) => {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
