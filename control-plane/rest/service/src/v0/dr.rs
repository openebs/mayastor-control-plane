use super::*;
use grpc::operations::dr::traits::DrOperations;
use std::time::Duration;
use stor_port::types::v0::{
    openapi::apis::Uuid,
    transport::{
        CreateDrClusterPair, DemoteDrVolume, DestroyDrClusterPair, DisableDrVolume, DrClusterPair,
        DrPitMark, DrPolicy, DrReport, DrRole, DrS3Credentials, DrS3Keys, DrS3Transport, DrState,
        DrTransport, DrVolume, DrVolumeObserved, EnableDrVolume, GetDrClusterPair, GetDrPoint,
        GetDrVolume, ListDrPoints, PromoteDrVolume, ResyncDrVolume,
    },
};

fn client() -> Result<impl DrOperations + 'static, ReplyError> {
    // Cloned rather than borrowed: the trait is implemented for the client, not a
    // reference to it.
    // The dr agent serves the pair, not core: the pair is its resource and it reads one
    // on every cycle, so an api in front of another agent's store would only add a hop.
    dr_pair_grpc().cloned()
}

/// The transport a put states, as the control plane holds it.
///
/// The schema makes "exactly one transport" a `oneOf`, so a body naming two is rejected
/// before it reaches here. It cannot also make the field required - the generator derives
/// `Default` on every model and a generated enum has none - so the absent case is refused
/// here instead: a relationship with no transport has nowhere to live.
fn transport(src: Option<models::DrTransport>) -> Result<DrTransport, ReplyError> {
    match src {
        Some(models::DrTransport::s3(s3)) => Ok(DrTransport::S3(DrS3Transport {
            endpoint: s3.endpoint,
            bucket: s3.bucket,
            prefix: s3.prefix,
            region: s3.region,
            credentials: s3.credentials.map(credentials).transpose()?,
        })),
        None => Err(ReplyError::missing_argument(
            ResourceKind::DrClusterPair,
            "transport",
        )),
    }
}

/// The pair as the api reports it.
///
/// The secret is withheld unless the caller asked for it, so it is not handed to every
/// reader of a list by accident. Withheld rather than masked: a placeholder would be
/// indistinguishable from a real key to anything reading the response, and `PUT` replaces
/// rather than merges, so a round trip would store the placeholder.
/// The credentials a put states.
///
/// An empty secret is what a get answers with when it was not asked to reveal one, so a
/// put carrying it is a pair read back and sent on unchanged. Storing it would replace a
/// working credential with nothing, which is worth refusing rather than doing quietly.
fn credentials(src: models::DrS3Credentials) -> Result<DrS3Credentials, ReplyError> {
    Ok(match src {
        models::DrS3Credentials::keys(keys) if keys.secret_key.is_empty() => {
            return Err(ReplyError::invalid_argument(
                ResourceKind::DrClusterPair,
                "transport.s3.credentials.keys.secretKey",
                "an empty secret key is what a get answers with when it was not asked to \
                 reveal one; state the real key, or name credentials instead"
                    .to_string(),
            ))
        }
        models::DrS3Credentials::keys(keys) => DrS3Credentials::Keys(DrS3Keys {
            access_key: keys.access_key,
            secret_key: keys.secret_key,
        }),
        models::DrS3Credentials::named(name) => DrS3Credentials::Named(name),
    })
}

fn to_models(pair: DrClusterPair, show_secrets: bool) -> models::DrClusterPair {
    let DrTransport::S3(s3) = pair.transport;
    models::DrClusterPair::new_all(
        pair.id.to_string(),
        pair.cluster.to_string(),
        pair.cluster_uid.to_string(),
        pair.peer.to_string(),
        Some(models::DrTransport::s3(models::DrS3Transport::new_all(
            s3.endpoint,
            s3.bucket,
            s3.prefix,
            s3.region,
            s3.credentials.map(|credentials| match credentials {
                // Empty, not absent: the field is required so that a put has to state
                // one, and a put carrying this back is refused.
                DrS3Credentials::Keys(keys) => {
                    models::DrS3Credentials::keys(models::DrS3Keys::new(
                        keys.access_key,
                        if show_secrets {
                            keys.secret_key
                        } else {
                            String::new()
                        },
                    ))
                }
                DrS3Credentials::Named(name) => models::DrS3Credentials::named(name),
            }),
        ))),
    )
}

/// An interval the api states as humantime.
fn duration(field: &str, src: &str) -> Result<Duration, ReplyError> {
    humantime::parse_duration(src).map_err(|error| {
        ReplyError::invalid_argument(ResourceKind::DrVolume, field, error.to_string())
    })
}

/// A policy as the control plane holds it.
fn policy(src: models::DrPolicy) -> Result<DrPolicy, ReplyError> {
    Ok(DrPolicy {
        auto_resync: src.auto_resync.unwrap_or_default(),
        schedule: duration("policy.schedule", &src.schedule)?,
        ttl: duration("policy.ttl", &src.ttl)?,
        max_lag: src
            .max_lag
            .map(|lag| duration("policy.maxLag", &lag))
            .transpose()?,
    })
}

fn role(src: models::DrRole) -> DrRole {
    match src {
        models::DrRole::Source => DrRole::Source,
        models::DrRole::Destination => DrRole::Destination,
    }
}

fn state_to_models(src: DrState) -> models::DrState {
    match src {
        DrState::Enabling => models::DrState::Enabling,
        DrState::InSync => models::DrState::InSync,
        DrState::Degraded => models::DrState::Degraded,
        DrState::Resyncing => models::DrState::Resyncing,
        DrState::Unknown => models::DrState::Unknown,
        DrState::Disabled => models::DrState::Disabled,
    }
}

fn humantime(interval: Duration) -> String {
    humantime::format_duration(interval).to_string()
}

fn pit_mark_to_models(src: DrPitMark) -> models::DrPitMark {
    models::DrPitMark::new_all(src.seq, src.at.to_rfc3339())
}

fn report_to_models(src: DrReport) -> models::DrReport {
    models::DrReport::new_all(
        src.last_uploaded.map(pit_mark_to_models),
        src.last_applied.map(pit_mark_to_models),
        src.peer_uid.map(|uid| uid.to_string()),
        src.reported_at.map(|at| at.to_rfc3339()),
        src.lag.map(humantime),
        src.interval.map(humantime),
        src.reason,
    )
}

fn observed_to_models(src: DrVolumeObserved) -> models::DrVolumeObserved {
    models::DrVolumeObserved::new_all(
        state_to_models(src.state),
        src.side.to_string(),
        report_to_models(src.report),
    )
}

fn volume_to_models(src: DrVolume) -> models::DrVolume {
    models::DrVolume::new_all(
        src.volume,
        src.dr,
        src.pair.to_string(),
        src.source_volume,
        src.target_volume.map(Into::into),
        match src.role {
            DrRole::Source => models::DrRole::Source,
            DrRole::Destination => models::DrRole::Destination,
        },
        models::DrPolicy::new_all(
            Some(src.policy.auto_resync),
            humantime(src.policy.schedule),
            humantime(src.policy.ttl),
            src.policy.max_lag.map(humantime),
        ),
        models::SpecStatus::from(src.status),
        observed_to_models(src.observed),
    )
}

#[async_trait::async_trait]
impl apis::actix_server::DisasterRecovery for RestApi {
    async fn del_dr_pair(Path(pair_id): Path<String>) -> Result<(), RestError<RestJsonError>> {
        client()?
            .destroy_pair(&DestroyDrClusterPair { id: pair_id.into() }, None)
            .await?;
        Ok(())
    }

    async fn get_dr_pair(
        Path(pair_id): Path<String>,
        Query(show_secrets): Query<Option<bool>>,
    ) -> Result<models::DrClusterPair, RestError<RestJsonError>> {
        let pair = client()?
            .get_pair(&GetDrClusterPair { id: pair_id.into() }, None)
            .await?;
        Ok(to_models(pair, show_secrets.unwrap_or_default()))
    }

    async fn get_dr_pairs(
        Query(show_secrets): Query<Option<bool>>,
    ) -> Result<Vec<models::DrClusterPair>, RestError<RestJsonError>> {
        let show_secrets = show_secrets.unwrap_or_default();
        let pairs = client()?.list_pairs(None).await?;
        Ok(pairs
            .entries
            .into_iter()
            .map(|pair| to_models(pair, show_secrets))
            .collect())
    }

    async fn put_dr_pair(
        Path(pair_id): Path<String>,
        Body(body): Body<models::CreateDrClusterPairBody>,
    ) -> Result<models::DrClusterPair, RestError<RestJsonError>> {
        let pair = client()?
            .create_pair(
                &CreateDrClusterPair {
                    id: pair_id.into(),
                    cluster: body.cluster.into(),
                    peer: body.peer.into(),
                    transport: transport(body.transport)?,
                },
                None,
            )
            .await?;
        Ok(to_models(pair, false))
    }

    async fn del_dr_volume(Path(volume_id): Path<Uuid>) -> Result<(), RestError<RestJsonError>> {
        client()?
            .disable_volume(
                &DisableDrVolume {
                    volume: volume_id.into(),
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn get_dr_volume(
        Path(volume_id): Path<Uuid>,
    ) -> Result<models::DrVolume, RestError<RestJsonError>> {
        let volume = client()?
            .get_volume(
                &GetDrVolume {
                    volume: volume_id.into(),
                },
                None,
            )
            .await?;
        Ok(volume_to_models(volume))
    }

    async fn get_dr_volumes() -> Result<Vec<models::DrVolume>, RestError<RestJsonError>> {
        let volumes = client()?.list_volumes(None).await?;
        Ok(volumes.entries.into_iter().map(volume_to_models).collect())
    }

    async fn put_dr_volume(
        Path(volume_id): Path<Uuid>,
        Body(body): Body<models::EnableDrVolumeBody>,
    ) -> Result<models::DrVolume, RestError<RestJsonError>> {
        let volume = client()?
            .enable_volume(
                &EnableDrVolume {
                    volume: volume_id.into(),
                    pair: body.pair.into(),
                    role: role(body.role),
                    policy: policy(body.policy)?,
                },
                None,
            )
            .await?;
        Ok(volume_to_models(volume))
    }

    async fn get_dr_points(
        Path(volume_id): Path<Uuid>,
    ) -> Result<Vec<models::DrPitId>, RestError<RestJsonError>> {
        let points = client()?
            .points(
                &ListDrPoints {
                    volume: volume_id.into(),
                },
                None,
            )
            .await?;
        Ok(points
            .entries
            .into_iter()
            .map(|id| models::DrPitId::new_all(id.writer.to_string(), id.seq))
            .collect())
    }

    async fn get_dr_point(
        Path((volume_id, seq)): Path<(Uuid, u64)>,
    ) -> Result<models::DrPoint, RestError<RestJsonError>> {
        let point = client()?
            .point(
                &GetDrPoint {
                    volume: volume_id.into(),
                    seq,
                },
                None,
            )
            .await?;
        Ok(models::DrPoint::new_all(
            models::DrPitId::new_all(point.id.writer.to_string(), point.id.seq),
            point.epoch,
            point.volume_size,
            point.chunk_size,
            point.allocated,
            point.changed,
            point.carried,
            point.snapshot,
            point.replica_snapshot,
        ))
    }

    async fn put_dr_volume_promote(
        Path(volume_id): Path<Uuid>,
        Query(force): Query<Option<bool>>,
    ) -> Result<models::DrVolume, RestError<RestJsonError>> {
        let volume = client()?
            .promote_volume(
                &PromoteDrVolume {
                    volume: volume_id.into(),
                    force: force.unwrap_or_default(),
                },
                None,
            )
            .await?;
        Ok(volume_to_models(volume))
    }

    async fn put_dr_volume_demote(
        Path(volume_id): Path<Uuid>,
        Query(force): Query<Option<bool>>,
    ) -> Result<models::DrVolume, RestError<RestJsonError>> {
        let volume = client()?
            .demote_volume(
                &DemoteDrVolume {
                    volume: volume_id.into(),
                    force: force.unwrap_or_default(),
                },
                None,
            )
            .await?;
        Ok(volume_to_models(volume))
    }

    async fn put_dr_volume_resync(
        Path(volume_id): Path<Uuid>,
        Query(force): Query<Option<bool>>,
    ) -> Result<models::DrResyncStatus, RestError<RestJsonError>> {
        let resync = client()?
            .resync_volume(
                &ResyncDrVolume {
                    volume: volume_id.into(),
                    force: force.unwrap_or_default(),
                },
                None,
            )
            .await?;
        Ok(models::DrResyncStatus::new_all(resync.ready))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pair_never_prints_its_secret() {
        let credentials = models::DrS3Credentials::keys(models::DrS3Keys::new("AKID", "hunter2"));
        let printed = format!("{credentials:?}");
        assert!(printed.contains("AKID"), "{}", printed);
        assert!(!printed.contains("hunter2"), "{}", printed);
    }
}
