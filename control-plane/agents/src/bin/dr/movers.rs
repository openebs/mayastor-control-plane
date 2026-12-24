//! The movers, one beside every io-engine, as they register with this agent.

use agents::errors::SvcError;
use grpc::{
    client::CoreClient,
    context::Context,
    operations::{
        dr_mover::{
            client::MoverClient,
            traits::{MoverEndpoint, MoverRegistryOperations},
        },
        pool::traits::PoolOperations,
    },
    tls::TlsConfig,
};
use http::Uri;
use std::{
    collections::HashMap,
    net::SocketAddr,
    time::{Duration, Instant},
};
use stor_port::{
    transport_api::ReplyError,
    types::v0::transport::{Filter, NodeId, PoolId},
};
use tokio::sync::Mutex;

/// How many renewals a mover may miss before it is forgotten.
const MISSED_RENEWALS: u32 = 3;

/// How this agent finds the mover for a job.
///
/// A job runs on the node holding the data it moves: an upload where the replica snapshot
/// is, a download where the replica is. Both live on a pool, and core answers which node a
/// pool is on. Each mover registers with this agent, saying which node it is on and where it
/// serves, renews that before it lapses, and deregisters when it stops.
///
/// Registrations live only here, in memory: a restarted agent relearns every mover within
/// one renewal, and a mover that stopped renewing - gone with its node, or crashed - is
/// forgotten after a few, so its jobs fail at once rather than on a connection timeout.
///
/// A job carries the store's keys, so it only goes to a mover this agent authenticated: one
/// whose certificate is signed by the CA this agent's gRPC TLS is given. The same CA has the
/// agent require a client certificate of every caller, so only a mover holding one can
/// register in the first place. Over auto-TLS or plaintext neither holds, and jobs are
/// refused unless the movers are trusted unauthenticated, as a development cluster may.
pub(crate) struct Movers {
    tls: Option<TlsConfig>,
    auto_tls: bool,
    /// Whether a job may go to the movers: they are authenticated, or trusted without.
    trusted: bool,
    renew: Duration,
    movers: Mutex<HashMap<NodeId, Registration>>,
}

/// A mover as it last registered.
struct Registration {
    endpoint: SocketAddr,
    client: MoverClient,
    renewed: Instant,
}

impl Movers {
    /// Movers that renew every `renew`, reached over `tls` when given, else over auto-TLS
    /// when `auto_tls`, and handed jobs unauthenticated only when `insecure`.
    pub(crate) fn new(
        tls: Option<TlsConfig>,
        auto_tls: bool,
        insecure: bool,
        renew: Duration,
    ) -> Self {
        Self {
            trusted: insecure || Self::authenticated(tls.as_ref()),
            tls,
            auto_tls,
            renew,
            movers: Mutex::new(HashMap::new()),
        }
    }

    /// Whether `tls` authenticates the movers: it has the CA their certificates are signed by.
    /// Without one, a client trusts the system's roots, which vouch for no mover.
    pub(crate) fn authenticated(tls: Option<&TlsConfig>) -> bool {
        tls.is_some_and(|tls| tls.ca_certificate().is_some())
    }

    /// How long a mover stays registered without renewing.
    fn expiry(&self) -> Duration {
        self.renew * MISSED_RENEWALS
    }

    /// The mover beside the pool `pool`, which `core` says the node of.
    #[expect(
        dead_code,
        reason = "the cycle that hands movers their jobs is not here yet"
    )]
    pub(crate) async fn on_pool(
        &self,
        core: &CoreClient,
        pool: &PoolId,
    ) -> Result<MoverClient, ReplyError> {
        let pools = core.pool().get(Filter::Pool(pool.clone()), None).await?;
        let Some(pool) = pools.into_inner().into_iter().next() else {
            return Err(SvcError::PoolNotFound {
                pool_id: pool.clone(),
            }
            .into());
        };
        Ok(self.on_node(&pool.node()).await?)
    }

    /// The mover registered on `node`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the cycle that hands movers their jobs is not here yet"
        )
    )]
    pub(crate) async fn on_node(&self, node: &NodeId) -> Result<MoverClient, SvcError> {
        if !self.trusted {
            return Err(SvcError::DrMoverUnauthenticated { node: node.clone() });
        }
        let movers = self.movers.lock().await;
        match movers.get(node) {
            Some(mover) if mover.renewed.elapsed() < self.expiry() => Ok(mover.client.clone()),
            _ => Err(SvcError::DrMoverNotRegistered { node: node.clone() }),
        }
    }
}

#[tonic::async_trait]
impl MoverRegistryOperations for Movers {
    async fn register(
        &self,
        mover: &MoverEndpoint,
        _ctx: Option<Context>,
    ) -> Result<Duration, ReplyError> {
        let MoverEndpoint { node, endpoint } = mover;
        let mut movers = self.movers.lock().await;
        let renewed = Instant::now();
        match movers.get_mut(node) {
            // The client is kept for as long as the mover's address holds.
            Some(mover) if mover.endpoint == *endpoint => mover.renewed = renewed,
            _ => {
                let secure = self.tls.is_some() || self.auto_tls;
                let client = MoverClient::new(uri(*endpoint, secure), self.tls.clone()).map_err(
                    |error| SvcError::Internal {
                        details: format!("a client for the mover at {endpoint}: {error}"),
                    },
                )?;
                tracing::info!(%node, %endpoint, "Registered a dr mover");
                let mover = Registration {
                    endpoint: *endpoint,
                    client,
                    renewed,
                };
                movers.insert(node.clone(), mover);
            }
        }
        Ok(self.renew)
    }

    async fn deregister(&self, node: &NodeId, _ctx: Option<Context>) -> Result<(), ReplyError> {
        if self.movers.lock().await.remove(node).is_some() {
            tracing::info!(%node, "Deregistered a dr mover");
        }
        Ok(())
    }

    async fn get(&self, node: &NodeId, _ctx: Option<Context>) -> Result<MoverEndpoint, ReplyError> {
        let movers = self.movers.lock().await;
        match movers.get(node) {
            Some(mover) if mover.renewed.elapsed() < self.expiry() => Ok(MoverEndpoint {
                node: node.clone(),
                endpoint: mover.endpoint,
            }),
            _ => Err(SvcError::DrMoverNotRegistered { node: node.clone() }.into()),
        }
    }
}

/// Where the mover at `endpoint` is served, over TLS when `secure`.
fn uri(endpoint: SocketAddr, secure: bool) -> Uri {
    let scheme = match secure {
        true => "https",
        false => "http",
    };
    // A socket address displays an IPv6 host in the brackets a uri wants it in.
    format!("{scheme}://{endpoint}")
        .parse()
        .expect("a socket address is a valid uri authority")
}

#[cfg(test)]
mod tests {
    use super::*;
    use stor_port::transport_api::ReplyErrorKind;

    fn mover(node: &str, endpoint: &str) -> MoverEndpoint {
        MoverEndpoint {
            node: node.into(),
            endpoint: endpoint.parse().unwrap(),
        }
    }

    #[test]
    fn a_mover_is_served_at_its_endpoint() {
        let v4: SocketAddr = "10.1.2.3:11701".parse().unwrap();
        let v6: SocketAddr = "[fd00::3]:11701".parse().unwrap();
        assert_eq!(uri(v4, false), "http://10.1.2.3:11701");
        assert_eq!(uri(v4, true), "https://10.1.2.3:11701");
        assert_eq!(uri(v6, false), "http://[fd00::3]:11701");
    }

    #[tokio::test]
    async fn a_mover_is_found_while_it_renews() {
        let renew = Duration::from_millis(20);
        let movers = Movers::new(None, false, true, renew);
        let one = mover("node-1", "10.1.2.3:11701");

        assert!(
            movers.on_node(&one.node).await.is_err(),
            "none registered yet"
        );
        assert_eq!(movers.register(&one, None).await.unwrap(), renew);
        assert!(movers.on_node(&one.node).await.is_ok());
        assert_eq!(movers.get(&one.node, None).await.unwrap(), one);
        assert!(movers.on_node(&"node-2".into()).await.is_err());

        // Renewed in time, it stays.
        for _ in 0..MISSED_RENEWALS {
            tokio::time::sleep(renew).await;
            movers.register(&one, None).await.unwrap();
        }
        assert!(movers.on_node(&one.node).await.is_ok());

        // Silent for longer than its renewals allow, it is forgotten.
        tokio::time::sleep(renew * MISSED_RENEWALS).await;
        let Err(error) = movers.on_node(&one.node).await else {
            panic!("a mover that stopped renewing is forgotten");
        };
        assert_eq!(ReplyError::from(error).kind, ReplyErrorKind::Unavailable);
        let error = movers.get(&one.node, None).await.unwrap_err();
        assert_eq!(error.kind, ReplyErrorKind::Unavailable);
    }

    #[tokio::test]
    async fn a_mover_that_moves_is_found_where_it_moved_to() {
        let movers = Movers::new(None, false, true, Duration::from_secs(10));
        movers
            .register(&mover("node-1", "10.1.2.3:11701"), None)
            .await
            .unwrap();
        let moved = mover("node-1", "10.1.2.4:11701");
        movers.register(&moved, None).await.unwrap();
        assert_eq!(movers.get(&moved.node, None).await.unwrap(), moved);
    }

    #[tokio::test]
    async fn a_job_goes_only_to_a_mover_this_agent_authenticates() {
        let renew = Duration::from_secs(10);
        let one = mover("node-1", "10.1.2.3:11701");
        let file = |name: &str| Some(std::path::PathBuf::from(name));
        let identity = || TlsConfig::new(None, file("tls.crt"), file("tls.key")).unwrap();
        let with_ca = || TlsConfig::new(file("ca.crt"), file("tls.crt"), file("tls.key")).unwrap();

        // Refused before the mover is looked for: auto-TLS, plaintext, or a certificate with
        // no CA to check the movers' against.
        for (tls, auto_tls) in [(None, true), (None, false), (Some(identity()), false)] {
            let movers = Movers::new(tls, auto_tls, false, renew);
            let Err(error) = movers.on_node(&one.node).await else {
                panic!("a mover this agent cannot authenticate gets no job");
            };
            assert_eq!(
                ReplyError::from(error).kind,
                ReplyErrorKind::Unauthenticated
            );
        }

        // Trusted unauthenticated, as a development cluster may.
        let movers = Movers::new(None, true, true, renew);
        movers.register(&one, None).await.unwrap();
        assert!(movers.on_node(&one.node).await.is_ok());

        // Authenticated through the CA: past the check, to whether the mover registered.
        let movers = Movers::new(Some(with_ca()), false, false, renew);
        let Err(error) = movers.on_node(&one.node).await else {
            panic!("no mover registered");
        };
        assert!(
            matches!(error, SvcError::DrMoverNotRegistered { .. }),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_mover_that_deregisters_is_forgotten() {
        let movers = Movers::new(None, false, true, Duration::from_secs(10));
        let one = mover("node-1", "10.1.2.3:11701");
        movers.register(&one, None).await.unwrap();
        movers.deregister(&one.node, None).await.unwrap();
        assert!(movers.on_node(&one.node).await.is_err());
        // Forgetting a mover that is not there is not an error: it is already forgotten.
        movers.deregister(&one.node, None).await.unwrap();
    }
}
