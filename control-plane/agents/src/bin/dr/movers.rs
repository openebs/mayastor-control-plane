//! The movers, one beside every io-engine, as this agent reaches them.

use agents::errors::SvcError;
use grpc::{
    client::CoreClient,
    operations::{
        dr_mover::client::MoverClient, node::traits::NodeOperations, pool::traits::PoolOperations,
    },
    tls::TlsConfig,
};
use http::Uri;
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
};
use stor_port::{
    transport_api::ReplyError,
    types::v0::transport::{Filter, Node, NodeId, PoolId},
};
use tokio::sync::Mutex;

/// How this agent finds the mover for a job.
///
/// A job runs on the node holding the data it moves: an upload where the replica snapshot
/// is, a download where the replica is. Both live on a pool, and core answers which node a
/// pool is on and where that node's io-engine is. The mover runs in the io-engine pod, so it
/// is at that address too, on the port every mover serves on.
///
/// The node is asked about on every job, since an io-engine that restarts may come back at
/// another address, and a client is kept per node for as long as its address holds. Nothing
/// is checked about the node first: a mover that cannot be reached fails the job as
/// unavailable, which is what a node not online would have been reported as anyway.
pub(crate) struct Movers {
    port: u16,
    tls: Option<TlsConfig>,
    auto_tls: bool,
    clients: Mutex<HashMap<NodeId, (SocketAddr, MoverClient)>>,
}

#[expect(
    dead_code,
    reason = "the cycle that hands movers their jobs is not here yet"
)]
impl Movers {
    /// Movers served on `port`, over `tls` when given, else over auto-TLS when `auto_tls`.
    pub(crate) fn new(port: u16, tls: Option<TlsConfig>, auto_tls: bool) -> Self {
        Self {
            port,
            tls,
            auto_tls,
            clients: Mutex::new(HashMap::new()),
        }
    }

    /// The mover beside the pool `pool`, which `core` says the node of.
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
        self.on_node(core, &pool.node()).await
    }

    /// The mover beside the io-engine on `node`, which `core` says the address of.
    pub(crate) async fn on_node(
        &self,
        core: &CoreClient,
        node: &NodeId,
    ) -> Result<MoverClient, ReplyError> {
        let nodes = core
            .node()
            .get(Filter::Node(node.clone()), false, None)
            .await?;
        let Some(engine) = nodes.into_inner().iter().find_map(engine) else {
            return Err(SvcError::NodeNotFound {
                node_id: node.clone(),
            }
            .into());
        };
        let addr = SocketAddr::new(engine, self.port);

        let mut clients = self.clients.lock().await;
        if let Some((at, client)) = clients.get(node) {
            if *at == addr {
                return Ok(client.clone());
            }
        }
        let secure = self.tls.is_some() || self.auto_tls;
        let client = MoverClient::new(uri(addr, secure), self.tls.clone()).map_err(|error| {
            SvcError::Internal {
                details: format!("a client for the mover at {addr}: {error}"),
            }
        })?;
        clients.insert(node.clone(), (addr, client.clone()));
        Ok(client)
    }
}

/// Where the mover at `addr` is served, over TLS when `secure`.
fn uri(addr: SocketAddr, secure: bool) -> Uri {
    let scheme = match secure {
        true => "https",
        false => "http",
    };
    // A socket address displays an IPv6 host in the brackets a uri wants it in.
    format!("{scheme}://{addr}")
        .parse()
        .expect("a socket address is a valid uri authority")
}

/// The address of a node's io-engine: where it is now, else where it registered.
fn engine(node: &Node) -> Option<IpAddr> {
    let state = node.state().map(|state| state.grpc_endpoint);
    let spec = || node.spec().map(|spec| spec.endpoint());
    state.or_else(spec).map(|endpoint| endpoint.ip())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mover_is_at_its_engine_address() {
        let v4: SocketAddr = "10.1.2.3:11701".parse().unwrap();
        let v6: SocketAddr = "[fd00::3]:11701".parse().unwrap();
        assert_eq!(uri(v4, false), "http://10.1.2.3:11701");
        assert_eq!(uri(v4, true), "https://10.1.2.3:11701");
        assert_eq!(uri(v6, false), "http://[fd00::3]:11701");
    }
}
