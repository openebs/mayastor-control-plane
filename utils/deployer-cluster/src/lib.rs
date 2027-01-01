pub mod lvm;
pub mod rest_client;
mod slot;

use composer::{Builder, ComposeTest};
use deployer_lib::{
    default_agents,
    infra::{Components, Error, IoEngine},
    ComposeTestNt, StartOptions,
};
use opentelemetry::{global, KeyValue};
use opentelemetry_sdk::{propagation::TraceContextPropagator, trace::SdkTracerProvider};

use stor_port::{transport_api::TimeoutOptions, types::v0::transport};

pub use composer::ImagePullPolicy;
pub use csi_driver::node::internal::*;
use deployer_lib::infra::{grpc_mtls::GrpcMtls, CsiController, CsiNode};
pub use etcd_client;
use etcd_client::DeleteOptions;
use grpc::{
    client::CoreClient,
    context::Context,
    operations::{
        node::traits::NodeOperations, pool::traits::PoolOperations,
        replica::traits::ReplicaOperations, volume::traits::VolumeOperations,
    },
};
use openapi::{apis::Url, models::Volume};
use opentelemetry::trace::TracerProvider;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use rpc::{
    csi::{CreateSnapshotResponse, NodeStageVolumeResponse, NodeUnstageVolumeResponse},
    io_engine::RpcHandle,
};
use slot::ClusterSlot;
use std::{
    collections::{BTreeSet, HashMap},
    convert::{TryFrom, TryInto},
    net::SocketAddr,
    ops::Deref,
    str::FromStr,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use stor_port::{
    transport_api::ReplyError,
    types::v0::{
        store::{
            definitions::ObjectKey,
            registry::{ControlPlaneService, StoreLeaseLockKey},
        },
        transport::{CreatePool, Filter, NodeId, NodeStatus, PoolId, PoolStatus},
    },
};
use tokio::{net::UnixStream, time::sleep};
use tonic::transport::Uri;
use tower::service_fn;
use tracing::dispatcher::DefaultGuard;
use tracing_subscriber::{filter::Directive, layer::SubscriberExt, EnvFilter, Registry};
use utils::tracing_telemetry::default_tracing_tags;

const RUST_LOG_SILENCE_DEFAULTS: &str =
    "h2=info,hyper=info,tower_buffer=info,tower=info,rustls=info,reqwest=info,tokio_util=info,async_io=info,polling=info,tonic=info,want=info,mio=info,bollard=info,composer=info";

/// Tests which start containers, so test.sh runs them one at a time.
#[cfg(test)]
mod deployer {
    use super::ClusterBuilder;

    #[tokio::test]
    async fn smoke_test() {
        // make sure the cluster can bootstrap properly
        let _cluster = ClusterBuilder::builder()
            .with_pull_policy(composer::ImagePullPolicy::Always)
            .build()
            .await
            .expect("Should bootstrap the cluster!");
    }
}

/// Default options to create a cluster
pub fn default_options() -> StartOptions {
    StartOptions::default()
        .with_agents(default_agents().split(',').collect())
        .with_jaeger(true)
        .with_io_engines(1)
        .with_show_info(true)
        .with_build_all(build_bins())
        .with_env_tags(vec!["CARGO_PKG_NAME"])
}

/// Whether to build the binaries before starting each cluster, so they're never out of date.
/// Not needed on the CI, or by test.sh, as they're already built before running the tests.
fn build_bins() -> bool {
    let is = |key, value| std::env::var(key).is_ok_and(|v| v == value);
    !is("CI", "1") && !is("CLUSTER_BUILD_BINS", "0")
}

/// Cluster with the composer, the rest client and the jaeger pipeline
#[allow(unused)]
pub struct Cluster {
    /// Dropped before the composer, as it sends the last traces to its jaeger.
    trace_flush: Option<TraceFlush>,
    composer: Arc<ComposeTestNt>,
    rest_client: rest_client::RestClient,
    grpc_client: Option<CoreClient>,
    trace_guard: Arc<DefaultGuard>,
    builder: ClusterBuilder,
}

/// Sends the pending traces and shuts down the exporter, on drop.
struct TraceFlush(SdkTracerProvider);
impl TraceFlush {
    /// The runtime for the exporter. It can't be the test's, which is blocked during drop, or
    /// we'd be waiting for traces which can't be sent, until timing out.
    fn runtime() -> &'static tokio::runtime::Runtime {
        static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("trace-exporter")
                .enable_all()
                .build()
                .expect("to build the runtime for the trace exporter")
        });
        &RUNTIME
    }
}
impl Drop for TraceFlush {
    fn drop(&mut self) {
        if let Err(error) = self.0.shutdown_with_timeout(Duration::from_secs(1)) {
            tracing::warn!(%error, "Failed to send the last traces");
        }
    }
}

/// The object store a cluster was started with: where it is, and who to be to it.
///
/// The bucket named here is created on startup, so a test may write to it directly.
pub struct S3Access {
    /// Endpoint of the s3 api, scheme included.
    pub endpoint: String,
    /// Region a request signature must be scoped to.
    pub region: String,
    /// Bucket created on startup.
    pub bucket: String,
    /// Access key id granted that bucket.
    pub access_key_id: String,
    /// Secret for the above.
    pub secret_access_key: String,
}

impl Cluster {
    /// A reference to the compose test utility.
    pub fn composer(&self) -> &ComposeTest {
        &self.composer
    }
    /// The object store's s3 api, as reachable from the host, and the credentials it
    /// was started with.
    ///
    /// Only meaningful where the cluster was built `with_rustfs` or `with_dr`; the
    /// values are the deployer's own, so a test does not carry a second copy of them.
    pub fn s3(&self) -> S3Access {
        S3Access {
            endpoint: deployer_lib::infra::s3::host_endpoint(&self.composer),
            region: deployer_lib::infra::s3::S3_REGION.to_string(),
            bucket: deployer_lib::infra::s3::S3_BUCKET.to_string(),
            access_key_id: deployer_lib::infra::s3::S3_ACCESS_KEY_ID.to_string(),
            secret_access_key: deployer_lib::infra::s3::S3_SECRET_ACCESS_KEY.to_string(),
        }
    }

    /// A dr pair `id` between `cluster` and `peer`, over this cluster's own object store
    /// as the dr agent reaches it.
    ///
    /// Only meaningful where the cluster was built `with_dr`.
    pub fn dr_pair(&self, id: &str, cluster: &str, peer: &str) -> transport::CreateDrClusterPair {
        use deployer_lib::infra::s3;
        let endpoint = s3::s3_endpoint(&self.builder.opts).expect("a cluster built with dr");
        transport::CreateDrClusterPair {
            id: id.into(),
            cluster: cluster.into(),
            peer: peer.into(),
            transport: transport::DrTransport::S3(transport::DrS3Transport {
                endpoint,
                bucket: s3::S3_BUCKET.to_string(),
                prefix: None,
                region: Some(s3::S3_REGION.to_string()),
                credentials: Some(transport::DrS3Credentials::Keys(transport::DrS3Keys {
                    access_key: s3::S3_ACCESS_KEY_ID.to_string(),
                    secret_key: s3::S3_SECRET_ACCESS_KEY.to_string(),
                })),
            }),
        }
    }

    /// A reference to our wrapper over the compose utility.
    /// This can be safely sent across threads.
    pub fn composer_nt(&self) -> &Arc<ComposeTestNt> {
        &self.composer
    }

    /// grpc client for connection
    pub fn grpc_client(&self) -> &CoreClient {
        self.grpc_client.as_ref().unwrap()
    }

    pub async fn new_grpc_client(&self, grpc_timeout: TimeoutOptions) -> CoreClient {
        core_client(&self.composer, &self.builder.opts, grpc_timeout).await
    }

    /// volume service liveness checks whether the volume service responds to the
    /// liveliness probe(generally after restart of core agent), with the timeout and
    /// retry options specified
    pub async fn volume_service_liveness(
        &self,
        timeout_opts: Option<TimeoutOptions>,
    ) -> Result<bool, ReplyError> {
        let client = self.grpc_client().volume();
        let timeout_opts = match timeout_opts {
            Some(opts) => opts,
            None => TimeoutOptions::new()
                .with_req_timeout(Duration::from_millis(500))
                .with_max_retries(20),
        };
        for x in 1..timeout_opts.max_retries().unwrap_or_default() {
            match client
                .probe(Some(Context::new(Some(timeout_opts.clone()))))
                .await
            {
                Ok(resp) => return Ok(resp),
                Err(_) => {
                    tracing::debug!("Volume Service not available, Retrying ....{}", x);
                    tokio::time::sleep(timeout_opts.base_timeout()).await;
                }
            }
        }
        Err(ReplyError::invalid_reply_error(
            "Max tries exceeded, volume service not up".to_string(),
        ))
    }

    /// node service liveness checks whether the node service responds to the
    /// liveliness probe(generally after restart of core agent), with the timeout and
    /// retry options specified
    pub async fn node_service_liveness(
        &self,
        timeout_opts: Option<TimeoutOptions>,
    ) -> Result<bool, ReplyError> {
        let client = self.grpc_client().node();
        let timeout_opts = match timeout_opts {
            Some(opts) => opts,
            None => TimeoutOptions::new()
                .with_req_timeout(Duration::from_millis(100))
                .with_timeout_backoff(Duration::from_millis(25))
                .with_max_retries(100),
        };
        for x in 1..timeout_opts.max_retries().unwrap_or_default() {
            match client
                .probe(Some(Context::new(Some(timeout_opts.clone()))))
                .await
            {
                Ok(resp) => return Ok(resp),
                Err(_) => {
                    tracing::debug!("Node Service not available, Retrying ....{}", x);
                    tokio::time::sleep(timeout_opts.backoff_timeout()).await;
                }
            }
        }
        Err(ReplyError::invalid_reply_error(
            "Max tries exceeded, node service not up".to_string(),
        ))
    }
    fn status_tmo(&self) -> std::time::Duration {
        if self.grpc_tls() {
            Duration::from_secs(3) // if tls is enabled, it may take a bit longer...
        } else {
            Duration::from_secs(2)
        }
    }
    /// Wait till the node is in the given status.
    pub async fn wait_node_status<I: AsRef<NodeId>>(
        &self,
        node_id: I,
        status: NodeStatus,
    ) -> Result<(), String> {
        let tmo = self.status_tmo();
        self.wait_node_status_tmo(node_id, status, tmo).await
    }
    /// Wait till the node is in the given status.
    pub async fn wait_node_status_ext<I: AsRef<NodeId>>(
        &self,
        node_id: I,
        status: impl Fn(&NodeStatus) -> bool,
    ) -> Result<(), String> {
        let tmo = self.status_tmo();
        self.wait_node_status_tmo_ext(node_id, tmo, status).await
    }
    /// Wait till the node is in the given status.
    pub async fn wait_node_status_tmo_ext<I: AsRef<NodeId>>(
        &self,
        node_id: I,
        timeout: Duration,
        status: impl Fn(&NodeStatus) -> bool,
    ) -> Result<(), String> {
        let node_id = node_id.as_ref();
        let node_cli = self.grpc_client().node();
        let start = std::time::Instant::now();
        let mut seen_status = None;
        loop {
            let result = node_cli
                .get(Filter::Node(node_id.clone()), true, None)
                .await;
            match result {
                Ok(nodes) => {
                    if let Some(node) = nodes.0.first() {
                        if status(
                            &node
                                .state()
                                .map(|n| n.status)
                                .unwrap_or(NodeStatus::Unknown),
                        ) {
                            return Ok(());
                        }
                        seen_status = node.state().map(|n| n.status);
                    }
                }
                Err(error) => tracing::error!(%error, "Failed to fetch node"),
            }
            if std::time::Instant::now() > (start + timeout) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!(
            "Node {node_id} not in the desired status within {timeout:?}, currently: {seen_status:?}"
        ))
    }
    /// Wait till the node is in the given status.
    pub async fn wait_node_status_tmo<I: AsRef<NodeId>>(
        &self,
        node_id: I,
        status: NodeStatus,
        timeout: Duration,
    ) -> Result<(), String> {
        let node_id = node_id.as_ref();
        let node_cli = self.grpc_client().node();
        let start = std::time::Instant::now();
        let mut seen_status = None;
        loop {
            let result = node_cli
                .get(Filter::Node(node_id.clone()), true, None)
                .await;
            match result {
                Ok(nodes) => {
                    if let Some(node) = nodes.0.first() {
                        if node.state().map(|n| &n.status) == Some(&status) {
                            return Ok(());
                        }
                        seen_status = node.state().map(|n| n.status);
                    }
                }
                Err(error) => tracing::error!(%error, "Failed to fetch node"),
            }
            if std::time::Instant::now() > (start + timeout) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!(
            "Node {node_id} not {status} within {timeout:?}, currently: {seen_status:?}"
        ))
    }
    /// Wait till the pool is online.
    pub async fn wait_pool_online(&self, pool_id: PoolId) -> Result<(), ()> {
        let tmo = self.status_tmo();
        self.wait_pool_online_tmo(pool_id, tmo).await
    }
    /// Wait till the pool is online, up to the given timeout.
    pub async fn wait_pool_online_tmo(&self, pool_id: PoolId, timeout: Duration) -> Result<(), ()> {
        let start = std::time::Instant::now();
        loop {
            let filter = Filter::Pool(pool_id.clone());
            if let Ok(pools) = self.grpc_client().pool().get(filter, None).await {
                if pools
                    .into_inner()
                    .first()
                    .and_then(|p| p.state().map(|s| s.status == PoolStatus::Online))
                    == Some(true)
                {
                    tracing::info!(
                        pool.id = %pool_id,
                        elapsed = ?start.elapsed(),
                        "Pool is online"
                    );
                    return Ok(());
                }
            }
            if std::time::Instant::now() > (start + timeout) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tracing::warn!(
            pool.id = %pool_id,
            elapsed = ?start.elapsed(),
            "Pool did not come online within the timeout"
        );
        Err(())
    }
    /// Wait till the pool is online.
    pub async fn wait_pools_online<I: AsRef<NodeId>>(&self, node: I) -> Result<(), String> {
        let timeout = self.status_tmo();
        let start = std::time::Instant::now();
        loop {
            let filter = Filter::Node(node.as_ref().clone());
            if let Ok(pools) = self.grpc_client().pool().get(filter, None).await {
                if pools.into_inner().into_iter().all(|p| {
                    p.state()
                        .map(|s| s.status == PoolStatus::Online)
                        .unwrap_or_default()
                }) {
                    return Ok(());
                }
            }
            if std::time::Instant::now() > (start + timeout) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err("Timeout waiting for all pools to be online".to_string())
    }

    /// return grpc handle to the container
    pub async fn grpc_handle(&self, name: &str) -> Result<RpcHandle, String> {
        let mtls = GrpcMtls::from_options(&self.builder.opts).map_err(|error| error.to_string())?;
        match self.composer.containers().iter().find(|&c| c.0 == name) {
            Some(container) => Ok(RpcHandle::connect(
                self.builder.opts.latest_io_api_version(),
                container.0,
                format!("{}:10124", container.1 .1)
                    .parse::<SocketAddr>()
                    .unwrap(),
                20,
                tokio::time::sleep,
                |endpoint| {
                    let mtls = mtls.clone();
                    async move {
                        match mtls {
                            Some(mtls) => mtls.io_connect(endpoint).await,
                            None => {
                                grpc::tls::io_connect(endpoint, !self.builder.opts.no_grpc_tls)
                                    .await
                            }
                        }
                    }
                },
            )
            .await?),
            None => Err(format!("Container {name} not found!")),
        }
    }

    /// Return a grpc handle to the csi-node plugin.
    pub async fn csi_node_client(&self, index: u32) -> Result<CsiNodeClient, Error> {
        let csi_socket = Arc::new(self.csi_socket(index));

        let endpoint = tonic::transport::Endpoint::try_from("http://[::]")?
            .connect_timeout(Duration::from_millis(100));
        let channel = loop {
            let csi_socket = csi_socket.clone();
            match endpoint
                .connect_with_connector(tower::service_fn(move |_: Uri| {
                    let socket = csi_socket.clone();
                    async move {
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                            UnixStream::connect(socket.deref()).await?,
                        ))
                    }
                }))
                .await
            {
                Ok(channel) => break channel,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };

        let csi = rpc::csi::node_client::NodeClient::new(channel);
        let csi_endpoint = self
            .composer()
            .container_ip(&CsiNode::container_name(index));
        let internal = nodeplugin_client(
            &format!("{csi_endpoint}:50055"),
            self.builder.opts.no_grpc_tls,
        )
        .await?;

        Ok(CsiNodeClient {
            csi,
            internal,
            name: CsiNode::container_name(index),
        })
    }

    /// Return a grpc handle to the csi-node plugin via TCP.
    /// This is useful when unix socket cannot be used directly.
    pub async fn csi_node_client_tcp(&self) -> Result<CsiNodeClient, Error> {
        let csi_endpoint = "127.0.0.1";
        let csi =
            rpc::csi::node_client::NodeClient::connect(format!("http://{csi_endpoint}:50059"))
                .await?;
        let internal = nodeplugin_client(
            &format!("{csi_endpoint}:50056"),
            self.builder.opts.no_grpc_tls,
        )
        .await?;

        Ok(CsiNodeClient {
            csi,
            internal,
            name: CsiNode::container_name(1),
        })
    }

    /// Return a grpc handle to the csi-controller.
    pub async fn csi_controller_client(&self) -> Result<CsiControllerClient, Error> {
        let endpoint = tonic::transport::Endpoint::try_from("http://[::]")?
            .connect_timeout(Duration::from_millis(100));
        let socket = CsiController::socket(&self.builder.opts);
        let channel = loop {
            let socket = socket.clone();
            match endpoint
                .connect_with_connector(service_fn(move |_: Uri| {
                    let socket = socket.clone();
                    async move {
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                            UnixStream::connect(socket).await?,
                        ))
                    }
                }))
                .await
            {
                Ok(channel) => break channel,
                Err(_) => sleep(Duration::from_millis(25)).await,
            }
        };

        let csi = rpc::csi::controller_client::ControllerClient::new(channel);

        Ok(CsiControllerClient { csi })
    }

    /// Restart the core agent.
    pub async fn restart_core(&self) {
        self.remove_store_lock(ControlPlaneService::CoreAgent).await;
        self.composer.restart("core").await.unwrap();
    }

    /// Restart the core agent and wait for services to be live.
    pub async fn restart_core_with_liveness(
        &self,
        timeout_opts: Option<TimeoutOptions>,
    ) -> Result<bool, ReplyError> {
        self.restart_core().await;
        self.volume_service_liveness(timeout_opts).await
    }

    /// Wait until the node and its pools are online.
    pub async fn restart_node_wait(&self, index: u32) -> Result<(), String> {
        let node = self.node(index);
        self.composer().restart(&node).await.unwrap();
        self.wait_node_status(&node, NodeStatus::Online).await?;
        self.wait_pools_online(&node).await?;
        Ok(())
    }

    /// Wait until the node and its pools are online.
    pub async fn wait_node_pool(&self, node: &NodeId) -> Result<(), String> {
        self.wait_node_status(node, NodeStatus::Online).await?;
        self.wait_pools_online(node).await?;
        Ok(())
    }

    /// Replace the given old node with a new one from the idles.
    pub async fn replace_node(&self, old: NodeId, new: NodeId) -> Result<(), ()> {
        self.composer().stop(&old).await.unwrap();
        self.wait_node_status(old, NodeStatus::Offline)
            .await
            .unwrap();
        self.composer().start(&new).await.unwrap();
        Ok(())
    }

    /// The etcd endpoint, as reachable from the host.
    pub fn etcd_endpoint(&self) -> String {
        format!("{}:2379", self.composer.host_addr("etcd"))
    }

    /// remove etcd store lock for `name` instance
    pub async fn remove_store_lock(&self, name: ControlPlaneService) {
        let mut store = etcd_client::Client::connect([self.etcd_endpoint()], None)
            .await
            .expect("To connect to etcd.");
        store
            .delete(
                StoreLeaseLockKey::new(&name).key(),
                Some(DeleteOptions::new().with_prefix()),
            )
            .await
            .unwrap();
    }

    /// The node id for `index`.
    pub fn node(&self, index: u32) -> transport::NodeId {
        IoEngine::name(index, &self.builder.opts).into()
    }
    /// How many io-engine nodes deployed.
    pub fn nodes(&self) -> u32 {
        self.builder.opts.io_engines
    }

    /// FIO taskset affinity for non/io-engine cores.
    pub fn fio_taskset(&self) -> String {
        let opts = &self.builder.opts;
        format!("{}", opts.first_core() + opts.io_engines)
    }

    /// The io-engine node nqn for `index`.
    pub fn node_nqn(&self, index: u32) -> transport::HostNqn {
        IoEngine::nqn(index, &self.builder.opts).try_into().unwrap()
    }

    /// The node id for `index`.
    pub fn csi_node(&self, index: u32) -> transport::NodeId {
        CsiNode::name(index, &self.builder.opts).into()
    }

    /// The container name for `index`.
    pub fn csi_container(&self, index: u32) -> String {
        CsiNode::container_name(index)
    }

    /// node id for `index`
    pub fn csi_socket(&self, index: u32) -> String {
        CsiNode::socket(self.csi_node(index).as_str(), &self.builder.opts)
    }

    /// node ip for `index`
    pub fn node_ip(&self, index: u32) -> String {
        let name = self.node(index);
        self.composer.container_ip(name.as_str())
    }

    /// Get the node socket.
    pub fn node_socket(&self, index: u32) -> SocketAddr {
        let name = self.node(index);
        let ip = self.composer.container_ip(name.as_str());
        format!("{ip}:10124").parse::<SocketAddr>().unwrap()
    }

    /// Whether the io-engine nodes serve gRPC over (auto-)TLS.
    pub fn grpc_tls(&self) -> bool {
        !self.builder.opts.no_grpc_tls
    }

    /// pool id for `pool` index on `node` index
    pub fn pool(&self, node: u32, pool: u32) -> transport::PoolId {
        format!("{}-pool-{}", self.node(node), pool + 1).into()
    }

    /// replica id with index for `pool` index and `replica` index
    pub fn replica(node: u32, pool: usize, replica: u32) -> transport::ReplicaId {
        if replica > 254 || pool > 254 || node > 254 {
            panic!("too large");
        }
        let mut uuid = transport::ReplicaId::default().to_string();
        // we can't use a uuid with all zeroes, as spdk seems to ignore it and generate new one
        let replica = replica + 1;
        let _ = uuid.drain(24..uuid.len());
        format!(
            "{}{:02x}{:02x}{:08x}",
            uuid, node as u8, pool as u8, replica
        )
        .try_into()
        .unwrap()
    }

    /// openapi rest client v0
    pub fn rest_v00(&self) -> openapi::tower::client::direct::ApiClient {
        self.rest_client.v0()
    }

    /// A new openapi rest client v0, with its own connections.
    /// Needed by tests which share a cluster, as the connections of [`Self::rest_v00`] are closed
    /// along with the runtime of the test which opened them, even if in use by another test.
    pub fn new_rest_v00(&self) -> openapi::tower::client::direct::ApiClient {
        rest_client::RestClient::new_timeout(
            self.rest_url().as_str(),
            self.builder.trace,
            self.builder.bearer_token.clone(),
            self.builder.rest_timeout,
        )
        .expect("the same settings as the existing client")
        .v0()
    }

    /// Get the openapi rest url.
    pub fn rest_url(&self) -> &Url {
        self.rest_client.url()
    }

    /// New cluster
    async fn new(
        trace: bool,
        trace_guard: Arc<DefaultGuard>,
        timeout_rest: std::time::Duration,
        grpc_timeout: TimeoutOptions,
        bearer_token: Option<String>,
        components: Components,
        composer: ComposeTestNt,
    ) -> Result<Cluster, Error> {
        let rest_client = rest_client::RestClient::new_timeout(
            &format!("http://{}:8081", composer.host_addr("rest")),
            trace,
            bearer_token,
            timeout_rest,
        )
        .unwrap();

        if let Err(error) = components
            .start_wait(&composer, std::time::Duration::from_secs(40))
            .await
        {
            // We're not panicking (yet), so the logs would be lost when the composer is dropped.
            composer.dump_failure_logs();
            return Err(error);
        }

        let unknown_module = "unknown".to_string();
        let mut test_module = None;
        if let Ok(mcp_root) = std::env::var("WORKSPACE_ROOT") {
            backtrace::trace(|frame| {
                backtrace::resolve_frame(frame, |symbol| {
                    if let Some(name) = symbol.name() {
                        if let Some(filename) = symbol.filename() {
                            if filename.starts_with(&mcp_root) && !filename.ends_with(file!()) {
                                let name = name.to_string();
                                let name = match name.split('{').collect::<Vec<_>>().first() {
                                    Some(name) => {
                                        let name = name.to_string();
                                        name.trim_end_matches("::").to_string()
                                    }
                                    None => unknown_module.clone(),
                                };
                                test_module = Some(name);
                            }
                        }
                    }
                });
                test_module.is_none()
            });
        }

        let grpc_client = if components.core_enabled() {
            Some(core_client(&composer, components.options(), grpc_timeout).await)
        } else {
            None
        };

        let cluster = Cluster {
            trace_flush: None,
            composer: Arc::new(composer),
            rest_client,
            grpc_client,
            trace_guard,
            builder: ClusterBuilder::builder(),
        };

        Ok(cluster)
    }
}

fn option_str<F: ToString>(input: Option<F>) -> String {
    match input {
        Some(input) => input.to_string(),
        None => "?".into(),
    }
}

/// Run future and compare result with what's expected.
/// Expected result should be in the form Result<TestValue,TestValue>
/// where TestValue is a useful value which will be added to the returned error
/// string Eg, testing the replica share protocol:
/// test_result(Ok(Nvmf), async move { ... })
/// test_result(Err(NBD), async move { ... })
pub async fn test_result_grpc<F, O, E, T>(
    expected: &Result<O, E>,
    future: F,
) -> Result<(), ReplyError>
where
    F: std::future::Future<Output = Result<T, ReplyError>>,
    E: std::fmt::Debug,
    O: std::fmt::Debug,
    T: std::fmt::Debug,
{
    match future.await {
        Ok(_) if expected.is_ok() => Ok(()),
        Err(_) if expected.is_err() => Ok(()),
        Err(error) => Err(ReplyError::invalid_reply_error(format!(
            "Expected '{expected:#?}' but failed with '{error:?}'!"
        ))),
        Ok(r) => Err(ReplyError::invalid_reply_error(format!(
            "Expected '{expected:#?} {r:#?}' but succeeded!"
        ))),
    }
}

#[macro_export]
macro_rules! result_either {
    ($test:expr) => {
        match $test {
            Ok(v) => v,
            Err(v) => v,
        }
    };
}

#[derive(Clone)]
enum PoolDisk {
    Malloc(u64),
    Uri(String),
    Tmp(TmpDiskFile),
}
impl PoolDisk {
    /// The hugepages used by the disk, in MiB: malloc disks are made of them.
    fn hugepages_mib(&self) -> u32 {
        match self {
            PoolDisk::Malloc(size) => size.div_ceil(1024 * 1024) as u32,
            PoolDisk::Uri(uri) if uri.starts_with("malloc:") => uri
                .split(['?', '&'])
                .find_map(|arg| arg.strip_prefix("size_mb=")?.parse().ok())
                .unwrap_or_default(),
            PoolDisk::Uri(_) | PoolDisk::Tmp(_) => 0,
        }
    }
}

/// Wrapper over a temporary "disk" file, which gets deleted on drop.
#[derive(Clone)]
pub struct TmpDiskFile {
    inner: Arc<TmpDiskFileInner>,
}

/// Temporary "disk" file, which gets deleted on drop.
#[derive(Debug)]
pub struct TmpDiskFileInner {
    file: String,
    path: String,
    uri: String,
    cleanup: bool,
}

impl TmpDiskFile {
    /// Creates a new file on `path` with `size`.
    /// The file is deleted on drop.
    pub fn new(name: &str, size: u64) -> Self {
        Self {
            inner: Arc::new(TmpDiskFileInner::new(name, size)),
        }
    }
    /// Disk URI to be used by the dataplane.
    pub fn uri(&self) -> &str {
        self.inner.uri()
    }
    /// Disk path on the host.
    pub fn path(&self) -> &str {
        &self.inner.path
    }

    /// Resizes the disk by `expand_by`.
    pub fn expand(self, expand_by: u64) -> std::io::Result<()> {
        let file: std::fs::File = std::fs::OpenOptions::new().write(true).open(self.path())?;
        let new_size = file.metadata()?.len().saturating_add(expand_by);
        file.set_len(new_size)?;
        Ok(())
    }

    /// Get the inner disk if there are no other references to it.
    pub fn into_inner(self) -> Result<TmpDiskFileInner, Arc<TmpDiskFileInner>> {
        Arc::try_unwrap(self.inner)
    }
}

/// The names of the tmp disk files in use, by the clusters running at the same time.
static TMP_DISKS: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

impl TmpDiskFileInner {
    fn new(name: &str, size: u64) -> Self {
        let disk = Self::make_new(name);
        let file = std::fs::File::create(&disk.path).expect("to create the tmp file");
        file.set_len(size).expect("to truncate the tmp file");
        disk
    }
    fn make_new(name: &str) -> Self {
        let file = Self::claim_file(name);
        let (path, container) = Self::make_path(&file);
        let pool_id = PoolId::new();
        Self {
            file,
            // the io-engine is setup with a bind mount from /workspace/tmp to /host/tmp
            uri: format!("aio://{container}?blk_size=512&uuid={pool_id}"),
            path,
            cleanup: true,
        }
    }
    /// Claim a file name which is not in use: the plain one unless another cluster has it, so
    /// we don't pollute the workspace with new files.
    fn claim_file(name: &str) -> String {
        let mut disks = TMP_DISKS.lock().unwrap();
        let mut file = format!("io-engine-disk-{name}");
        let mut index = 0;
        while !disks.insert(file.clone()) {
            index += 1;
            file = format!("io-engine-disk-{name}-{index}");
        }
        file
    }
    fn make_path(file: &str) -> (String, String) {
        let host_tmp = deployer_lib::host_tmp().expect("workspace error");
        (format!("{host_tmp}/{file}"), format!("/host/tmp/{file}"))
    }
    fn uri(&self) -> &str {
        &self.uri
    }
    /// Move the disk to another location.
    pub fn rename(&mut self, new_name: &str) -> std::io::Result<()> {
        let new_disk = Self::make_new(new_name);
        std::fs::rename(&self.path, &new_disk.path)?;
        self.cleanup = false;
        *self = new_disk;
        Ok(())
    }
}

impl Drop for TmpDiskFileInner {
    fn drop(&mut self) {
        if self.cleanup {
            std::fs::remove_file(&self.path).expect("to unlink the tmp file");
        }
        TMP_DISKS.lock().unwrap().remove(&self.file);
    }
}

/// Builder for the Cluster
pub struct ClusterBuilder {
    opts: StartOptions,
    pools: HashMap<u32, Vec<PoolDisk>>,
    replicas: Replica,
    trace: bool,
    env_filter: Option<EnvFilter>,
    bearer_token: Option<String>,
    rest_timeout: std::time::Duration,
    grpc_timeout: TimeoutOptions,
    exclusive: bool,
    expect_panic: bool,
}

#[derive(Default)]
struct Replica {
    count: u32,
    size: u64,
    share: transport::Protocol,
}

/// The default timeout options for every grpc request.
fn grpc_timeout_opts() -> TimeoutOptions {
    TimeoutOptions::default()
        .with_req_timeout(Duration::from_secs(5))
        .with_timeout_backoff(Duration::from_millis(500))
        .with_max_retries(2)
}

impl ClusterBuilder {
    /// Cluster Builder with default options.
    #[must_use]
    pub fn builder() -> Self {
        ClusterBuilder {
            opts: default_options(),
            pools: Default::default(),
            replicas: Default::default(),
            trace: true,
            env_filter: None,
            bearer_token: None,
            rest_timeout: Duration::from_secs(5),
            grpc_timeout: grpc_timeout_opts(),
            exclusive: false,
            expect_panic: false,
        }
        .with_default_tracing()
    }
    /// Update the start options.
    #[must_use]
    pub fn with_options<F>(mut self, set: F) -> Self
    where
        F: Fn(StartOptions) -> StartOptions,
    {
        self.opts = set(self.opts);
        self
    }
    /// Update the start options, if enabled.
    #[must_use]
    pub fn with_options_en<F>(mut self, enabled: bool, set: F) -> Self
    where
        F: Fn(StartOptions) -> StartOptions,
    {
        if enabled {
            self.opts = set(self.opts);
        }
        self
    }
    /// Enable/Disable the default tokio tracing setup.
    #[must_use]
    pub fn with_default_tracing(self) -> Self {
        self.with_tracing_filter(
            Self::rust_log_add_quiet_defaults(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
            )
            .to_string()
            .as_str(),
        )
    }
    /// Silence stor_port and deployer_cluster traces by setting them to WARN.
    #[must_use]
    pub fn with_silence_test_traces(mut self) -> Self {
        self.env_filter = self.env_filter.map(|f| {
            f.add_directive(Directive::from_str("stor_port=warn").unwrap())
                .add_directive(Directive::from_str("deployer_cluster=warn").unwrap())
                .add_directive(Directive::from_str("h2=off").unwrap())
        });
        self
    }
    fn rust_log_add_quiet_defaults(
        current: tracing_subscriber::EnvFilter,
    ) -> tracing_subscriber::EnvFilter {
        let main = match current.to_string().as_str() {
            "debug" => "debug",
            "trace" => "trace",
            _ => return current,
        };
        let logs = format!("{main},{RUST_LOG_SILENCE_DEFAULTS}");
        tracing_subscriber::EnvFilter::new(logs)
    }
    /// Enable/Disable jaeger tracing.
    #[must_use]
    pub fn with_jaeger_tracing(mut self, enabled: bool) -> Self {
        self.trace = enabled;
        self
    }
    /// Use the provided filter for tracing.
    #[must_use]
    pub fn with_tracing_filter<'a>(mut self, filter: impl Into<Option<&'a str>>) -> Self {
        self.env_filter = filter.into().map(tracing_subscriber::EnvFilter::new);
        self
    }
    /// Rest request timeout.
    #[must_use]
    pub fn with_rest_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.rest_timeout = timeout;
        self
    }
    /// Add `count` malloc pools (100MiB size) to each node.
    #[must_use]
    pub fn with_pools(mut self, count: u32) -> Self {
        for _ in 0..count {
            for node in 0..self.opts.io_engines {
                if let Some(pools) = self.pools.get_mut(&node) {
                    pools.push(PoolDisk::Malloc(100 * 1024 * 1024));
                } else {
                    self.pools
                        .insert(node, vec![PoolDisk::Malloc(100 * 1024 * 1024)]);
                }
            }
        }
        self
    }
    /// Add `count` malloc pools with given size to each node.
    #[must_use]
    pub fn with_pools_size(mut self, count: u32, size: u64) -> Self {
        for _ in 0..count {
            for node in 0..self.opts.io_engines {
                if let Some(pools) = self.pools.get_mut(&node) {
                    pools.push(PoolDisk::Malloc(size));
                } else {
                    self.pools.insert(node, vec![PoolDisk::Malloc(size)]);
                }
            }
        }
        self
    }
    /// Add pool URI with `disk` to the node `index`.
    #[must_use]
    pub fn with_pool(mut self, index: u32, disk: &str) -> Self {
        if let Some(pools) = self.pools.get_mut(&index) {
            pools.push(PoolDisk::Uri(disk.to_string()));
        } else {
            self.pools
                .insert(index, vec![PoolDisk::Uri(disk.to_string())]);
        }
        self
    }
    /// Add a tmpfs img pool with `disk` to each io-engine node with the specified `size`.
    #[must_use]
    pub fn with_tmpfs_pool(mut self, size: u64) -> Self {
        for node in 0..self.opts.io_engines {
            self = self.with_tmpfs_pool_ix(node, size);
        }
        self
    }
    /// Add a tmpfs img pool with `disk` to the indexed io-engine node with the specified `size`.
    #[must_use]
    pub fn with_tmpfs_pool_ix(mut self, node: u32, size: u64) -> Self {
        // If we use a new file everytime it can also pollute the workspace when
        // we don't clean up properly...
        // Let's try to reuse the same disk for now and see how it goes..
        let name = format!("index-{index}-node-{node}", index = self.pools.len());
        let disk = TmpDiskFile::new(&name, size);
        if let Some(pools) = self.pools.get_mut(&node) {
            pools.push(PoolDisk::Tmp(disk));
        } else {
            self.pools.insert(node, vec![PoolDisk::Tmp(disk)]);
        }
        self
    }
    /// Specify `count` replicas to add to each node per pool.
    #[must_use]
    pub fn with_replicas(mut self, count: u32, size: u64, share: transport::Protocol) -> Self {
        self.replicas = Replica { count, size, share };
        self
    }
    /// Specify `count` io_engines for the cluster.
    #[must_use]
    pub fn with_io_engines(mut self, count: u32) -> Self {
        self.opts = self.opts.with_io_engines(count);
        self
    }
    /// Specify the image pull policy.
    #[must_use]
    pub fn with_pull_policy(mut self, policy: ImagePullPolicy) -> Self {
        self.opts = self.opts.with_pull_policy(policy);
        self
    }
    /// Specify which agents to use.
    #[must_use]
    pub fn with_agents(mut self, agents: Vec<&str>) -> Self {
        self.opts = self.opts.with_agents(agents);
        self
    }
    /// Specify the node deadline for the node agent.
    /// eg: 2s.
    #[must_use]
    pub fn with_node_deadline(mut self, deadline: &str) -> Self {
        self.opts = self.opts.with_node_deadline(deadline);
        self
    }
    /// The period at which the registry updates its cache of all
    /// resources from all nodes.
    #[must_use]
    pub fn with_cache_period(mut self, period: &str) -> Self {
        self.opts = self.opts.with_cache_period(period);
        self
    }

    /// With reconcile periods:
    /// `busy` for when there's work that needs to be retried on the next poll
    /// `idle` when there's no work pending.
    #[must_use]
    pub fn with_reconcile_period(mut self, busy: Duration, idle: Duration) -> Self {
        self.opts = self.opts.with_reconcile_period(busy, idle);
        self
    }
    /// The garbage collectors run once every `multiplier` reconcile periods.
    #[must_use]
    pub fn with_gc_period_multiplier(mut self, multiplier: u32) -> Self {
        self.opts = self.opts.with_gc_period_multiplier(multiplier);
        self
    }
    #[must_use]
    pub fn with_faulted_child_wait_period(mut self, twait: Duration) -> Self {
        self.opts = self.opts.with_faulted_child_wait_period(twait);
        self
    }

    /// With store operation timeout.
    #[must_use]
    pub fn with_store_timeout(mut self, timeout: Duration) -> Self {
        self.opts = self.opts.with_store_timeout(timeout);
        self
    }
    /// With store lease ttl.
    #[must_use]
    pub fn with_store_lease_ttl(mut self, ttl: Duration) -> Self {
        self.opts = self.opts.with_store_lease_ttl(ttl);
        self
    }
    /// Specify the node connect and request timeouts.
    #[must_use]
    pub fn with_req_timeouts(mut self, connect: Duration, request: Duration) -> Self {
        self.opts = self.opts.with_req_timeouts(true, connect, request);
        self
    }
    /// Specify the node connect and request timeouts and whether to use minimum timeouts or not.
    #[must_use]
    pub fn with_req_timeouts_min(
        mut self,
        no_min: bool,
        connect: Duration,
        request: Duration,
    ) -> Self {
        self.opts = self.opts.with_req_timeouts(no_min, connect, request);
        self
    }
    /// Specify the message grpc timeout options.
    #[must_use]
    pub fn with_grpc_timeouts(mut self, timeout: TimeoutOptions) -> Self {
        self.grpc_timeout = timeout;
        self
    }
    /// Specify whether gRPC TLS is enabled or not.
    #[must_use]
    pub fn with_grpc_tls(mut self, tls: bool) -> Self {
        self.opts = self.opts.with_grpc_tls(tls);
        self
    }
    /// Specify whether gRPC TLS is enforced by rejecting plaintext clients.
    #[must_use]
    pub fn with_grpc_tls_enforced(mut self, enforced: bool) -> Self {
        self.opts = self.opts.with_grpc_tls_enforced(enforced);
        self
    }
    /// Specify whether file-backed mutual TLS is used between the core agent and io-engines.
    #[must_use]
    pub fn with_grpc_mtls(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_grpc_mtls(enabled);
        self
    }
    /// Specify whether rest is enabled or not.
    #[must_use]
    pub fn with_rest(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_rest(enabled, None);
        self
    }
    /// Specify which csi components should be enabled.
    #[must_use]
    pub fn with_csi(mut self, controller: bool, node: bool) -> Self {
        self.opts = self.opts.with_csi(controller, node);
        self
    }
    /// Specify which csi components should be enabled.
    #[must_use]
    pub fn with_app_nodes(mut self, nodes: u32) -> Self {
        self.opts = self.opts.with_app_nodes(nodes);
        self
    }
    /// Run RWX vm for csi-node-2.
    #[must_use]
    pub fn with_rwx_vm(mut self, rwx_vm: bool) -> Self {
        self.opts = self.opts.with_rwx_vm(rwx_vm);
        self
    }
    /// Specify whether csi node registration should be enabled.
    #[must_use]
    pub fn with_csi_registration(mut self, opt: bool) -> Self {
        self.opts = self.opts.with_csi_registration(opt);
        self
    }
    /// Specify whether jaeger is enabled or not.
    #[must_use]
    pub fn with_jaeger(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_jaeger(enabled);
        if !enabled {
            self.trace = false;
        }
        self
    }
    /// Use the RustFS object store.
    #[must_use]
    pub fn with_rustfs(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_rustfs(enabled);
        self
    }
    /// Run disaster recovery: the dr agent and the object store it works through.
    #[must_use]
    pub fn with_dr(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_dr(enabled);
        self
    }
    /// Specify whether rest is enabled or not and whether to use authentication or not.
    #[must_use]
    pub fn with_rest_auth(mut self, enabled: bool, jwk: Option<String>) -> Self {
        self.opts = self.opts.with_rest(enabled, jwk);
        self
    }
    /// Specify whether HTTP requests are restricted to the liveness/ready probes.
    #[must_use]
    pub fn with_http_restrict(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_http_restrict(enabled);
        self
    }
    /// Specify whether the components should be cargo built or not.
    #[must_use]
    pub fn with_build(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_build(enabled);
        self
    }
    /// Specify whether the workspace binaries should be cargo built or not.
    #[must_use]
    pub fn with_build_all(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_build_all(enabled);
        self
    }
    /// Specify whether eventing is enabled or not.
    pub fn with_eventing(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_eventing(enabled);
        self
    }
    /// Specify whether host's mount dev and udev is needed or not.
    pub fn with_mount_host_dev_udev(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_mount_host_dev_udev(enabled);
        self
    }
    /// Specify whether allow non peristent devlink is needed or not.
    pub fn with_allow_non_persistent_devlink(mut self, enabled: bool) -> Self {
        self.opts = self.opts.with_allow_non_persistent_devlink(enabled);
        self
    }
    /// Build into the resulting Cluster using a composer closure, eg:
    /// .compose_build(|c| c.with_logs(false)).
    pub async fn compose_build<F>(mut self, set: F) -> Result<Cluster, Error>
    where
        F: Fn(Builder) -> Builder,
    {
        let (components, composer, slot) = self.build_prepare().await?;
        let composer = set(composer);
        let mut cluster = self.new_cluster(components, composer, slot).await?;
        cluster.builder = self;
        Ok(cluster)
    }
    /// The test is expected to panic, so its logs are not dumped into the ci-report.
    /// Use along with `#[should_panic]`, which we have no way of knowing about.
    #[must_use]
    pub fn with_expect_panic(mut self) -> Self {
        self.expect_panic = true;
        self
    }
    /// Don't run alongside any other cluster.
    /// For tests which act on resources shared by all clusters, ex: all of the host's nvme devices.
    #[must_use]
    pub fn with_exclusive(mut self) -> Self {
        self.exclusive = true;
        self
    }
    /// Build into the resulting Cluster, once there's a free slot for it.
    pub async fn build(mut self) -> Result<Cluster, Error> {
        let (components, composer, slot) = self.build_prepare().await?;
        let mut cluster = self.new_cluster(components, composer, slot).await?;
        cluster.builder = self;
        Ok(cluster)
    }
    /// Wait for a slot and prepare the cluster to run on it.
    async fn build_prepare(&mut self) -> Result<(Components, Builder, ClusterSlot), Error> {
        let io_engines = self.opts.io_engines + self.opts.idle_io_engines;
        let needs = if self.exclusive || self.opts.needs_all_cores() {
            slot::Needs::Exclusive
        } else if self.opts.needs_host() {
            slot::Needs::FirstSlot
        } else {
            slot::Needs::AnySlot
        };
        // If the pools aren't set up through us then the test creates its own.
        let mut pools = self.pools.values().flatten().peekable();
        let malloc_pools = pools
            .peek()
            .is_some()
            .then(|| pools.map(PoolDisk::hugepages_mib).sum());
        let hugepages = slot::cluster_hugepages_mib(io_engines, malloc_pools);
        let slot = ClusterSlot::acquire(needs, hugepages).await;
        if let Some(slot) = slot.index() {
            self.opts = self.opts.clone().with_cluster_slot(slot);
        }

        // Ensure that the composer is initialised with the correct root path.
        composer::initialize(
            std::path::Path::new(std::env!("WORKSPACE_ROOT"))
                .to_str()
                .unwrap(),
        );
        let components = Components::new(self.opts.clone());
        let composer = Builder::new().name(&self.opts.cluster_label.name());
        // The container ips are assigned as they're added, so the network must be set first.
        let composer = self
            .opts
            .configure_slot(composer)?
            .configure(components.clone())?
            .with_base_image(self.opts.base_image.clone())
            .autorun(false)
            .with_clean(true)
            // test script will clean up containers if ran on CI/CD
            .with_clean_on_panic(false)
            .with_logs(true);
        Ok((components, composer, slot))
    }

    async fn new_cluster(
        &mut self,
        components: Components,
        compose_builder: Builder,
        slot: ClusterSlot,
    ) -> Result<Cluster, Error> {
        let subscriber = Registry::default()
            // todo: add env filter as an optional layer
            .with(self.env_filter.take().unwrap())
            .with(tracing_subscriber::fmt::layer());

        let mut tracing_tags = vec![];
        let mut trace_flush = None;
        let trace_guard = Arc::new(match self.trace {
            true => {
                tracing_tags.append(&mut default_tracing_tags(
                    utils::raw_version_str(),
                    env!("CARGO_PKG_VERSION"),
                ));
                tracing_tags.dedup();
                tracing_tags.push(KeyValue::new(
                    opentelemetry_semantic_conventions::resource::SERVICE_NAME,
                    "cluster-client".to_owned(),
                ));

                let jaeger = compose_builder
                    .container_ip("jaeger")
                    .map_or_else(|| "127.0.0.1".to_string(), |ip| ip.to_string());
                global::set_text_map_propagator(TraceContextPropagator::new());
                let _runtime = TraceFlush::runtime().enter();
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_tonic()
                    .with_endpoint(format!("http://{jaeger}:4317"))
                    .build()
                    .expect("Should be able to initialise the exporter");
                let provider = SdkTracerProvider::builder()
                    .with_batch_exporter(exporter)
                    .with_resource(
                        Resource::builder_empty()
                            .with_attributes(tracing_tags)
                            .build(),
                    )
                    .build();
                global::set_tracer_provider(provider.clone());
                trace_flush = Some(TraceFlush(provider.clone()));
                let tracer = provider.tracer("tracing-otel-subscriber");
                let telemetry = tracing_opentelemetry::layer().with_tracer(tracer);
                tracing::subscriber::set_default(subscriber.with(telemetry))
            }
            false => tracing::subscriber::set_default(subscriber),
        });

        let mut composer = ComposeTestNt::new(compose_builder).await?;
        composer.set_guard(slot);
        composer.set_expect_panic(self.expect_panic);

        let mut cluster = Cluster::new(
            self.trace,
            trace_guard,
            self.rest_timeout,
            self.grpc_timeout.clone(),
            self.bearer_token.clone(),
            components,
            composer,
        )
        .await?;
        cluster.trace_flush = trace_flush;

        if self.opts.show_info {
            for container in cluster.composer.list_cluster_containers().await? {
                let networks = container.network_settings.unwrap().networks.unwrap();
                let ip = networks
                    .get(cluster.composer.network_name())
                    .unwrap()
                    .ip_address
                    .clone();
                tracing::debug!(
                    "{:?} [{}] {}",
                    container.names.clone().unwrap_or_default(),
                    ip.clone().unwrap_or_default(),
                    option_str(container.command.clone())
                );
            }
        }

        for pool in &self.pools() {
            let pool_client = cluster.grpc_client().pool();
            let replica_client = cluster.grpc_client().replica();
            pool_client
                .create(
                    &CreatePool {
                        node: pool.node.clone().into(),
                        id: pool.id(),
                        disks: vec![pool.disk()],
                        labels: None,
                        encryption: None,
                        cluster_size: None,
                        max_expansion: None,
                    },
                    None,
                )
                .await
                .unwrap();

            for replica in &pool.replicas {
                replica_client.create(replica, None).await.unwrap();
            }
        }

        Ok(cluster)
    }
    fn pools(&self) -> Vec<Pool> {
        let mut pools = vec![];

        for (node, i_pools) in &self.pools {
            for (pool_index, pool) in i_pools.iter().enumerate() {
                let mut pool = Pool {
                    node: IoEngine::name(*node, &self.opts),
                    disk: pool.clone(),
                    index: (pool_index + 1) as u32,
                    replicas: vec![],
                };
                for replica_index in 0..self.replicas.count {
                    let rep_id = Cluster::replica(*node, pool_index, replica_index);
                    pool.replicas.push(transport::CreateReplica {
                        node: pool.node.clone().into(),
                        name: None,
                        uuid: rep_id,
                        pool_id: pool.id(),
                        pool_uuid: None,
                        size: self.replicas.size,
                        thin: false,
                        share: self.replicas.share,
                        managed: false,
                        ..Default::default()
                    });
                }
                pools.push(pool);
            }
        }
        pools
    }
}

struct Pool {
    node: String,
    disk: PoolDisk,
    index: u32,
    replicas: Vec<transport::CreateReplica>,
}

impl Pool {
    fn id(&self) -> transport::PoolId {
        format!("{}-pool-{}", self.node, self.index).into()
    }
    fn disk(&self) -> transport::PoolDeviceUri {
        match &self.disk {
            PoolDisk::Malloc(size) => {
                let size = size / (1024 * 1024);
                format!("malloc:///disk{}?size={}MiB", self.index, size).into()
            }
            PoolDisk::Uri(uri) => uri.into(),
            PoolDisk::Tmp(disk) => disk.uri().into(),
        }
    }
}

fn grpc_addr(ip: String, no_grpc_tls: bool) -> String {
    let scheme = if no_grpc_tls { "http" } else { "https" };
    format!("{scheme}://{ip}:50051")
}

/// A core agent gRPC client, authenticating with the deployer certificate when mTLS is on.
async fn core_client(
    composer: &ComposeTest,
    options: &StartOptions,
    grpc_timeout: TimeoutOptions,
) -> CoreClient {
    let uri = Uri::try_from(grpc_addr(
        composer.container_ip("core"),
        options.no_grpc_tls,
    ))
    .unwrap();
    match GrpcMtls::from_options(options).expect("the gRPC mTLS material must be available") {
        Some(mtls) => CoreClient::new_with_tls(
            uri,
            grpc_timeout,
            mtls.client_tls()
                .expect("the deployer mTLS client certificate files must be readable"),
        )
        .await
        .expect("the mTLS core client must be built"),
        None => CoreClient::new(uri, grpc_timeout).await,
    }
}

/// Connect an internal node plugin client to `host:port`.
///
/// The nodeplugin server is TLS-only when gRPC TLS is enabled, so connect over auto-TLS in that
/// case; otherwise a plaintext connection is used.
async fn nodeplugin_client(
    endpoint: &str,
    no_grpc_tls: bool,
) -> Result<
    csi_driver::node::internal::node_plugin_client::NodePluginClient<tonic::transport::Channel>,
    Error,
> {
    use csi_driver::node::internal::node_plugin_client::NodePluginClient;
    if no_grpc_tls {
        Ok(NodePluginClient::connect(format!("http://{endpoint}")).await?)
    } else {
        // The auto-tls connector performs the TLS handshake itself, so the endpoint uses an
        // http scheme to stop tonic from applying (and rejecting) its own TLS logic.
        let endpoint = tonic::transport::Endpoint::try_from(format!("http://{endpoint}"))?;
        let channel = grpc::tls::auto_tls_connect(&endpoint).await?;
        Ok(NodePluginClient::new(channel))
    }
}

/// Bundles both the csi and the internal node service.
pub struct CsiNodeClient {
    csi: csi_driver::csi::node_client::NodeClient<tonic::transport::Channel>,
    internal:
        csi_driver::node::internal::node_plugin_client::NodePluginClient<tonic::transport::Channel>,
    name: String,
}
impl CsiNodeClient {
    /// Get the csi node name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Get a mutable reference to the node-plugin csi client.
    pub fn csi(
        &mut self,
    ) -> &mut csi_driver::csi::node_client::NodeClient<tonic::transport::Channel> {
        &mut self.csi
    }
    /// Get a mutable reference to the node-plugin internal node client.
    pub fn internal(
        &mut self,
    ) -> &mut csi_driver::node::internal::node_plugin_client::NodePluginClient<
        tonic::transport::Channel,
    > {
        &mut self.internal
    }
    /// Stage the given volume.
    pub async fn node_stage_volume(
        &mut self,
        volume: &Volume,
        publish_context: HashMap<String, String>,
    ) -> Result<NodeStageVolumeResponse, Error> {
        let uuid = &volume.spec.uuid;
        let uri = &volume.state.target.as_ref().unwrap().device_uri;
        self.node_stage_volume_inner(uuid, uri, publish_context)
            .await
    }
    /// Similar to [`node_stage_volume`] but with the internal volume type.
    pub async fn node_stage_volume_(
        &mut self,
        volume: &transport::Volume,
        publish_context: HashMap<String, String>,
    ) -> Result<NodeStageVolumeResponse, Error> {
        let uuid = volume.uuid();
        let uri = volume.state().target.unwrap().device_uri;
        self.node_stage_volume_inner(uuid, uri, publish_context)
            .await
    }
    async fn node_stage_volume_inner(
        &mut self,
        uuid: &impl ToString,
        uri: impl Into<String>,
        publish_context: HashMap<String, String>,
    ) -> Result<NodeStageVolumeResponse, Error> {
        let mut context = std::collections::HashMap::new();
        context.insert("uri".into(), uri.into());
        context.extend(publish_context);
        let request = rpc::csi::NodeStageVolumeRequest {
            volume_id: uuid.to_string(),
            publish_context: context,
            staging_target_path: "unused".to_string(),
            volume_capability: Some(rpc::csi::VolumeCapability {
                access_mode: Some(rpc::csi::volume_capability::AccessMode {
                    mode: rpc::csi::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
                }),
                access_type: Some(rpc::csi::volume_capability::AccessType::Block(
                    rpc::csi::volume_capability::BlockVolume {},
                )),
            }),
            secrets: Default::default(),
            volume_context: Default::default(),
        };
        let response = self.csi.node_stage_volume(request).await?;
        Ok(response.into_inner())
    }
    /// Stage the given filesystem volume.
    pub async fn node_stage_volume_fs(
        &mut self,
        volume: &Volume,
        fs_type: &str,
        publish_context: HashMap<String, String>,
        volume_context: HashMap<String, String>,
    ) -> Result<NodeStageVolumeResponse, Error> {
        let mut context = std::collections::HashMap::new();
        context.insert(
            "uri".into(),
            volume
                .state
                .target
                .as_ref()
                .expect("volume target to exist")
                .device_uri
                .to_string(),
        );
        context.extend(publish_context);
        let request = rpc::csi::NodeStageVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            publish_context: context,
            staging_target_path: format!("/var/tmp/staging/mount/{}", volume.spec.uuid),
            volume_capability: Some(rpc::csi::VolumeCapability {
                access_mode: Some(rpc::csi::volume_capability::AccessMode {
                    mode: rpc::csi::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
                }),
                access_type: Some(rpc::csi::volume_capability::AccessType::Mount(
                    rpc::csi::volume_capability::MountVolume {
                        fs_type: fs_type.to_string(),
                        mount_flags: vec![],
                        volume_mount_group: "".to_string(),
                    },
                )),
            }),
            secrets: Default::default(),
            volume_context,
        };
        let response = self.csi.node_stage_volume(request).await?;
        Ok(response.into_inner())
    }
    /// Unstage the given volume.
    pub async fn node_unstage_volume(
        &mut self,
        volume: &Volume,
    ) -> Result<NodeUnstageVolumeResponse, Error> {
        let request = rpc::csi::NodeUnstageVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            staging_target_path: format!("/var/tmp/staging/mount/{}", volume.spec.uuid),
        };
        let response = self.csi.node_unstage_volume(request).await?;
        Ok(response.into_inner())
    }
    /// Similar to [`node_unstage_volume`] but with the internal volume type.
    pub async fn node_unstage_volume_(
        &mut self,
        volume: &transport::Volume,
    ) -> Result<NodeUnstageVolumeResponse, Error> {
        let uuid = volume.uuid();
        let request = rpc::csi::NodeUnstageVolumeRequest {
            volume_id: uuid.to_string(),
            staging_target_path: format!("/var/tmp/staging/mount/{uuid}"),
        };
        let response = self.csi.node_unstage_volume(request).await?;
        Ok(response.into_inner())
    }
    /// Stage the given volume.
    pub async fn node_publish_volume(
        &mut self,
        volume: &Volume,
        publish_context: HashMap<String, String>,
    ) -> Result<rpc::csi::NodePublishVolumeResponse, Error> {
        std::fs::create_dir_all("/var/tmp/target/mount")?;

        let request = rpc::csi::NodePublishVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            publish_context,
            staging_target_path: format!("/var/tmp/staging/mount/{}", volume.spec.uuid),
            target_path: format!("/var/tmp/target/mount/{}", volume.spec.uuid),
            volume_capability: Some(rpc::csi::VolumeCapability {
                access_mode: Some(rpc::csi::volume_capability::AccessMode {
                    mode: rpc::csi::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
                }),
                access_type: Some(rpc::csi::volume_capability::AccessType::Block(
                    rpc::csi::volume_capability::BlockVolume {},
                )),
            }),
            readonly: false,
            secrets: Default::default(),
            volume_context: Default::default(),
        };
        let response = self.csi.node_publish_volume(request).await?;
        Ok(response.into_inner())
    }
    /// Publish the given volume.
    pub async fn node_publish_volume_fs(
        &mut self,
        volume: &Volume,
        fs_type: &str,
        publish_context: HashMap<String, String>,
    ) -> Result<rpc::csi::NodePublishVolumeResponse, Error> {
        std::fs::create_dir_all("/var/tmp/target/mount")?;

        let request = rpc::csi::NodePublishVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            publish_context,
            staging_target_path: format!("/var/tmp/staging/mount/{}", volume.spec.uuid),
            target_path: format!("/var/tmp/target/mount/{}", volume.spec.uuid),
            volume_capability: Some(rpc::csi::VolumeCapability {
                access_mode: Some(rpc::csi::volume_capability::AccessMode {
                    mode: rpc::csi::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
                }),
                access_type: Some(rpc::csi::volume_capability::AccessType::Mount(
                    rpc::csi::volume_capability::MountVolume {
                        fs_type: fs_type.to_string(),
                        mount_flags: vec![],
                        volume_mount_group: "".to_string(),
                    },
                )),
            }),
            readonly: false,
            secrets: Default::default(),
            volume_context: Default::default(),
        };
        let response = self.csi.node_publish_volume(request).await?;
        Ok(response.into_inner())
    }
    /// Unpublish the given volume.
    pub async fn node_unpublish_volume(
        &mut self,
        volume: &Volume,
    ) -> Result<rpc::csi::NodeUnpublishVolumeResponse, Error> {
        let request = rpc::csi::NodeUnpublishVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            target_path: format!("/var/tmp/target/mount/{}", volume.spec.uuid),
        };
        let response = self.csi.node_unpublish_volume(request).await?;

        Ok(response.into_inner())
    }
}

/// Disconnects the host from the given volume target on drop.
/// Other targets are left alone, as they may be in use by the other clusters.
pub struct NvmeDisconnect {
    nqn: String,
}
impl NvmeDisconnect {
    /// Disconnect from the target with the given device uri, on drop.
    pub fn new(device_uri: &str) -> Self {
        let uri = Url::parse(device_uri).expect("a valid device uri");
        Self {
            nqn: uri.path().trim_start_matches('/').to_string(),
        }
    }
    /// The nqn of the target.
    pub fn nqn(&self) -> &str {
        &self.nqn
    }
}
impl Drop for NvmeDisconnect {
    fn drop(&mut self) {
        // The test itself has usually disconnected already, in which case there's nothing to do.
        // Otherwise this fails, unless we're root.
        if nvmeadm::nvmf_discovery::disconnect(&self.nqn).is_ok() {
            return;
        }
        // The sudo PATH may not have it, ex: if it's only in our nix shell.
        let nvme = composer::Binary::which("nvme").unwrap_or_else(|_| "nvme".to_string());
        let status = std::process::Command::new(env!("SUDO"))
            .args([nvme.as_str(), "disconnect", "-n", &self.nqn])
            .status();
        if !status.as_ref().is_ok_and(|status| status.success()) {
            tracing::error!(nqn = self.nqn, ?status, "Failed to disconnect");
        }
    }
}

/// Bundles the csi controller client.
pub struct CsiControllerClient {
    csi: csi_driver::csi::controller_client::ControllerClient<tonic::transport::Channel>,
}

impl CsiControllerClient {
    /// Get a mutable reference to the csi controller client.
    pub fn csi(
        &mut self,
    ) -> &mut csi_driver::csi::controller_client::ControllerClient<tonic::transport::Channel> {
        &mut self.csi
    }

    /// Create the given snapshot.
    pub async fn create_snapshot(
        &mut self,
        volume: &Volume,
        snap_uuid: &str,
        enable_fs_quiesce: bool,
    ) -> Result<CreateSnapshotResponse, Error> {
        let mut map = HashMap::new();
        if enable_fs_quiesce {
            map.insert("quiesceFs".to_string(), "freeze".to_string());
        } else {
            map.insert("quiesceFs".to_string(), "none".to_string());
        }
        let request = rpc::csi::CreateSnapshotRequest {
            source_volume_id: volume.spec.uuid.to_string(),
            name: snap_uuid.to_string(),
            secrets: Default::default(),
            parameters: map,
        };
        let response = self.csi().create_snapshot(request).await?;
        Ok(response.into_inner())
    }

    /// Delete the given snapshot.
    pub async fn delete_snapshot(
        &mut self,
        snap_uuid: &str,
    ) -> Result<rpc::csi::DeleteSnapshotResponse, Error> {
        let request = rpc::csi::DeleteSnapshotRequest {
            snapshot_id: snap_uuid.to_string(),
            secrets: Default::default(),
        };
        let response = self.csi().delete_snapshot(request).await?;
        Ok(response.into_inner())
    }

    /// Controller Publish the given fs volume.
    pub async fn controller_publish_volume_fs(
        &mut self,
        volume: &Volume,
        fs_type: &str,
        node_id: &str,
    ) -> Result<rpc::csi::ControllerPublishVolumeResponse, Error> {
        let request = rpc::csi::ControllerPublishVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            volume_capability: Some(rpc::csi::VolumeCapability {
                access_mode: Some(rpc::csi::volume_capability::AccessMode {
                    mode: rpc::csi::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
                }),
                access_type: Some(rpc::csi::volume_capability::AccessType::Mount(
                    rpc::csi::volume_capability::MountVolume {
                        fs_type: fs_type.to_string(),
                        mount_flags: vec![],
                        volume_mount_group: "".to_string(),
                    },
                )),
            }),
            readonly: false,
            secrets: Default::default(),
            volume_context: Default::default(),
            node_id: node_id.to_string(),
        };
        let response = self.csi().controller_publish_volume(request).await?;
        Ok(response.into_inner())
    }

    /// Controller Publish the given volume.
    pub async fn controller_publish_volume(
        &mut self,
        volume: &Volume,
        node_id: &str,
    ) -> Result<rpc::csi::ControllerPublishVolumeResponse, Error> {
        let request = rpc::csi::ControllerPublishVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            volume_capability: Some(rpc::csi::VolumeCapability {
                access_mode: Some(rpc::csi::volume_capability::AccessMode {
                    mode: rpc::csi::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
                }),
                access_type: Some(rpc::csi::volume_capability::AccessType::Block(
                    rpc::csi::volume_capability::BlockVolume {},
                )),
            }),
            readonly: false,
            secrets: Default::default(),
            volume_context: Default::default(),
            node_id: node_id.to_string(),
        };
        let response = self.csi().controller_publish_volume(request).await?;
        Ok(response.into_inner())
    }

    /// Controller Unpublish the given volume.
    pub async fn controller_unpublish_volume(
        &mut self,
        volume: &Volume,
        node_id: &str,
    ) -> Result<rpc::csi::ControllerUnpublishVolumeResponse, Error> {
        let request = rpc::csi::ControllerUnpublishVolumeRequest {
            volume_id: volume.spec.uuid.to_string(),
            node_id: node_id.to_string(),
            secrets: Default::default(),
        };
        let response = self.csi().controller_unpublish_volume(request).await?;
        Ok(response.into_inner())
    }
}
