//! The Core Agent.
//! todo: document.
/// The app node related operations.
pub(crate) mod app_node;
/// The controller logic for all resources.
pub(crate) mod controller;
/// The nexus related operations.
pub(crate) mod nexus;
/// The node related operations.
pub(crate) mod node;
/// The pool related operations.
pub(crate) mod pool;
/// The registry which contains all the resources.
pub(crate) mod registry;
#[cfg(test)]
#[path = "tests/store_concurrency.rs"]
mod store_concurrency;
/// The volume related operations.
pub(crate) mod volume;
/// The watch related operations.
pub(crate) mod watch;

use clap::Parser;
use controller::registry::NumRebuilds;
use std::{net::SocketAddr, num::ParseIntError};
use utils::{version_info_string, DEFAULT_GRPC_SERVER_ADDR, ETCD_MAX_PAGE_LIMIT};

use stor_port::HostAccessControl;
use utils::tracing_telemetry::{trace::TracerProvider, FmtLayer, FmtStyle, KeyValue};

/// The Cli arguments for this binary.
#[derive(Debug, Parser)]
#[structopt(name = utils::package_description!(), version = version_info_string!())]
pub(crate) struct CliArgs {
    /// The period at which the registry updates its cache of all
    /// resources from all nodes.
    #[clap(long, short, default_value = utils::CACHE_POLL_PERIOD)]
    pub(crate) cache_period: humantime::Duration,

    /// The period at which the reconcile loop checks for new work.
    #[clap(long, default_value = "30s")]
    pub(crate) reconcile_idle_period: humantime::Duration,

    /// The period at which the reconcile loop attempts to do work.
    #[clap(long, default_value = "10s")]
    pub(crate) reconcile_period: humantime::Duration,

    /// The garbage collectors run once every this many reconcile periods.
    #[clap(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..))]
    pub(crate) gc_period_multiplier: u32,

    /// The duration for which the reconciler waits for the replica to
    /// be healthy again before attempting to online the faulted child.
    #[clap(long)]
    pub(crate) faulted_child_wait_period: Option<humantime::Duration>,

    /// Enable the OfflineRebuildReconciler, which detects unpublished
    /// volumes with degraded replicas and rebuilds them automatically.
    /// Disabled by default; opt in once the feature is fully tested.
    #[clap(long, env = "OFFLINE_REBUILD_ENABLED")]
    pub(crate) offline_rebuild_enabled: bool,

    /// Grace period before initiating an offline rebuild for a degraded
    /// unpublished volume. Prevents unnecessary rebuilds when a node is
    /// temporarily unavailable.
    #[clap(long, env = "OFFLINE_REBUILD_GRACE_PERIOD", default_value = "10m")]
    pub(crate) offline_rebuild_grace_period: humantime::Duration,

    /// The maximum number of offline rebuilds permitted at any given time,
    /// counted in rebuild jobs like `max_rebuilds` rather than in nexuses.
    /// These also count towards `max_rebuilds`, so setting this lower than
    /// `max_rebuilds` reserves the remainder for volumes which are published
    /// and serving I/O. If `None` only `max_rebuilds` applies.
    #[clap(long, env = "MAX_OFFLINE_REBUILDS")]
    pub(crate) max_offline_rebuilds: Option<NumRebuilds>,

    /// When the pool creation gRPC times out, the actual call in the io-engine
    /// may still progress.
    /// We wait up to this period before considering the operation a failure and
    /// GC'ing the pool.
    #[clap(long, default_value = "15m")]
    pub(crate) pool_async_creat_tmo: humantime::Duration,

    /// Disable partial rebuild for volume targets.
    #[clap(long, env = "DISABLE_PARTIAL_REBUILD")]
    pub(crate) disable_partial_rebuild: bool,

    /// Disable the access control which is used to gate access to the replicas and nexuses,
    /// namely the reservations and allow hosts.
    #[clap(long, env = "DISABLE_TARGET_ACC")]
    pub(crate) disable_target_acc: bool,

    /// Deadline for the io-engine instance keep alive registration.
    #[clap(long, short, default_value = "10s")]
    pub(crate) deadline: humantime::Duration,

    /// The Persistent Store URLs to connect to.
    /// (supports the http/https schema)
    #[clap(long, short, default_value = "http://localhost:2379")]
    pub(crate) store: String,

    /// The timeout for store operations.
    #[clap(long, default_value = utils::STORE_OP_TIMEOUT)]
    pub(crate) store_timeout: humantime::Duration,

    /// Maximum number of concurrent store operations. Set to 1 to serialize them.
    /// Higher limits allow writes to the same key to complete out of order.
    #[clap(
        long,
        env,
        default_value_t = 1,
        // Tokio's RwLock::with_max_readers accepts at most u32::MAX >> 3 readers.
        value_parser = clap::value_parser!(u32).range(1..=i64::from(u32::MAX >> 3))
    )]
    max_concurrent_store_ops: u32,

    /// The lease lock ttl for the persistent store after which we'll lose the exclusive access.
    #[clap(long, default_value = utils::STORE_LEASE_LOCK_TTL)]
    pub(crate) store_lease_ttl: humantime::Duration,

    /// The timeout for every node connection (gRPC).
    #[clap(long, default_value = utils::DEFAULT_CONN_TIMEOUT)]
    pub(crate) connect_timeout: humantime::Duration,

    /// The default timeout for node request timeouts (gRPC).
    #[clap(long, short, default_value = utils::DEFAULT_REQ_TIMEOUT)]
    pub(crate) request_timeout: humantime::Duration,

    /// The maximum number of concurrent create volume requests.
    #[clap(long, default_value = "10")]
    create_volume_limit: usize,

    /// Control hosts access control via their NQN's.
    #[clap(long, use_value_delimiter = true, default_value = utils::DEFAULT_HOST_ACCESS_CONTROL)]
    pub(crate) hosts_acl: Vec<HostAccessControl>,

    /// Add process service tags to the traces.
    #[clap(short, long, env = "TRACING_TAGS", value_delimiter=',', value_parser = utils::tracing_telemetry::parse_key_value)]
    tracing_tags: Vec<KeyValue>,

    /// Don't use minimum timeouts for specific requests.
    #[clap(long)]
    no_min_timeouts: bool,
    /// Trace rest requests to the Jaeger endpoint agent.
    #[clap(long, short)]
    jaeger: Option<String>,
    /// The GRPC Server URLs to connect to.
    /// (supports the http/https schema)
    #[clap(long, short, default_value = DEFAULT_GRPC_SERVER_ADDR)]
    pub(crate) grpc_server_addr: SocketAddr,
    /// Path to the TLS server certificate chain for the Core gRPC server.
    #[clap(long = "grpc-tls-cert-file", requires = "grpc_tls_key_file")]
    grpc_tls_cert_file: Option<std::path::PathBuf>,
    /// Path to the TLS server private key for the Core gRPC server.
    #[clap(long = "grpc-tls-key-file", requires = "grpc_tls_cert_file")]
    grpc_tls_key_file: Option<std::path::PathBuf>,
    /// Path to the CA bundle used to authenticate Core gRPC clients.
    #[clap(long = "grpc-tls-ca-file")]
    grpc_tls_ca_file: Option<std::path::PathBuf>,
    /// Auto-generate an ephemeral self-signed certificate for the Core gRPC server.
    #[clap(long = "grpc-auto-tls", conflicts_with_all = ["grpc_tls_cert_file", "grpc_tls_key_file", "grpc_tls_ca_file"])]
    grpc_auto_tls: bool,
    /// Enforce TLS on the Core gRPC server by rejecting plaintext clients. {n}
    /// By default the server also accepts plaintext connections on the same port, which allows
    /// legacy io-engines to keep registering during a rolling upgrade. {n}
    /// Enable this once every io-engine speaks TLS to fully enforce encrypted transport, as
    /// required by some compliance and security frameworks. {n}
    /// Requires TLS to be configured (`--grpc-auto-tls` or the
    /// `--grpc-tls-cert-file`/`--grpc-tls-key-file` pair).
    #[clap(long, env)]
    grpc_enforce_tls: bool,
    /// The maximum number of system-wide rebuilds permitted at any given time.
    /// If `None` do not limit the number of rebuilds.
    #[clap(long)]
    max_rebuilds: Option<NumRebuilds>,

    #[clap(flatten)]
    thin_args: ThinArgs,

    /// Events message-bus endpoint url.
    #[clap(long, short)]
    events_url: Option<url::Url>,

    /// Replication factor for the events jetstream.
    #[clap(long)]
    events_replicas: Option<usize>,

    /// Disable the HA/Failover feature.
    /// This is useful when the frontend nodes do not support the NVMe ANA feature.
    #[clap(long, env = "HA_DISABLED")]
    pub(crate) disable_ha: bool,

    /// Etcd Pagination Limit.
    #[clap(long, default_value = ETCD_MAX_PAGE_LIMIT)]
    pub(crate) etcd_page_limit: u32,

    /// Formatting style to be used while logging.
    #[clap(default_value = FmtStyle::Pretty.as_ref(), short, long)]
    fmt_style: FmtStyle,

    /// Use ANSI colors for the logs.
    #[clap(long, default_value_t = true, action = clap::ArgAction::Set)]
    ansi_colors: bool,

    /// Disable volume health reporting which uses pstor watchers.
    #[clap(long)]
    no_volume_health: bool,

    /// Allow pools to be created using non persistent devlinks.
    #[clap(long)]
    allow_non_persistent_devlink: bool,

    /// Prefer to use encrypted pools for volume replicas if the this is set in addition to
    /// encryption on volume spec. Applicable if the volume was initially provisioned via
    /// a non-encryption storage class.
    #[clap(long)]
    encrypted_pools_soft_scheduling: bool,

    /// Blobstore cluster size(in bytes) required for pool creation. This is
    /// not configurable per-pool here. However, the create pool request can be used
    /// to configure cluster size per-pool.
    #[clap(long)]
    pool_cluster_size: Option<u32>,

    /// Allow any hostnqn access with single node access.
    /// This is to be used for testing only.
    #[clap(long)]
    deprecated_access_mode: bool,

    /// Running in simulation mode.
    #[clap(long, env = "SIMULATION", requires = "bundle")]
    simulation: bool,

    /// Simulation bundle location.
    #[clap(long = "sim-bundle", env = "SIM_BUNDLE")]
    bundle: Option<std::path::PathBuf>,

    /// Disable most start-time reconcilers (other than the pstor cleanup).
    #[clap(long = "sim-no-start", env = "SIM_NO_START_EVENT")]
    no_start: bool,

    /// Crypto options.
    #[clap(flatten)]
    crypto: utils::CryptoArgs,

    /// Maximum number of concurrent pool drain. {n} If the number of pools
    /// in the Draining state matches this value then newer drain requests stay in
    /// a `Queued` state. {n} Pools are enqueued to the `Draining` state in FIFO order,
    /// sorted by drain reqeusted timestamp.
    #[clap(long, default_value_t = 3)]
    max_concurrent_pool_drain: u16,

    /// Number of replicas can be moved concurrently from a pool during drain process.
    #[clap(long, default_value_t = 2)]
    pool_replica_move_limit: u32,
}
impl CliArgs {
    fn args() -> Self {
        CliArgs::parse()
    }

    fn grpc_tls(&self) -> anyhow::Result<Option<grpc::tls::TlsConfig>> {
        match (&self.grpc_tls_cert_file, &self.grpc_tls_key_file) {
            (None, None) => Ok(None),
            (Some(certificate), Some(private_key)) => Ok(Some(grpc::tls::TlsConfig::new(
                self.grpc_tls_ca_file.clone(),
                Some(certificate.clone()),
                Some(private_key.clone()),
            )?)),
            _ => unreachable!("clap requires the gRPC TLS certificate and private key together"),
        }
    }
}

/// Cluster wide thin provisioning parameters.
#[derive(Debug, clap::Parser, Clone)]
pub(crate) struct ThinArgs {
    /// The allowed pool commitment limit when dealing with thin provisioned volumes.
    /// Example: If the commitment is 250 and the pool is 10GiB we can overcommit the pool
    /// up to 25GiB (create 2 10GiB and 1 5GiB volume) but no further.
    #[clap(long, env = "POOL_COMMITMENT_%", value_parser = value_parse_percent, default_value = "250%")]
    pool_commitment: u64,
    /// When creating replicas for an existing volume, each replica pool must have at least
    /// this much free space percentage of the volume size.
    /// Example: if this value is 40, the pool has 40GiB free, then the max volume size allowed
    /// to be created on the pool is 100GiB.
    #[clap(long, env = "VOLUME_COMMITMENT_%", value_parser = value_parse_percent, default_value = "40%")]
    volume_commitment: u64,
    /// When creating snapshots for an existing volume, each replica pool must have at least
    /// this much free space percentage of the volume size.
    /// Example: if this value is 40, the pool has 40GiB free, then the max volume size allowed
    /// to be snapped on the pool is 100GiB.
    #[clap(long, env = "SNAPSHOT_COMMITMENT_%", value_parser = value_parse_percent, default_value = "40%")]
    snapshot_commitment: u64,
    /// Same as the `volume_commitment` argument, but applicable only when creating replicas for
    /// a new volume.
    #[clap(long, env = "VOLUME_COMMITMENT_%_INITIAL", value_parser = value_parse_percent, default_value = "40%")]
    volume_commitment_initial: u64,
}

/// Simulation related arguments.
#[derive(Debug)]
pub struct SimArgs {
    /// Simulation bundle location.
    bundle: std::path::PathBuf,
    /// Disable most start-time reconcilers (other than the pstor cleanup).
    no_start_event: bool,
}
impl TryFrom<&CliArgs> for Option<SimArgs> {
    type Error = anyhow::Error;

    fn try_from(value: &CliArgs) -> Result<Self, Self::Error> {
        if !value.simulation {
            return Ok(None);
        }
        let Some(bundle) = value.bundle.clone() else {
            return Err(anyhow::anyhow!("Specify --sim-bundle"));
        };
        anyhow::ensure!(bundle.is_dir(), "Simulation Bundle must be extracted");
        Ok(Some(SimArgs {
            bundle,
            no_start_event: value.no_start,
        }))
    }
}

fn value_parse_percent(value: &str) -> Result<u64, ParseIntError> {
    value.replace('%', "").parse()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli_args = CliArgs::args();
    cli_args.crypto.init()?;
    utils::print_package_info!();
    println!("Using options: {cli_args:?}");
    utils::tracing_telemetry::TracingTelemetry::builder()
        .with_writer(FmtLayer::Stdout)
        .with_style(cli_args.fmt_style)
        .with_colours(cli_args.ansi_colors)
        .with_jaeger(cli_args.jaeger.clone())
        .with_events(cli_args.events_url.clone(), cli_args.events_replicas)
        .with_tracing_tags(cli_args.tracing_tags.clone())
        .init("agent-core");
    server(cli_args).await
}

/// Open the store and initialise the registry from the core configuration.
async fn new_registry(
    cli_args: CliArgs,
    grpc_tls: grpc::tls::IoEngineTls,
) -> anyhow::Result<controller::registry::Registry> {
    stor_port::platform::init_cluster_info_or_panic().await;
    // Offline rebuilds are also bound by `max_rebuilds`, so an offline cap at or
    // above it never binds and the reservation it was set up to make doesn't
    // happen. Harmless, but silently not what the operator asked for.
    if let (Some(offline), Some(total)) = (cli_args.max_offline_rebuilds, cli_args.max_rebuilds) {
        if offline >= total {
            tracing::warn!(
                max_offline_rebuilds = offline,
                max_rebuilds = total,
                "max-offline-rebuilds is not below max-rebuilds, so it reserves \
                no capacity for published volumes"
            );
        }
    }
    let sim_args: Option<SimArgs> = (&cli_args).try_into()?;
    let registry = controller::registry::Registry::new(
        cli_args.cache_period.into(),
        cli_args.store,
        cli_args.store_timeout.into(),
        cli_args.max_concurrent_store_ops,
        cli_args.store_lease_ttl.into(),
        cli_args.reconcile_period.into(),
        cli_args.reconcile_idle_period.into(),
        cli_args.gc_period_multiplier,
        cli_args.faulted_child_wait_period.map(|t| t.into()),
        cli_args.pool_async_creat_tmo.into(),
        cli_args.disable_partial_rebuild,
        cli_args.disable_target_acc,
        cli_args.max_rebuilds,
        cli_args.create_volume_limit,
        if cli_args.hosts_acl.contains(&HostAccessControl::None) {
            vec![]
        } else {
            cli_args.hosts_acl
        },
        cli_args.thin_args,
        cli_args.disable_ha,
        cli_args.etcd_page_limit as i64,
        cli_args.no_volume_health,
        cli_args.allow_non_persistent_devlink,
        cli_args.encrypted_pools_soft_scheduling,
        cli_args.pool_cluster_size,
        cli_args.deprecated_access_mode,
        sim_args,
        cli_args.offline_rebuild_enabled,
        cli_args.offline_rebuild_grace_period.into(),
        cli_args.max_offline_rebuilds,
        cli_args.max_concurrent_pool_drain,
        grpc_tls,
        cli_args.pool_replica_move_limit,
    )
    .await?;
    Ok(registry)
}

async fn server(cli_args: CliArgs) -> anyhow::Result<()> {
    let grpc_tls = cli_args.grpc_tls()?;
    let grpc_auto_tls = cli_args.grpc_auto_tls;
    let grpc_tls_enforced = cli_args.grpc_enforce_tls;
    let grpc_server_addr = cli_args.grpc_server_addr;
    let io_engine_tls = grpc::tls::IoEngineTls::new(grpc_tls.clone(), grpc_tls_enforced);
    let registry = new_registry(cli_args, io_engine_tls).await?;

    let service = agents::Service::builder()
        .with_shared_state(
            utils::tracing_telemetry::global::tracer_provider().tracer_with_scope(
                opentelemetry::InstrumentationScope::builder("core-agent")
                    .with_version(env!("CARGO_PKG_VERSION"))
                    .build(),
            ),
        )
        .with_shared_state(registry.clone())
        .with_shared_state(grpc_server_addr)
        .configure_async(node::configure)
        .await
        .configure(pool::configure)
        .configure(nexus::configure)
        .configure(volume::configure)
        .configure(watch::configure)
        .configure(registry::configure)
        .configure(app_node::configure);

    registry.start().await;
    let result = run_grpc_server(
        service,
        grpc_server_addr,
        grpc_auto_tls,
        grpc_tls,
        grpc_tls_enforced,
    )
    .await;
    registry.stop().await;
    utils::tracing_telemetry::flush_traces();
    result?;
    Ok(())
}

async fn run_grpc_server(
    service: agents::Service,
    socket: SocketAddr,
    auto_tls: bool,
    tls: Option<grpc::tls::TlsConfig>,
    tls_enforced: bool,
) -> Result<(), agents::ServiceError> {
    // Core sits at a mixed-version boundary: io-engines register here and may still be plaintext
    // during a rolling upgrade, so by default its listener sniffs and accepts both transports.
    // When TLS is enforced the listener rejects plaintext clients, fully enforcing encrypted
    // transport for compliance and security frameworks once every io-engine speaks TLS.
    let sniff = !tls_enforced;
    match (auto_tls, tls) {
        (true, None) => service.run_auto_tls_err(socket, sniff).await,
        (true, Some(_)) => unreachable!("clap prevents combining gRPC TLS files and auto TLS"),
        (false, Some(tls)) => service.run_tls_err(socket, tls, sniff).await,
        (false, None) if tls_enforced => Err(agents::ServiceError::GrpcTlsNotConfigured),
        (false, None) => service.run_err(socket).await,
    }
}
