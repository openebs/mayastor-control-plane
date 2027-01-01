pub mod infra;

use infra::*;

use clap::{builder::TypedValueParser, Parser};
use composer::Builder;
use rpc::io_engine::IoEngineApiVersion;
use std::{collections::HashMap, convert::TryInto, fmt::Write, str::FromStr, time::Duration};
pub(crate) use utils::tracing_telemetry::KeyValue;

const TEST_LABEL_PREFIX: &str = "io.composer.test";
/// The network shared by the clusters which run on slots.
pub const SLOTS_NETWORK: &str = "clusters";
/// How many cores are set aside for each of the clusters which run on slots.
const SLOT_CORES: u32 = 4;

/// How many slots have their own cores on this system.
pub fn max_slots() -> u32 {
    let cpus = std::thread::available_parallelism().map_or(1, |cpus| cpus.get() as u32);
    1.max(cpus / SLOT_CORES)
}

/// docker network label:
/// $prefix.name = $name
const DEFAULT_CLUSTER_LABEL: &str = ".cluster";

/// How long a start with `--dr` and no `--wait-timeout` waits for the cluster. `--dr`'s
/// help names it.
pub const DR_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Parser)]
#[clap(about = "Stop and delete all components")]
pub struct StopOptions {
    /// Label for the cluster
    /// In the form of "prefix.name"
    #[clap(short, long, default_value = DEFAULT_CLUSTER_LABEL)]
    pub cluster_label: ClusterLabel,

    /// Stop the cluster which was started with this slot, leaving those on other slots alone.
    #[clap(long, conflicts_with = "cluster_label")]
    pub cluster_slot: Option<u32>,
}

#[derive(Debug, Default, Parser)]
#[clap(about = "List all running components")]
pub struct ListOptions {
    /// Simple list without using the docker executable
    #[clap(short, long)]
    pub no_docker: bool,

    /// Format the docker output
    #[clap(short, long, conflicts_with = "no_docker")]
    pub format: Option<String>,

    /// Label for the cluster
    #[clap(short, long, default_value = DEFAULT_CLUSTER_LABEL)]
    pub cluster_label: ClusterLabel,

    /// List the cluster which was started with this slot.
    /// Use with --no-docker to show the ip of each container.
    #[clap(long, conflicts_with = "cluster_label")]
    pub cluster_slot: Option<u32>,
}

/// The name of the cluster which runs on the given slot.
fn slot_cluster_name(slot: u32) -> String {
    format!("c{}", slot + 1)
}

/// Lock the setup of the network which is shared by all slots, until dropped, as it may be
/// created or removed by more than one deployer at the same time.
fn lock_slots_network() -> Result<std::fs::File, Error> {
    let file = std::fs::File::create(format!("{}/{SLOTS_NETWORK}.lock", host_tmp()?))?;
    file.lock()?;
    Ok(file)
}

/// Setup the composer for the cluster which runs on the given slot, if any.
fn configure_slot(slot: Option<u32>, cfg: Builder) -> Result<Builder, Error> {
    let Some(slot) = slot else {
        return Ok(cfg);
    };
    let name = slot_cluster_name(slot);
    Ok(cfg
        .name(&name)
        .with_shared_network(SLOTS_NETWORK, &format!("10.1.{slot}.0/24"))?
        .with_container_prefix(&format!("{name}_"))
        .with_publish_ports(slot == 0))
}

/// Label for a cluster: $filter.name = $name
#[derive(Default, Clone)]
pub struct ClusterLabel {
    prefix: String,
    name: String,
}

/// Cluster Uid
pub type ClusterUid = String;

/// default enabled agents
pub fn default_agents() -> &'static str {
    "Core"
}

#[derive(Debug, Clone, Parser)]
#[clap(about = "Create and start all components")]
pub struct StartOptions {
    /// Use the following Control Plane Agents
    /// Specify one agent at a time or as a list.
    /// ( "" for no agents ).
    /// todo: specify start arguments, eg: Node="-v".
    #[clap(
        short,
        long,
        default_value = default_agents(),
        value_parser = clap::builder::PossibleValuesParser::new(ControlPlaneAgent::variants()).map(|s| s.parse::<ControlPlaneAgent>().unwrap()),
        value_delimiter = ','
    )]
    pub agents: Vec<ControlPlaneAgent>,

    /// Kubernetes Config file if using operators.
    /// [default: "~/.kube/config"]
    #[clap(long)]
    pub kube_config: Option<String>,

    /// Use a base image for the binary components (eg: alpine:latest).
    #[clap(long, env = "BASE_IMAGE")]
    pub base_image: Option<String>,

    /// Use the jaegertracing service.
    #[clap(short, long)]
    pub jaeger: bool,

    /// Use an external jaegertracing collector.
    #[clap(long, env = "EXTERNAL_JAEGER")]
    pub external_jaeger: Option<String>,

    /// Use the RustFS S3-compatible object store.
    ///
    /// Brings up a single-node, ephemeral store on the host port named by
    /// `infra::s3::S3_HOST_PORT`, with the bucket and credentials the checked-in
    /// `RC_HOST_local` in `nix/shells/test.nix` names, so `rc` reaches it with no flags.
    #[clap(long)]
    pub rustfs: bool,

    /// Run disaster recovery: the dr agent, and a store for it to work through.
    ///
    /// A relationship is mediated entirely by the store, so the agent without one is a
    /// cluster that cannot do anything.
    ///
    /// Implies `--wait-timeout 5s` when none is given: the store's bucket is created by
    /// waiting on the store, so a start that does not wait leaves it without one.
    #[clap(long)]
    pub dr: bool,

    /// A host directory of named store credentials, mounted where the dr agent is told to
    /// find them: one directory per name, as a mounted secret lays them out.
    #[clap(long, requires = "dr")]
    pub dr_s3_credentials_dir: Option<std::path::PathBuf>,

    /// Use the elasticsearch service.
    #[clap(short, long)]
    pub elastic: bool,

    /// Use the kibana service.
    /// Note: the index pattern is only created when used in conjunction with `wait_timeout`.
    #[clap(short, long)]
    pub kibana: bool,

    /// Disable the REST Server.
    #[clap(long)]
    pub no_rest: bool,

    /// Disable gRPC TLS.
    #[clap(long)]
    pub no_grpc_tls: bool,

    /// Enforce gRPC TLS on the core server by rejecting plaintext clients.
    /// Has no effect when gRPC TLS is disabled.
    #[clap(long, conflicts_with = "no_grpc_tls")]
    pub grpc_enforce_tls: bool,

    /// Use file-backed mutual TLS (mTLS) for gRPC between the core agent and the io-engines,
    /// rather than auto-TLS: a throwaway CA and per-component certificates are generated into
    /// the workspace tmp folder and mounted into the containers.
    /// Note: only the core agent and the io-engines are provisioned with certificates, so other
    /// components which talk to the core agent (rest, csi, ha, ...) are not supported with it.
    #[clap(long, conflicts_with = "no_grpc_tls")]
    pub grpc_mtls: bool,

    /// Configure the regular (non-idle) io-engines to not use gRPC TLS (serve plaintext), even
    /// when gRPC TLS is enabled. The idle io-engines keep TLS, simulating a plaintext -> TLS
    /// rollout where a new TLS io-engine takes over from an old plaintext one.
    #[clap(long, conflicts_with = "no_grpc_tls")]
    pub io_engine_no_grpc_tls: bool,

    /// Don't run the components in FIPS mode.
    #[clap(long)]
    pub no_fips: bool,

    /// Enable the CSI Controller plugin.
    #[clap(long)]
    pub csi_controller: bool,

    /// Enable the CSI Node plugin.
    #[clap(long)]
    pub csi_node: bool,

    /// Enable the rest client in the csi-node plugin.
    #[clap(long, requires = "csi_node")]
    pub csi_node_rest: bool,

    /// Use `N` csi-node instances
    #[clap(long, requires = "csi_node")]
    pub app_nodes: Option<u32>,

    /// Deploy a nix-vm running both csi-node-2 and agent-ha-node-2.
    #[clap(long)]
    pub rwx_vm: bool,

    /// Run csi-node instances on io-engine nodes.
    #[clap(short, long, requires = "csi_node")]
    pub local_nodes: bool,

    /// Rest Path to JSON Web KEY file used for authenticating REST requests.
    /// Otherwise, no authentication is used
    #[clap(long, conflicts_with = "no_rest")]
    pub rest_jwk: Option<String>,

    /// Restrict HTTP to the liveness/ready probes.
    #[clap(long, env = "HTTP_PROBES")]
    pub http_restrict: bool,

    /// Set the rest-to-core health probe frequency on the rest.
    #[arg(long)]
    pub rest_core_health_freq: Option<String>,

    /// Use the following image pull policy when creating containers from images.
    #[clap(long, default_value = "ifnotpresent")]
    pub image_pull_policy: composer::ImagePullPolicy,

    /// Use `N` io_engine instances.
    /// Note: the io_engine containers have the host's /tmp directory mapped into the container
    /// as /host/tmp. This is useful to create pool's from file images.
    #[clap(short, long, default_value = "1")]
    pub io_engines: u32,

    /// Use `N` idle io_engine instances, to replace `N` `io_engines`, in order!
    /// These can be used to replace the `io_engines` which can be useful to simulate upgrades
    /// for example.
    /// # Warnings:
    /// These engines share a lot of configuration with the regular `io_engines` (as intended),
    /// and as such please ensure these are not active at the same time as its corresponding
    /// `io_engine` container.
    #[clap(long, default_value = "0")]
    pub idle_io_engines: u32,

    /// Use the following docker image for the io_engine instances.
    #[clap(long, env = "IO_ENGINE_IMAGE", default_value = utils::io_engine_image())]
    pub io_engine_image: String,

    /// Use the following docker image for the fio_spdk instances.
    #[clap(long, env = "FIO_SPDK_IMAGE", default_value = utils::fio_spdk_image())]
    pub fio_spdk_image: String,

    /// Use the following docker image for the io_engine instances.
    /// This is used for upgrade tests, where this is the older version.
    #[clap(long, env = "PREV_IO_ENGINE_IMAGE")]
    pub prev_io_engine_image: Option<String>,

    /// Use the following runnable binary for the io_engine instances.
    #[clap(long, env = "IO_ENGINE_BIN", conflicts_with = "io_engine_image")]
    pub io_engine_bin: Option<String>,

    /// Use the following runnable binary for the previous io_engine instances.
    /// This is used for upgrade tests, where this is the older version.
    #[clap(
        long,
        env = "PREV_IO_ENGINE_BIN",
        conflicts_with = "prev_io_engine_image"
    )]
    pub prev_io_engine_bin: Option<String>,

    /// Add host block devices to the io_engine containers as a docker bind mount
    /// A raw block device: --io_engine-devices /dev/sda /dev/sdb
    /// An lvm volume group: --io_engine-devices /dev/sdavg
    /// Note: the io_engine containers will run as `privileged`!
    #[clap(long)]
    pub io_engine_devices: Vec<String>,

    /// Run each io_engine on separate cores.
    #[clap(long)]
    pub io_engine_isolate: bool,

    /// Run each io_engine in interrupt mode.
    #[clap(long)]
    pub io_engine_interrupt: bool,

    /// Run each io_engine in delay mode.
    #[clap(long, conflicts_with_all = &["io_engine_interrupt"])]
    pub io_engine_delay: bool,

    /// Run each io_engine with these many cores.
    /// A value of 0 means we'll rely on the default value set by the io-engine.
    #[clap(long, default_value = "0")]
    pub io_engine_cores: u32,

    /// Add the following environment variables to the io_engine containers.
    #[clap(long, env = "IO_ENGINE_ENV", value_delimiter=',', value_parser = utils::tracing_telemetry::parse_key_value)]
    pub io_engine_env: Option<Vec<KeyValue>>,

    /// The gRPC api versions to be passed to the io-engine.
    #[clap(
        long,
        env = "IO_ENGINE_API_VERSIONS",
        value_delimiter = ',',
        default_value = "v1"
    )]
    io_engine_api_versions: Vec<IoEngineApiVersion>,

    /// Don't configure the persistent store with the io-engine.
    #[clap(long)]
    io_engine_no_pstor: bool,

    /// Set the developer delayed env flag of the io_engine reactor.
    #[clap(short, long)]
    pub developer_delayed: bool,

    /// Add the following environment variables to the agent containers.
    #[clap(long, env = "AGENTS_ENV", value_delimiter=',', value_parser = utils::tracing_telemetry::parse_key_value)]
    pub agents_env: Option<Vec<KeyValue>>,

    /// Add the following environment variables to the rest container.
    #[clap(long, env = "REST_ENV", value_delimiter=',', value_parser = utils::tracing_telemetry::parse_key_value)]
    pub rest_env: Option<Vec<KeyValue>>,

    /// Cargo Build each component before deploying.
    #[clap(short, long)]
    pub build: bool,

    /// Cargo Build the workspace before deploying.
    #[clap(long)]
    pub build_all: bool,

    /// Use a dns resolver for the cluster: defreitas/dns-proxy-server.
    /// Note this messes with your /etc/resolv.conf so use at your own risk.
    #[clap(long)]
    pub dns: bool,

    /// Show information from the cluster after creation.
    #[clap(short, long)]
    pub show_info: bool,

    /// Name of the cluster - currently only one allowed at a time.
    /// Note: Does not quite work as intended, as we haven't figured out how to bridge between
    /// different networks.
    #[clap(short, long, default_value = DEFAULT_CLUSTER_LABEL)]
    pub cluster_label: ClusterLabel,

    /// Run the cluster on a slot, starting from 0, so it can run at the same time as the clusters
    /// on other slots, but not with one which was started without a slot.
    /// The containers of slot 0 are prefixed by c1_, those of slot 1 by c2_, and so on.
    /// Only the ports of slot 0 are published on the host. The containers of the other slots are
    /// reached through their own ip: see list --no-docker.
    #[clap(long, conflicts_with = "cluster_label")]
    pub(crate) cluster_slot: Option<u32>,

    /// Uid of the cluster.
    /// By default the agents will determine this value themselves.
    #[clap(long)]
    pub cluster_uid: Option<ClusterUid>,

    /// Namespace of the cluster.
    /// By default the agents will determine this value themselves.
    #[clap(long)]
    pub cluster_ns: Option<String>,

    /// Disable the etcd service.
    #[clap(long)]
    pub no_etcd: bool,

    /// Make the etcd service data persistent across etcd restarts.
    /// The object store, when enabled, keeps its data on the host the same way.
    #[clap(long)]
    pub persistent_etcd: bool,

    /// The period at which the registry updates its cache of all
    /// resources from all nodes.
    #[clap(long)]
    pub cache_period: Option<humantime::Duration>,

    /// Override the node's deadline for the Core Agent.
    #[clap(long)]
    pub node_deadline: Option<humantime::Duration>,

    /// Override the base request timeout for GRPC requests.
    #[clap(long)]
    pub request_timeout: Option<humantime::Duration>,

    /// Override the node's connection timeout.
    #[clap(long)]
    pub node_conn_timeout: Option<humantime::Duration>,

    /// If set, configures the agent-ha-cluster fast requeue period to this duration.
    #[clap(long)]
    cluster_fast_requeue: Option<humantime::Duration>,

    /// Don't use minimum timeouts for specific requests.
    #[clap(long)]
    no_min_timeouts: bool,

    /// Override the core agent's store operation timeout.
    #[clap(long)]
    pub store_timeout: Option<humantime::Duration>,

    /// Override the core agent's lease lock ttl for the persistent store after which it'll loose
    /// the exclusive access to the store.
    #[clap(long)]
    pub store_lease_ttl: Option<humantime::Duration>,

    /// Override the core agent's reconcile period.
    #[clap(long)]
    pub reconcile_period: Option<humantime::Duration>,

    /// Override the core agent's reconcile idle period.
    #[clap(long)]
    pub reconcile_idle_period: Option<humantime::Duration>,

    /// Override the core agent's garbage collection period multiplier, ie: the garbage
    /// collectors run once every this many reconcile periods.
    #[clap(long)]
    pub gc_period_multiplier: Option<u32>,

    /// Override the core agent's rebuild policy timed-wait setting.
    #[clap(long)]
    pub faulted_child_wait_period: Option<humantime::Duration>,

    /// Override the opentel max exporter batch size.
    #[clap(long, env = "OTEL_BSP_MAX_EXPORT_BATCH_SIZE")]
    pub otel_max_batch_size: Option<String>,

    /// Amount of time to wait for all containers to start.
    #[clap(short, long)]
    pub wait_timeout: Option<humantime::Duration>,

    /// Don't stop/remove existing containers on the same cluster
    /// Allows us to start "different" stacks independently, eg:
    /// > deployer start -ejk -s -a "" --no-rest --no-etcd -m 0
    /// > deployer start -s -m 2
    #[clap(short, long)]
    pub reuse_cluster: bool,

    /// Add process service tags to the traces.
    #[clap(short, long, env = "TRACING_TAGS", value_delimiter=',', value_parser = utils::tracing_telemetry::parse_key_value)]
    tracing_tags: Vec<KeyValue>,

    /// Maximum number of concurrent rebuilds across the cluster.
    #[clap(long)]
    max_rebuilds: Option<u32>,

    /// Enable the offline rebuild reconciler in the core agent.
    #[clap(long)]
    offline_rebuild_enabled: bool,

    /// Grace period before initiating an offline rebuild for a degraded volume.
    #[clap(long)]
    offline_rebuild_grace_period: Option<humantime::Duration>,

    /// Maximum number of concurrent offline rebuilds (should be below max-rebuilds).
    #[clap(long)]
    max_offline_rebuilds: Option<u32>,

    /// Deploy a fio-spdk container.
    /// This can be used for userspace io against a volume's nvmf target using the spdk ioengine.
    #[clap(long)]
    pub(crate) fio_spdk: bool,

    #[clap(long, default_value = "false")]
    pub eventing: bool,

    #[clap(long, default_value = "false")]
    pub enable_app_node_registration: bool,

    /// Add custom RUST_LOG env to all containers.
    #[clap(long)]
    rust_log: Option<String>,
    /// Add custom RUST_LOG_SILENCE env to all containers.
    #[clap(long)]
    rust_log_silence: Option<String>,
    /// Mount host dev and udev.
    #[clap(long)]
    mount_host_dev_udev: bool,
    /// Allow non persistent devlink for pool creation.
    #[clap(long)]
    allow_non_persistent_devlink: bool,
    /// Blobstore cluster size(in bytes) required for pool creation. This is
    /// not configurable per-pool here. However, the create pool request can be used
    /// to configure cluster size per-pool.
    #[clap(long)]
    pool_cluster_size: Option<u32>,
    /// Maximum number of pools allowed to be draining concurrently.
    /// Drain requests beyond this stay queued.
    #[clap(long)]
    pub max_concurrent_pool_drain: Option<u16>,
    /// Maximum number of replicas moved concurrently from a draining pool.
    #[clap(long)]
    pub pool_replica_move_limit: Option<u32>,
    #[clap(long, hide = true)]
    no_deprecated_access_mode: bool,

    /// [`PoolCliArgs`].
    #[clap(flatten)]
    pub pool: PoolCliArgs,
}
impl Default for StartOptions {
    fn default() -> Self {
        Self::parse_from(Vec::<String>::new())
    }
}

/// DiskPool related arguments.
#[derive(Debug, clap::Parser, Clone)]
pub struct PoolCliArgs {
    /// I/O error count threshold.
    /// After this many errors a pool alert is raised as Warning.
    #[clap(long, env, default_value_t = 8)]
    pub io_error_threshold: u64,
}
impl Default for PoolCliArgs {
    fn default() -> Self {
        Self::parse_from(Vec::<String>::new())
    }
}

/// List of KeyValues
#[derive(Default, Debug)]
pub(crate) struct KeyValues {
    inner: HashMap<String, String>,
}
impl KeyValues {
    /// return new `Self` from `Vec<KeyValue>`
    pub(crate) fn new(src: Vec<KeyValue>) -> Self {
        src.into_iter().fold(Self::default(), |mut acc, key_val| {
            acc.add(key_val);
            acc
        })
    }
    /// add if not already there
    pub(crate) fn add(&mut self, key_val: KeyValue) {
        if let std::collections::hash_map::Entry::Vacant(e) =
            self.inner.entry(key_val.key.to_string())
        {
            e.insert(key_val.value.to_string());
        }
    }
    /// Convert to args
    pub(crate) fn into_args(self) -> Option<String> {
        if !self.inner.is_empty() {
            let mut arg_start = "".to_string();
            self.inner.into_iter().for_each(|(k, v)| {
                if !arg_start.is_empty() {
                    arg_start.push(',');
                }
                let _ = write!(arg_start, "{k}={v}");
            });
            Some(arg_start)
        } else {
            None
        }
    }
    /// Convert to otel resource attributes.
    pub(crate) fn into_otel_attrs(self) -> Option<String> {
        if !self.inner.is_empty() {
            let mut arg_start = "processors:\n  resource:\n    attributes:\n".to_string();
            self.inner.into_iter().for_each(|(k, v)| {
                let _ = write!(
                    arg_start,
                    "      - key: {k}\n        value: {v}\n        action: insert\n"
                );
            });
            Some(arg_start)
        } else {
            None
        }
    }
}

impl StartOptions {
    #[must_use]
    pub fn with_agents(mut self, agents: Vec<&str>) -> Self {
        let agents: ControlPlaneAgents = agents.try_into().unwrap();
        self.agents = agents.into_inner();
        self
    }
    #[must_use]
    pub fn with_cache_period(mut self, period: &str) -> Self {
        self.cache_period = Some(humantime::Duration::from_str(period).unwrap());
        self
    }
    #[must_use]
    pub fn with_node_deadline(mut self, deadline: &str) -> Self {
        self.node_deadline = Some(humantime::Duration::from_str(deadline).unwrap());
        self
    }
    #[must_use]
    pub fn with_store_timeout(mut self, timeout: Duration) -> Self {
        self.store_timeout = Some(timeout.into());
        self
    }
    #[must_use]
    pub fn with_store_lease_ttl(mut self, ttl: Duration) -> Self {
        self.store_lease_ttl = Some(ttl.into());
        self
    }
    #[must_use]
    pub fn with_reconcile_period(mut self, busy: Duration, idle: Duration) -> Self {
        self.reconcile_period = Some(busy.into());
        self.reconcile_idle_period = Some(idle.into());
        self
    }
    #[must_use]
    pub fn with_gc_period_multiplier(mut self, multiplier: u32) -> Self {
        self.gc_period_multiplier = Some(multiplier);
        self
    }
    #[must_use]
    pub fn with_faulted_child_wait_period(mut self, twait: Duration) -> Self {
        self.faulted_child_wait_period = Some(twait.into());
        self
    }
    #[must_use]
    pub fn with_req_timeouts(mut self, no_min: bool, connect: Duration, request: Duration) -> Self {
        self.no_min_timeouts = no_min;
        self.node_conn_timeout = Some(connect.into());
        self.request_timeout = Some(request.into());
        self
    }
    #[must_use]
    pub fn with_rest(mut self, enabled: bool, jwk: Option<String>) -> Self {
        self.no_rest = !enabled;
        self.rest_jwk = jwk;
        self
    }
    #[must_use]
    pub fn with_http_restrict(mut self, enabled: bool) -> Self {
        self.http_restrict = enabled;
        self
    }
    #[must_use]
    pub fn with_fips(mut self, enabled: bool) -> Self {
        self.no_fips = !enabled;
        self
    }
    #[must_use]
    pub fn with_grpc_tls(mut self, enabled: bool) -> Self {
        self.no_grpc_tls = !enabled;
        self
    }
    #[must_use]
    pub fn with_grpc_tls_enforced(mut self, enforced: bool) -> Self {
        self.grpc_enforce_tls = enforced;
        self
    }
    #[must_use]
    pub fn with_grpc_mtls(mut self, enabled: bool) -> Self {
        self.grpc_mtls = enabled;
        self
    }
    #[must_use]
    pub fn with_io_engine_no_grpc_tls(mut self, enabled: bool) -> Self {
        self.io_engine_no_grpc_tls = enabled;
        self
    }
    #[must_use]
    pub fn with_csi(mut self, controller: bool, node: bool) -> Self {
        self.csi_controller = controller;
        self.csi_node = node;
        self
    }
    #[must_use]
    pub fn with_app_nodes(mut self, nodes: u32) -> Self {
        self.app_nodes = Some(nodes);
        self
    }
    #[must_use]
    pub fn with_rwx_vm(mut self, rwx_vm: bool) -> Self {
        self.rwx_vm = rwx_vm;
        self
    }
    #[must_use]
    pub fn with_csi_registration(mut self, opt: bool) -> Self {
        self.enable_app_node_registration = opt;
        self
    }
    #[must_use]
    pub fn with_jaeger(mut self, jaeger: bool) -> Self {
        self.jaeger = jaeger;
        self
    }
    /// Use the RustFS object store.
    #[must_use]
    pub fn with_rustfs(mut self, rustfs: bool) -> Self {
        self.rustfs = rustfs;
        self
    }
    #[must_use]
    pub fn with_dr(mut self, dr: bool) -> Self {
        self.dr = dr;
        self
    }
    #[must_use]
    pub fn with_dr_s3_credentials_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.dr_s3_credentials_dir = Some(dir.into());
        self
    }
    #[must_use]
    pub fn with_build(mut self, build: bool) -> Self {
        self.build = build;
        self
    }
    #[must_use]
    pub fn with_build_all(mut self, build: bool) -> Self {
        self.build_all = build;
        self
    }
    #[must_use]
    pub fn with_io_engines(mut self, io_engines: u32) -> Self {
        self.io_engines = io_engines;
        self
    }
    #[must_use]
    pub fn with_idle_io_engines(mut self, idle_io_engines: u32) -> Self {
        self.idle_io_engines = idle_io_engines;
        self
    }
    #[must_use]
    pub fn with_pull_policy(mut self, policy: composer::ImagePullPolicy) -> Self {
        self.image_pull_policy = policy;
        self
    }
    #[must_use]
    pub fn with_io_engine_env(mut self, key: &str, val: &str) -> Self {
        let mut env = self.io_engine_env.unwrap_or_default();
        env.push(KeyValue::new(key.to_string(), val.to_string()));
        self.io_engine_env = Some(env);
        self
    }
    #[must_use]
    pub fn with_agents_env(mut self, key: &str, val: &str) -> Self {
        let mut env = self.agents_env.unwrap_or_default();
        env.push(KeyValue::new(key.to_string(), val.to_string()));
        self.agents_env = Some(env);
        self
    }
    #[must_use]
    pub fn with_isolated_io_engine(mut self, isolate: bool) -> Self {
        self.io_engine_isolate = isolate;
        self
    }
    #[must_use]
    pub fn with_io_engine_delay(mut self, delay: bool) -> Self {
        self.io_engine_delay = delay;
        self
    }
    #[must_use]
    pub fn with_io_engine_interrupt(mut self, interrupt: bool) -> Self {
        self.io_engine_interrupt = interrupt;
        self
    }
    #[must_use]
    pub fn with_io_engine_no_pstor(mut self, no_pstor: bool) -> Self {
        self.io_engine_no_pstor = no_pstor;
        self
    }
    #[must_use]
    pub fn with_io_engine_cores(mut self, cores: u32) -> Self {
        self.io_engine_cores = cores;
        self
    }
    #[must_use]
    pub fn with_io_engine_bin(mut self, binary: &str) -> Self {
        self.io_engine_bin = Some(binary.to_string());
        self
    }
    #[must_use]
    pub fn with_io_engine_tag(mut self, tag: &str) -> Self {
        self.io_engine_image = utils::io_engine_image_tagged(tag.into());
        self
    }
    #[must_use]
    pub fn with_prev_io_engine_tag(mut self, tag: &str) -> Self {
        self.prev_io_engine_image = Some(utils::io_engine_image_tagged(tag.into()));
        self
    }
    #[must_use]
    pub fn with_io_engine_img(mut self, image: &str) -> Self {
        self.io_engine_image = image.to_string();
        self
    }
    #[must_use]
    pub fn with_prev_io_engine_bin(mut self, bin: &str) -> Self {
        self.prev_io_engine_bin = Some(bin.to_string());
        self
    }
    #[must_use]
    pub fn with_io_engine_devices(mut self, devices: Vec<&str>) -> Self {
        self.io_engine_devices = devices.into_iter().map(Into::into).collect();
        self
    }
    #[must_use]
    pub fn with_show_info(mut self, show_info: bool) -> Self {
        self.show_info = show_info;
        self
    }
    #[must_use]
    pub fn with_cluster_name(mut self, cluster_name: &str) -> Self {
        self.cluster_label = format!(".{cluster_name}").parse().unwrap();
        self
    }
    /// Run the cluster in the given slot, so it can run at the same time as the clusters in
    /// other slots. They share the network, where each has its own ips, and their containers
    /// are prefixed by the name of their cluster, ex: c1_core and c2_core.
    /// Only the ports of slot 0 are published on the host: the containers of the others are
    /// only reached through their own address.
    /// Clusters which [`Self::needs_host`] can only run on slot 0.
    #[must_use]
    pub fn with_cluster_slot(mut self, slot: u32) -> Self {
        self.cluster_slot = Some(slot);
        self.cluster_label.name = slot_cluster_name(slot);
        self
    }
    #[must_use]
    pub fn with_base_image(mut self, base_image: impl Into<Option<String>>) -> Self {
        self.base_image = base_image.into();
        self
    }
    #[must_use]
    pub fn with_tags(mut self, tags: Vec<KeyValue>) -> Self {
        self.tracing_tags.extend(tags);
        self
    }
    #[must_use]
    pub fn with_env_tags(mut self, env: Vec<&str>) -> Self {
        env.iter().for_each(|env| {
            if let Ok(val) = std::env::var(env) {
                self.tracing_tags.push(KeyValue::new(env.to_string(), val));
            }
        });
        self
    }
    #[must_use]
    pub fn with_max_rebuilds(mut self, max: Option<u32>) -> Self {
        self.max_rebuilds = max;
        self
    }
    /// Enable/Disable the offline rebuild reconciler.
    #[must_use]
    pub fn with_offline_rebuild_enabled(mut self, enabled: bool) -> Self {
        self.offline_rebuild_enabled = enabled;
        self
    }
    /// Set the offline rebuild grace period.
    #[must_use]
    pub fn with_offline_rebuild_grace_period(
        mut self,
        period: Option<humantime::Duration>,
    ) -> Self {
        self.offline_rebuild_grace_period = period;
        self
    }
    /// Set the maximum number of concurrent offline rebuilds.
    #[must_use]
    pub fn with_max_offline_rebuilds(mut self, max: Option<u32>) -> Self {
        self.max_offline_rebuilds = max;
        self
    }
    /// Enable/Disable the fio-spdk container.
    #[must_use]
    pub fn with_fio_spdk(mut self, fio_spdk: bool) -> Self {
        self.fio_spdk = fio_spdk;
        self
    }
    /// Specify whether eventing is enabled or not.
    pub fn with_eventing(mut self, enabled: bool) -> Self {
        self.eventing = enabled;
        self
    }

    /// Specify whether host's mount dev and udev is needed or not.
    pub fn with_mount_host_dev_udev(mut self, enabled: bool) -> Self {
        self.mount_host_dev_udev = enabled;
        self
    }

    /// Specify whether allow non peristent devlink is needed or not.
    pub fn with_allow_non_persistent_devlink(mut self, enabled: bool) -> Self {
        self.allow_non_persistent_devlink = enabled;
        self
    }

    /// blobstore cluster size to be used for disk pools.
    pub fn with_pool_cluster_size(mut self, cluster_size: Option<u32>) -> Self {
        self.pool_cluster_size = cluster_size;
        self
    }

    /// Maximum number of pools allowed to be draining concurrently.
    #[must_use]
    pub fn with_max_concurrent_pool_drain(mut self, max: Option<u16>) -> Self {
        self.max_concurrent_pool_drain = max;
        self
    }

    /// Maximum number of replicas moved concurrently from a draining pool.
    #[must_use]
    pub fn with_pool_replica_move_limit(mut self, max: Option<u32>) -> Self {
        self.pool_replica_move_limit = max;
        self
    }

    pub(crate) fn app_nodes(&self) -> u32 {
        if self.csi_node {
            self.app_nodes.unwrap_or(1)
        } else {
            0
        }
    }

    /// Get the io-engine api versions.
    pub fn io_api_versions(&self) -> &Vec<IoEngineApiVersion> {
        &self.io_engine_api_versions
    }
    /// Get the latest io-engine api version.
    pub fn latest_io_api_version(&self) -> IoEngineApiVersion {
        let mut sorted = self.io_engine_api_versions.clone();
        sorted.sort();
        *sorted.last().unwrap_or(&IoEngineApiVersion::V1)
    }
    #[must_use]
    pub fn no_deprecated_access_mode(mut self, value: bool) -> Self {
        self.no_deprecated_access_mode = value;
        self
    }
    /// If using previous io-engine image or binary.
    pub(crate) fn prev_io_engine(&self) -> (Option<&String>, Option<&String>) {
        (
            self.prev_io_engine_image.as_ref(),
            self.prev_io_engine_bin.as_ref(),
        )
    }
}

impl StartOptions {
    /// Puts a component's binary in FIPS mode, unless the deployer was asked
    /// not to run the components that way.
    #[must_use]
    pub fn fips_env(&self, binary: composer::Binary) -> composer::Binary {
        match self.no_fips {
            false => binary.with_env("ENABLE_FIPS", "true"),
            true => binary,
        }
    }

    /// Whether the object store runs: asked for in its own right, or because dr needs
    /// one - a relationship is mediated entirely by a store.
    pub fn rustfs_enabled(&self) -> bool {
        self.rustfs || self.dr
    }

    /// The name of the cluster, if it's running on a slot.
    pub(crate) fn slot_name(&self) -> Option<String> {
        self.cluster_slot.map(|_| self.cluster_label.name())
    }

    /// The prefix for the names of the containers in docker.
    fn container_prefix(&self) -> String {
        self.slot_name()
            .map(|name| format!("{name}_"))
            .unwrap_or_default()
    }

    /// The hostname of a container, as seen by the other containers.
    pub(crate) fn host(&self, container: &str) -> String {
        format!("{}{container}", self.container_prefix())
    }

    /// The first of the cores set aside for the cluster, starting with the io-engines'.
    pub fn first_core(&self) -> u32 {
        self.cluster_slot.unwrap_or(0) * SLOT_CORES
    }

    /// How many cores are used by the io-engines.
    fn io_engines_cores(&self) -> u32 {
        let cores = 1.max(self.io_engine_cores);
        match self.io_engine_isolate {
            true => (self.io_engines + self.idle_io_engines) * cores,
            false => cores,
        }
    }

    /// How many cores the cluster is pinned to: the io-engines' and fio's.
    fn pinned_cores(&self) -> u32 {
        let io_engines = self.io_engines_cores();
        match self.fio_spdk || self.csi_node {
            // fio's is always the one after as many cores as there are io-engines
            true => io_engines.max(self.io_engines + 1),
            false => io_engines,
        }
    }

    /// The path, on the host, of the socket for the given csi component.
    pub fn csi_socket(&self, name: &str) -> String {
        format!("/var/tmp/csi-{}.sock", self.host(name))
    }

    /// Whether the cluster can only run on slot 0, as it relies on the host resources used by
    /// the regular cluster, ex: the rwx vm reaches the agents through their published ports.
    pub fn needs_host(&self) -> bool {
        self.rwx_vm
            || self.persistent_etcd
            || self.agents.iter().any(|agent| {
                matches!(
                    agent,
                    ControlPlaneAgent::HaNodeAgent(_) | ControlPlaneAgent::HaClusterAgent(_)
                )
            })
    }

    /// Whether the cluster can't run at the same time as others, as it's pinned to more cores
    /// than those which are set aside for it.
    pub fn needs_all_cores(&self) -> bool {
        self.pinned_cores() > SLOT_CORES
    }

    /// The path, on the host, of the machine's uuid for the cluster.
    /// The nodes of the clusters running on slots have different names, see [`CsiNode::name`],
    /// and the kernel only allows an nvme host id to be used with a single name.
    pub(crate) fn product_uuid(&self) -> Result<String, Error> {
        let (Some(slot @ 1..), Some(name)) = (self.cluster_slot, self.slot_name()) else {
            return Ok(infra::PRODUCT_UUID.to_string());
        };
        let dir = format!("{}/{name}", host_tmp()?);
        std::fs::create_dir_all(&dir)?;
        let path = format!("{dir}/product_uuid");
        std::fs::write(&path, format!("5107c1a5-0000-4000-8000-{slot:012}\n"))?;
        Ok(path)
    }

    /// Setup the composer for the cluster's slot.
    pub fn configure_slot(&self, cfg: Builder) -> Result<Builder, Error> {
        configure_slot(self.cluster_slot, cfg)
    }

    /// Validate that the cluster can run on the slot.
    fn validate_slot(&self) -> Result<(), Error> {
        let Some(slot) = self.cluster_slot else {
            return Ok(());
        };
        if slot >= max_slots() {
            return Err(format!(
                "Slot {slot} needs cores {}-{}, which don't exist: the last slot is {}",
                self.first_core(),
                self.first_core() + SLOT_CORES - 1,
                max_slots() - 1
            )
            .into());
        }
        if self.io_engines_cores() > SLOT_CORES {
            return Err(format!(
                "The io-engines need {} cores, but each slot only has {SLOT_CORES}",
                self.io_engines_cores()
            )
            .into());
        }
        if slot > 0 && self.needs_host() {
            return Err(
                "The ha agents, the rwx vm and the persistent etcd are only supported on slot 0"
                    .into(),
            );
        }
        Ok(())
    }

    /// Start the cluster.
    pub async fn start(&self) -> Result<ComposeTestNt, Error> {
        self.validate_slot()?;
        match self.cluster_slot {
            // ensure the label matches the slot
            Some(slot) => self.clone().with_cluster_slot(slot).start_cluster().await,
            None => self.start_cluster().await,
        }
    }

    async fn start_cluster(&self) -> Result<ComposeTestNt, Error> {
        let components = Components::new(self.clone());
        let lock = self
            .cluster_slot
            .map(|_| lock_slots_network())
            .transpose()?;
        let compose_builder = Builder::new()
            .name(&self.cluster_label.name())
            .label_prefix(&self.cluster_label.prefix());
        let compose_builder = self
            .configure_slot(compose_builder)?
            .with_clean(false)
            .with_base_image(self.base_image.clone())
            .with_prune_reuse(!self.reuse_cluster, self.reuse_cluster, self.reuse_cluster)
            .autorun(false)
            .with_rust_log(self.rust_log.clone())
            .with_rust_log_silence(self.rust_log_silence.clone())
            // this also creates the network
            .load_existing_containers()
            .await;
        drop(lock);
        let compose_builder = compose_builder.configure(components.clone())?;

        let composer = ComposeTestNt::new(compose_builder).await?;

        let wait_timeout = self
            .wait_timeout
            .map(Into::into)
            .or_else(|| self.dr.then_some(DR_WAIT_TIMEOUT));
        match wait_timeout {
            Some(timeout) => {
                components.start_wait(&composer, timeout).await?;
            }
            None => {
                components.start(&composer).await?;
            }
        }

        if self.show_info {
            let lister = ListOptions {
                cluster_label: self.cluster_label.clone(),
                cluster_slot: self.cluster_slot,
                ..Default::default()
            };
            lister.list_simple().await?;
        }
        Ok(composer)
    }
}
impl StopOptions {
    pub async fn stop(&self) -> Result<(), Error> {
        let label = self.cluster_label.with_slot(self.cluster_slot);
        // Otherwise we'd be setting up the network shared by all slots, which would remove the one
        // from the regular cluster, along with its containers.
        if self.cluster_slot.is_some() && !label.has_containers()? {
            tracing::info!("No containers found for {label}");
            return Ok(());
        }
        let composer = Builder::new()
            .name(&label.name())
            .label_prefix(&label.prefix())
            .with_prune(false)
            .with_clean(true);
        let composer = configure_slot(self.cluster_slot, composer)?.build().await?;
        tracing::trace!("Stopping network containers");
        let _ = composer.stop_network_containers().await;
        tracing::trace!("Removing network containers");
        composer
            .remove_network_containers(composer.network_name())
            .await?;
        if self.cluster_slot.is_some() {
            let _lock = lock_slots_network()?;
            // This fails if it's still in use by the clusters on other slots.
            let _ = std::process::Command::new("docker")
                .args(["network", "rm", SLOTS_NETWORK])
                .output();
        }
        // The vm only runs on the first slot.
        if matches!(self.cluster_slot, None | Some(0)) {
            RwxVm::stop()?;
        }
        Ok(())
    }
}
impl ListOptions {
    fn list_docker(&self) -> Result<(), Error> {
        let label = self.cluster_label.with_slot(self.cluster_slot);
        let label_filter = format!("label={}", label.filter());
        let mut args = vec!["ps", "-a", "--filter", &label_filter];
        if let Some(format) = &self.format {
            args.push("--format");
            args.push(format)
        }
        let status = std::process::Command::new("docker").args(args).status()?;
        build_error("docker", status.code())
    }
    /// Simple listing of all started components
    pub async fn list_simple(&self) -> Result<(), Error> {
        let label = self.cluster_label.with_slot(self.cluster_slot);
        // See stop.
        if self.cluster_slot.is_some() && !label.has_containers()? {
            return Ok(());
        }
        let cfg = Builder::new()
            .name(&label.name())
            .label_prefix(&label.prefix())
            .with_prune_reuse(false, false, false)
            .with_clean(false);
        let cfg = configure_slot(self.cluster_slot, cfg)?.build().await?;

        let containers = cfg.list_cluster_containers().await?;
        let mut components = Vec::with_capacity(containers.len());
        for component in containers {
            let ip = match component.network_settings.clone() {
                None => None,
                Some(networks) => match networks.networks {
                    None => None,
                    Some(network) => match network.get(cfg.network_name()) {
                        None => None,
                        Some(endpoint) => endpoint.ip_address.clone(),
                    },
                },
            };
            let name = component
                .names
                .unwrap_or_default()
                .first()
                .cloned()
                .unwrap_or_else(|| "?".to_string());
            let ip = ip.unwrap_or_default();
            let command = option_str(component.command);
            components.push((name, ip, command));
        }
        components.sort_by_key(|a| a.0.clone());
        for (name, ip, command) in components {
            println!("[{name}] [{ip}] {command}");
        }
        Ok(())
    }
    pub async fn list(&self) -> Result<(), Error> {
        match self.no_docker {
            true => self.list_simple().await,
            false => self.list_docker(),
        }
    }
}

fn option_str<F: ToString>(input: Option<F>) -> String {
    match input {
        Some(input) => input.to_string(),
        None => "?".into(),
    }
}

impl ClusterLabel {
    /// Get the network prefix
    pub fn prefix(&self) -> String {
        if self.prefix.is_empty() {
            TEST_LABEL_PREFIX.to_string()
        } else {
            self.prefix.clone()
        }
    }
    /// Get the network name
    pub fn name(&self) -> String {
        self.name.clone()
    }
    /// The label of the cluster on the given slot, if any, otherwise it's the same.
    fn with_slot(&self, slot: Option<u32>) -> Self {
        Self {
            prefix: self.prefix.clone(),
            name: slot.map_or_else(|| self.name(), slot_cluster_name),
        }
    }
    /// Whether there are any containers with this label.
    fn has_containers(&self) -> Result<bool, Error> {
        let output = std::process::Command::new("docker")
            .args(["ps", "-aq", "--filter", &format!("label={}", self.filter())])
            .output()?;
        build_error("docker", output.status.code())?;
        Ok(!output.stdout.is_empty())
    }
    /// Get the network as the filter
    pub fn filter(&self) -> String {
        format!("{}.name={}", self.prefix(), self.name())
    }
}

impl FromStr for ClusterLabel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut split = s.split('.');
        if split.clone().count() == 2 {
            return Ok(ClusterLabel {
                prefix: split.next().unwrap().to_string(),
                name: split.next().unwrap().to_string(),
            });
        }
        Err("Should be in the format 'prefix.name'".to_string())
    }
}
impl std::fmt::Display for ClusterLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "'{}'.'{}'", self.prefix(), self.name())
    }
}
impl std::fmt::Debug for ClusterLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// Get the host tmp folder for this workspace.
pub fn host_tmp() -> Result<String, std::io::Error> {
    let root_tmp = format!("{root}/.tmp", root = env!("WORKSPACE_ROOT"));
    if !std::path::Path::new(&root_tmp).exists() {
        std::fs::create_dir(&root_tmp)?;
    }
    Ok(root_tmp)
}

struct ComposeTestFlags {
    logs_on_panic: bool,
    clean: bool,
    allow_clean_on_panic: bool,
}
impl ComposeTestFlags {
    fn override_flags(flag: &mut bool, flag_name: &str) {
        let key = format!("COMPOSE_{}", flag_name.to_ascii_uppercase());
        if let Some(val) = std::env::var_os(&key) {
            let clean = match val.to_str().unwrap_or_default() {
                "true" => true,
                "false" => false,
                _ => return,
            };
            if clean != *flag {
                tracing::warn!(
                    "env::{} => Overriding the {} flag to {}",
                    key,
                    flag_name,
                    clean
                );
                *flag = clean;
            }
        }
    }
    /// override clean flags with environment variable
    /// useful for testing without having to change the code
    fn override_debug_flags(&mut self) {
        Self::override_flags(&mut self.clean, "clean");
        Self::override_flags(&mut self.allow_clean_on_panic, "allow_clean_on_panic");
        Self::override_flags(&mut self.logs_on_panic, "logs_on_panic");
    }
}
/// A wrapper over the composer utility meant to ensure termination in the
/// correct order.
/// todo: add shutdown order!
pub struct ComposeTestNt {
    flags: ComposeTestFlags,
    composer: composer::ComposeTest,
    name: String,
    shutdown_order: Vec<Vec<String>>,
    /// Whether a panic is expected, so it's not reported.
    expect_panic: bool,
    /// Dropped after the containers are removed.
    guard: Option<Box<dyn std::any::Any + Send + Sync>>,
}
impl ComposeTestNt {
    /// Create a new instance of the ComposeTestNt wrapper.
    pub async fn new(composer: Builder) -> Result<Self, Error> {
        let mut flags = ComposeTestFlags {
            logs_on_panic: composer.logs_on_panic(),
            clean: composer.clean(),
            allow_clean_on_panic: false,
        };
        flags.override_debug_flags();
        let name = composer.get_name();
        let mut composer = composer
            .with_clean(false)
            .with_clean_on_panic(false)
            .with_logs(false)
            .build()
            .await?;
        composer.clear_logs_on_panic();
        Ok(Self {
            flags,
            composer,
            name,
            shutdown_order: vec![],
            expect_panic: false,
            guard: None,
        })
    }
    /// Don't dump the logs into the report on panic, as it's expected.
    pub fn set_expect_panic(&mut self, expect_panic: bool) {
        self.expect_panic = expect_panic;
    }
    /// Hold on to the guard until the containers are removed.
    pub fn set_guard(&mut self, guard: impl std::any::Any + Send + Sync) {
        self.guard = Some(Box::new(guard));
    }
    /// The address where the host reaches the given container.
    /// This is its own address, as its ports might not be published on the host, unless it's
    /// not one of ours, ex: when extending a running cluster.
    pub fn host_addr(&self, name: &str) -> String {
        match self.composer.containers().contains_key(name) {
            true => self.composer.container_ip(name),
            false => "localhost".to_string(),
        }
    }
    /// Output logs on drop if there was a panic.
    pub fn logs_on_panic(&self) -> bool {
        self.flags.logs_on_panic
    }
    /// Clear the `logs_on_panic` flag.
    pub fn clear_logs_on_panic(&mut self) {
        self.flags.logs_on_panic = false;
    }
    /// Cleans containers on drop.
    pub fn clean(&self) -> bool {
        self.flags.clean
    }
    /// Cleans containers on drop if there was a panic.
    pub fn clean_on_panic(&self) -> bool {
        self.flags.allow_clean_on_panic
    }

    /// Output the logs of all containers, as is done on panic.
    /// Useful when failing without a panic, ex: when the cluster fails to start, as the
    /// containers may be removed on drop, along with their logs.
    pub fn dump_failure_logs(&self) {
        self.print_failure_logs();
        self.dump_report_logs();
    }

    fn print_failure_logs(&self) {
        if self.logs_on_panic() {
            self.print_all_logs();
        }
    }

    /// The directory where the logs of failed tests are dumped, if enabled.
    /// Like the BDD tests, this is the parent of `FAILED_DOCKER_LOGS`, otherwise the repo's
    /// `ci-report` when running in CI.
    fn report_dir() -> Option<std::path::PathBuf> {
        if let Some(logs) = std::env::var_os("FAILED_DOCKER_LOGS").filter(|l| !l.is_empty()) {
            return std::path::Path::new(&logs)
                .parent()
                .map(|p| p.to_path_buf());
        }
        let ci = std::env::var("CI").unwrap_or_default();
        if !["1", "true", "True"].contains(&ci.as_str()) {
            return None;
        }
        let root = std::env::var_os("ROOT_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".."));
        Some(root.join("ci-report"))
    }

    /// Dump the logs of all containers, and the etcd data, into the report directory under
    /// `tests/rust/$test_binary/$test_path/`, alongside the BDD's `tests/bdd/...`, so they can
    /// be collected by the ci-report.
    fn dump_report_logs(&self) {
        let Some(report_dir) = Self::report_dir() else {
            return;
        };

        // The test harness names each test thread after the test path.
        let test_name = std::thread::current()
            .name()
            .filter(|n| *n != "main")
            .map(|n| n.replace("::", "/"))
            .unwrap_or_else(|| format!("unknown/{}", self.name));
        // Test binaries are named $name-$hash.
        let test_bin = std::env::current_exe()
            .ok()
            .and_then(|e| e.file_stem().map(|s| s.to_string_lossy().to_string()))
            .map(|s| s.rsplit_once('-').map_or(s.clone(), |(n, _)| n.to_string()))
            .unwrap_or_else(|| "unknown".to_string());
        let dir = report_dir
            .join("tests")
            .join("rust")
            .join(test_bin)
            .join(test_name);
        // Avoid mixing with the logs from a previous run, which may have had other containers.
        if let Err(error) = std::fs::remove_dir_all(&dir) {
            if error.kind() != std::io::ErrorKind::NotFound {
                tracing::error!(
                    "Failed to remove the previous log dump dir {}: {error}",
                    dir.display()
                );
                return;
            }
        }
        if let Err(error) = std::fs::create_dir_all(&dir) {
            tracing::error!(
                "Failed to create the log dump dir {}: {error}",
                dir.display()
            );
            return;
        }
        tracing::warn!("Dumping container logs to {}", dir.display());

        let output = |file: &std::path::Path| -> std::io::Result<(std::fs::File, std::fs::File)> {
            let out = std::fs::File::create(file)?;
            let err = out.try_clone()?;
            Ok((out, err))
        };
        for (name, (id, _)) in self.composer.containers() {
            let Ok((out, err)) = output(&dir.join(format!("{name}.txt"))) else {
                continue;
            };
            std::process::Command::new("docker")
                .args(["logs", id.as_str()])
                .stdout(out)
                .stderr(err)
                .status()
                .ok();
        }

        if let Some((_, ip)) = self.composer.containers().get("etcd") {
            if let Ok((out, err)) = output(&dir.join("etcd-data.txt")) {
                std::process::Command::new("etcdctl")
                    .args([
                        "--endpoints",
                        &format!("http://{ip}:2379"),
                        "get",
                        "--prefix",
                        "",
                    ])
                    .stdout(out)
                    .stderr(err)
                    .status()
                    .ok();
            }
        }
    }
}
impl std::ops::Deref for ComposeTestNt {
    type Target = composer::ComposeTest;
    fn deref(&self) -> &Self::Target {
        &self.composer
    }
}
impl Drop for ComposeTestNt {
    fn drop(&mut self) {
        use std::process::Command;

        if std::thread::panicking() {
            self.print_failure_logs();
            if !self.expect_panic {
                self.dump_report_logs();
            }
        }

        if self.clean() && (!std::thread::panicking() || self.clean_on_panic()) {
            let containers = self.composer.containers();
            let container_ids = containers.values().map(|(id, _)| id.as_str());

            // todo: shutdown order not in-place at the moment
            if !self.shutdown_order.is_empty() {
                let sh = self.shutdown_order.drain(..);
                sh.into_iter().for_each(|c| {
                    c.into_iter()
                        .map(|c| {
                            std::thread::spawn(move || {
                                Command::new("docker")
                                    .args(["kill", "-s", "term", c.as_str()])
                                    .output()
                                    .unwrap();
                            })
                        })
                        .collect::<Vec<_>>()
                        .into_iter()
                        .for_each(|h| {
                            h.join().ok();
                        });
                });
            } else {
                // Kill with SIGTERM to allow for some cleanup
                let cmd = vec!["kill", "-s", "term"]
                    .into_iter()
                    .chain(container_ids.clone());
                Command::new("docker").args(cmd).output().unwrap();
            }

            // Remove (killing with force if not already stopped)
            let cmd = vec!["rm", "-vf"].into_iter().chain(container_ids.clone());
            Command::new("docker").args(cmd).output().unwrap();

            // Finally remove the network, leaving no traces of our composer
            if !self.composer.is_network_shared() {
                Command::new("docker")
                    .args(["network", "rm", self.name.as_str()])
                    .output()
                    .unwrap();
            }
        }
    }
}
