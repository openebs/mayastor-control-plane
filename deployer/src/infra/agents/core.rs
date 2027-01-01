use crate::{
    build_error,
    infra::{
        async_trait, grpc_mtls::GrpcMtls, Builder, ComponentAction, ComposeTest, CoreAgent, Error,
        StartOptions,
    },
};
use composer::{Binary, ContainerSpec};
use grpc::operations::node::traits::NodeOperations;
use std::str::FromStr;
use stor_port::types::v0::transport::{Filter, NodeStatus};

#[async_trait]
impl ComponentAction for CoreAgent {
    fn configure(&self, options: &StartOptions, cfg: Builder) -> Result<Builder, Error> {
        let name = "core";
        if options.build {
            let status = std::process::Command::new("cargo")
                .args(["build", "-p", "agents", "--bin", name])
                .status()?;
            build_error(&format!("the {name} agent"), status.code())?;
        }
        let mut binary = Binary::from_dbg(name);

        if let Some(env) = &options.agents_env {
            for kv in env {
                binary = binary.with_env(kv.key.as_str(), kv.value.as_str().as_ref());
            }
        }

        let etcd = format!("{}:2379", options.host("etcd"));
        binary = binary.with_args(vec!["--store", &etcd]);
        if let Some(cache_period) = &options.cache_period {
            binary = binary.with_args(vec!["-c", &cache_period.to_string()]);
        }
        if let Some(deadline) = &options.node_deadline {
            binary = binary.with_args(vec!["-d", &deadline.to_string()]);
        }
        if let Some(timeout) = &options.node_conn_timeout {
            binary = binary.with_args(vec!["--connect-timeout", &timeout.to_string()]);
        }
        if let Some(timeout) = &options.request_timeout {
            binary = binary.with_args(vec!["--request-timeout", &timeout.to_string()]);
        }
        if options.no_min_timeouts {
            binary = binary.with_arg("--no-min-timeouts");
        }
        if let Some(timeout) = &options.store_timeout {
            binary = binary.with_args(vec!["--store-timeout", &timeout.to_string()]);
        }
        if let Some(ttl) = &options.store_lease_ttl {
            binary = binary.with_args(vec!["--store-lease-ttl", &ttl.to_string()]);
        }
        if let Some(period) = &options.reconcile_period {
            binary = binary.with_args(vec!["--reconcile-period", &period.to_string()]);
        }
        if let Some(period) = &options.reconcile_idle_period {
            binary = binary.with_args(vec!["--reconcile-idle-period", &period.to_string()]);
        }
        if let Some(multiplier) = &options.gc_period_multiplier {
            binary = binary.with_args(vec!["--gc-period-multiplier", &multiplier.to_string()]);
        }
        if let Some(twait) = &options.faulted_child_wait_period {
            binary = binary.with_args(vec!["--faulted-child-wait-period", &twait.to_string()]);
        }
        if cfg.container_exists("jaeger") {
            let jaeger_config = options.host("jaeger");
            binary = binary.with_args(vec!["--jaeger", &jaeger_config]);
        }
        if options.eventing {
            let nats_server_url = format!("nats://{}:4222", options.host("nats"));
            binary = binary.with_args(vec!["--events-url", &nats_server_url]);
        }
        if let Some(size) = &options.otel_max_batch_size {
            binary = binary.with_env("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", size);
        }
        if let Some(max_rebuilds) = &options.max_rebuilds {
            binary = binary.with_args(vec!["--max-rebuilds", &max_rebuilds.to_string()]);
        }
        if options.offline_rebuild_enabled {
            binary = binary.with_arg("--offline-rebuild-enabled");
        }
        if let Some(period) = &options.offline_rebuild_grace_period {
            binary = binary.with_args(vec!["--offline-rebuild-grace-period", &period.to_string()]);
        }
        if let Some(max) = &options.max_offline_rebuilds {
            binary = binary.with_args(vec!["--max-offline-rebuilds", &max.to_string()]);
        }
        if options.allow_non_persistent_devlink {
            binary = binary.with_args(vec!["--allow-non-persistent-devlink"]);
        }
        if let Some(cluster_size) = options.pool_cluster_size {
            binary = binary.with_args(vec!["--pool-cluster-size", &cluster_size.to_string()]);
        }
        if let Some(max_drains) = options.max_concurrent_pool_drain {
            binary = binary.with_args(vec!["--max-concurrent-pool-drain", &max_drains.to_string()]);
        }
        if let Some(limit) = options.pool_replica_move_limit {
            binary = binary.with_args(vec!["--pool-replica-move-limit", &limit.to_string()]);
        }
        if !options.no_deprecated_access_mode {
            binary = binary.with_arg("--deprecated-access-mode");
        }
        let mtls = GrpcMtls::from_options(options)?;
        if let Some(_mtls) = &mtls {
            binary = binary.with_args(GrpcMtls::args(name));
            if options.grpc_enforce_tls {
                binary = binary.with_arg("--grpc-enforce-tls");
            }
        } else if !options.no_grpc_tls {
            binary = binary.with_arg("--grpc-auto-tls");
            if options.grpc_enforce_tls {
                binary = binary.with_arg("--grpc-enforce-tls");
            }
        }

        let mut spec = ContainerSpec::from_binary(name, options.fips_env(binary))
            .with_portmap("50051", "50051");
        if let Some(mtls) = &mtls {
            spec = mtls.bind(spec);
        }
        Ok(cfg.add_container_spec(spec))
    }
    async fn start(
        &self,
        _options: &StartOptions,
        cfg: &crate::ComposeTestNt,
    ) -> Result<(), Error> {
        cfg.start("core").await?;
        Ok(())
    }
    async fn wait_on(
        &self,
        options: &StartOptions,
        cfg: &crate::ComposeTestNt,
    ) -> Result<(), Error> {
        let timeout = grpc::context::TimeoutOptions::new()
            .with_req_timeout(std::time::Duration::from_millis(100));
        let core = Self::client(cfg, options, timeout.with_max_retries(Some(10))).await?;
        core.wait_ready(None).await.map_err(|_| {
            let error = "Failed to wait for core to get ready";
            std::io::Error::new(std::io::ErrorKind::TimedOut, error)
        })?;

        Ok(())
    }
}

impl CoreAgent {
    /// The core agent gRPC URI, as reachable from the host.
    pub fn uri(cfg: &ComposeTest, options: &StartOptions) -> tonic::transport::Uri {
        let ip = cfg.container_ip("core");
        let scheme = if options.no_grpc_tls { "http" } else { "https" };
        tonic::transport::Uri::from_str(&format!("{scheme}://{ip}:50051")).unwrap()
    }

    /// A core agent gRPC client, authenticating with the deployer certificate when mTLS is on.
    pub async fn client(
        cfg: &ComposeTest,
        options: &StartOptions,
        timeout: grpc::context::TimeoutOptions,
    ) -> Result<grpc::client::CoreClient, Error> {
        let uri = Self::uri(cfg, options);
        let mtls = GrpcMtls::from_options(options)?;
        match mtls {
            Some(mtls) => {
                let tls = mtls.client_tls()?;
                Ok(grpc::client::CoreClient::new_with_tls(uri, timeout, tls).await?)
            }
            None => Ok(grpc::client::CoreClient::new(uri, timeout).await),
        }
    }

    /// Wait for a node to become online.
    pub(crate) async fn wait_node_online(
        cfg: &ComposeTest,
        options: &StartOptions,
        node: &str,
    ) -> Result<(), Error> {
        let timeout = grpc::context::TimeoutOptions::new()
            .with_req_timeout(std::time::Duration::from_millis(100));
        let core = Self::client(cfg, options, timeout.with_max_retries(Some(10))).await?;

        loop {
            let filter = Filter::Node(node.into());
            if let Ok(nodes) = core.node().get(filter, false, None).await {
                if let Some(node) = nodes.0.into_iter().find(|n| n.id().as_str() == node) {
                    if node.state().map(|s| &s.status) == Some(&NodeStatus::Online) {
                        return Ok(());
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
}
