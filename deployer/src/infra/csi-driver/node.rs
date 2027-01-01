use crate::infra::{async_trait, Builder, ComponentAction, CsiNode, Error, StartOptions};
use composer::{Binary, ContainerSpec};
use std::{convert::TryFrom, ops::Deref};
use tokio::{
    net::UnixStream,
    time::{sleep, Duration},
};
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

use crate::IoEngine;
use rpc::csi::{identity_client::IdentityClient, GetPluginInfoRequest};

const CSI_NODE: &str = "csi-node";

#[async_trait]
impl ComponentAction for CsiNode {
    fn configure(&self, options: &StartOptions, mut cfg: Builder) -> Result<Builder, Error> {
        Ok(if !options.csi_node {
            cfg
        } else {
            if options.build {
                std::process::Command::new("cargo")
                    .args(["build", "-p", "csi-driver", "--bin", CSI_NODE])
                    .status()?;
            }

            let local_nodes = if options.local_nodes {
                options.io_engines
            } else {
                0
            };

            for i in 0..local_nodes {
                cfg = CsiNode::with_local_node(i, options, cfg)?;
            }

            for i in 0..options.app_nodes() {
                if Self::vm_node(i, options) {
                    continue;
                }
                cfg = CsiNode::with_app_node(
                    i,
                    options,
                    cfg,
                    options.enable_app_node_registration,
                    options.csi_node_rest,
                    &Self::rest_endpoint(options),
                    options.io_engine_cores,
                    !options.no_grpc_tls,
                    !options.no_fips,
                )?;
            }
            cfg
        })
    }
    async fn start(&self, options: &StartOptions, cfg: &crate::ComposeTestNt) -> Result<(), Error> {
        if options.csi_node {
            let local_nodes = if options.local_nodes {
                options.io_engines
            } else {
                0
            };

            for i in 0..local_nodes {
                let container_name = Self::local_container_name(&IoEngine::name(i, options));
                cfg.start(&container_name).await?;
            }

            for i in 0..options.app_nodes() {
                if Self::vm_node(i, options) {
                    continue;
                }
                cfg.start(&Self::container_name(i)).await?;
            }
        }
        Ok(())
    }

    async fn wait_on(
        &self,
        options: &StartOptions,
        _cfg: &crate::ComposeTestNt,
    ) -> Result<(), Error> {
        if !options.csi_node {
            return Ok(());
        }

        let local_nodes = if options.local_nodes {
            options.io_engines
        } else {
            0
        };

        for i in 0..local_nodes {
            CsiNode::wait_local_node(i, options).await?;
        }

        for i in 0..options.app_nodes() {
            if Self::vm_node(i, options) {
                CsiNode::wait_node_vm().await?;
                continue;
            }
            CsiNode::wait_app_node(i, options).await?;
        }

        Ok(())
    }
}

impl CsiNode {
    /// The node-name for the csi-node plugin instance.
    /// The names are unique across the clusters running on slots, as the ha-node agent acts on
    /// all of the host's nvme paths which were connected by its own node.
    pub fn name(i: u32, options: &StartOptions) -> String {
        let name = format!("app-node-{}", i + 1);
        match options.cluster_slot {
            None | Some(0) => name,
            Some(_) => options.host(&name),
        }
    }
    /// The container name for the csi-node plugin instance.
    pub fn container_name(i: u32) -> String {
        format!("{}-{}", CSI_NODE, i + 1)
    }
    fn local_container_name(io_engine: &str) -> String {
        format!("{CSI_NODE}-{io_engine}")
    }
    /// The socket path for the csi-node plugin instance.
    pub fn socket(node_name: &str, options: &StartOptions) -> String {
        // it may already have the prefix
        options.csi_socket(node_name.trim_start_matches(&options.host("")))
    }
    #[allow(clippy::too_many_arguments)]
    fn with_app_node(
        index: u32,
        options: &StartOptions,
        cfg: Builder,
        enable_registration: bool,
        enable_rest: bool,
        rest_endpoint: &str,
        io_queues: u32,
        grpc_auto_tls: bool,
        fips: bool,
    ) -> Result<Builder, Error> {
        let container_name = Self::container_name(index);
        let node_name = Self::name(index, options);
        let socket = Self::socket(&node_name, options);

        Self::with_node(
            &container_name,
            &node_name,
            &socket,
            cfg,
            enable_registration,
            enable_rest,
            rest_endpoint,
            io_queues,
            grpc_auto_tls,
            fips,
        )
    }
    fn with_local_node(index: u32, options: &StartOptions, cfg: Builder) -> Result<Builder, Error> {
        let container_name = Self::local_container_name(&IoEngine::name(index, options));
        let node_name = IoEngine::name(index, options);
        let socket = Self::socket(&node_name, options);

        Self::with_node(
            &container_name,
            &node_name,
            &socket,
            cfg,
            options.enable_app_node_registration,
            options.csi_node_rest,
            &Self::rest_endpoint(options),
            options.io_engine_cores,
            !options.no_grpc_tls,
            !options.no_fips,
        )
    }
    fn rest_endpoint(options: &StartOptions) -> String {
        format!("http://{}:8081", options.host("rest"))
    }
    fn vm_node(index: u32, option: &StartOptions) -> bool {
        index == 1 && option.rwx_vm
    }
    #[allow(clippy::too_many_arguments)]
    fn with_node(
        container_name: &str,
        node_name: &str,
        socket: &str,
        cfg: Builder,
        enable_registration: bool,
        enable_rest: bool,
        rest_endpoint: &str,
        io_queues: u32,
        grpc_auto_tls: bool,
        fips: bool,
    ) -> Result<Builder, Error> {
        let io_queues = io_queues.max(1);
        let mut binary = Binary::from_dbg(CSI_NODE)
            .with_args(vec!["--nvme-nr-io-queues", &io_queues.to_string()])
            .with_args(vec!["--node-name", node_name])
            // Make sure that CSI socket is always under shared directory
            // regardless of what its default value is.
            .with_args(vec!["--csi-socket", socket]);

        if grpc_auto_tls {
            binary = binary.with_arg("--grpc-auto-tls");
        }

        if enable_registration || enable_rest {
            binary = binary.with_args(vec!["--rest-endpoint", rest_endpoint]);
        }
        if enable_rest {
            binary = binary.with_args(vec!["--enable-rest"]);
        }

        binary = if enable_registration {
            let endpoint = format!("{}:50055", cfg.next_ip_for_name(container_name)?);
            binary
                .with_args(vec!["--enable-registration"])
                .with_args(vec!["--grpc-endpoint", &endpoint])
        } else {
            binary.with_args(vec!["--grpc-endpoint", "[::]:50055"])
        };

        if fips {
            binary = binary.with_env("ENABLE_FIPS", "true");
        }

        let path = format!(
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:{}",
            std::env::var("PATH").unwrap()
        );

        Ok(cfg.add_container_spec(
            ContainerSpec::from_binary(container_name, binary)
                .with_bypass_default_mounts(true)
                .with_bind("/var/tmp", "/var/tmp")
                .with_bind("/tmp", "/host/tmp")
                .with_bind("/dev", "/dev:ro")
                .with_bind("/run/udev", "/run/udev:ro")
                .with_env("PATH", path.as_str())
                .with_privileged(Some(true))
                .with_portmap("50055", "50055"),
        ))
    }
    async fn wait_app_node(index: u32, options: &StartOptions) -> Result<(), Error> {
        let node_name = Self::name(index, options);
        let socket = Self::socket(&node_name, options);

        Self::wait_node(&socket).await
    }
    async fn wait_local_node(index: u32, options: &StartOptions) -> Result<(), Error> {
        let node_name = Self::local_container_name(&IoEngine::name(index, options));
        let socket = Self::socket(&node_name, options);

        Self::wait_node(&socket).await
    }
    async fn wait_node(socket: &str) -> Result<(), Error> {
        // Step 1: Wait till CSI node's gRPC server is registered and is ready
        // to serve API requests.
        let endpoint =
            Endpoint::try_from("http://[::]")?.connect_timeout(Duration::from_millis(150));

        let channel = loop {
            let socket = std::sync::Arc::new(socket.to_string());
            match endpoint
                .connect_with_connector(service_fn(move |_: Uri| {
                    let socket = socket.clone();
                    async move {
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                            UnixStream::connect(socket.deref()).await?,
                        ))
                    }
                }))
                .await
            {
                Ok(channel) => break channel,
                Err(_) => sleep(Duration::from_millis(25)).await,
            }
        };

        let mut client = IdentityClient::new(channel);

        // Step 2: Make sure we can perform a successful RPC call.
        loop {
            match client
                .get_plugin_info(GetPluginInfoRequest::default())
                .await
            {
                Ok(_) => break,
                Err(_) => sleep(Duration::from_millis(25)).await,
            }
        }

        Ok(())
    }

    async fn wait_node_vm() -> Result<(), Error> {
        // Wait till CSI node's gRPC server is ready to serve API requests.
        // The port is forwarded by qemu, which accepts connections before the vm does, and then
        // takes increasingly longer to retry. So rather than waiting on a connection which was
        // made too early, give up on it and try again with a new one.
        let endpoint = Endpoint::try_from("http://127.0.0.1:50059")?
            .connect_timeout(Duration::from_millis(150));

        loop {
            let probe = async {
                let channel = endpoint.connect().await.ok()?;
                IdentityClient::new(channel)
                    .get_plugin_info(GetPluginInfoRequest::default())
                    .await
                    .ok()
            };
            let ready = tokio::time::timeout(Duration::from_millis(500), probe).await;
            if matches!(ready, Ok(Some(_))) {
                return Ok(());
            }
            sleep(Duration::from_millis(100)).await;
        }
    }
}
