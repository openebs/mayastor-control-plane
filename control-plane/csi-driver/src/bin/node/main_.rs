//! IoEngine CSI plugin.
//!
//! Implementation of gRPC methods from the CSI spec. This includes mounting
//! of volumes using iscsi/nvmf protocols on the node.

use crate::{
    error::FsfreezeError,
    fsfreeze::{bin::fsfreeze, cleanup_previous_boots, freeze_dir, FsFreezeOpt},
    identity::Identity,
    k8s::patch_k8s_node,
    mount::probe_filesystems,
    node::{Node, RDMA_CONNECT_CHECK},
    nodeplugin_grpc::NodePluginGrpcServer,
    nodeplugin_nvme::NvmeOperationsSvc,
    registration::run_registration_loop,
    shutdown_event::Shutdown,
};
use csi_driver::csi::{identity_server::IdentityServer, node_server::NodeServer};
use grpc::csi_node_nvme::nvme_operations_server::NvmeOperationsServer;
use stor_port::platform;
use utils::tracing_telemetry::{FmtLayer, FmtStyle};

use crate::client::{AppNodesClientWrapper, VolumesClientWrapper};
use clap::Arg;
use serde_json::json;
use std::{
    collections::HashMap,
    env, fs,
    future::Future,
    io::ErrorKind,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    str::FromStr,
};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tracing::{debug, error, info, warn};

const GRPC_PORT: u16 = 50051;

pub(super) async fn main() -> anyhow::Result<()> {
    // Parse command line arguments.
    let matches = clap::Command::new(utils::package_description!())
        .about("k8s sidecar for IoEngine implementing CSI among others")
        .version(utils::version_info_string!())
        .subcommand_negates_reqs(true)
        .arg(
            Arg::new("rest-endpoint")
                .long("rest-endpoint")
                .env("ENDPOINT")
                .help("A URL endpoint to the control plane's rest endpoint")
        )
        .arg(
            Arg::new("enable-registration")
                .long("enable-registration")
                .action(clap::ArgAction::SetTrue)
                .value_name("BOOLEAN")
                .requires("rest-endpoint")
                .help("Enable registration of the csi node with the control plane")
        )
        .arg(
            Arg::new("enable-rest")
                .long("enable-rest")
                .action(clap::ArgAction::SetTrue)
                .value_name("BOOLEAN")
                .requires("rest-endpoint")
                .help("Enhance csi with added rest functionality")
        )
        .arg(
            Arg::new("csi-socket")
                .short('c')
                .long("csi-socket")
                .value_name("PATH")
                .help("CSI gRPC listen socket (default /var/tmp/csi.sock)")
        )
        .arg(
            Arg::new("node-name")
                .short('n')
                .long("node-name")
                .value_name("NAME")
                .help("Unique node name where this instance runs")
                .required(true)
        )
        .arg(
            Arg::new("grpc-endpoint")
                .short('g')
                .long("grpc-endpoint")
                .value_name("ENDPOINT")
                .conflicts_with_all(["grpc-ip", "grpc-port"])
                .help("ip address where this instance runs, and optionally the gRPC port")
                .required(false)
        )
        .arg(
            Arg::new("grpc-ip")
                .long("grpc-ip")
                .value_parser(clap::value_parser!(IpAddr))
                .value_name("GRPC_IP")
                .help("ip address this instance listens on")
                .default_value("::")
                .required(false)
        )
        .arg(
            Arg::new("grpc-port")
                .long("grpc-port")
                .value_parser(clap::value_parser!(u16))
                .value_name("GRPC_PORT")
                .help("port this instance listens on")
                .default_value(GRPC_PORT.to_string())
                .required(false)
        )
        .arg(
            Arg::new("v")
                .short('v')
                .action(clap::ArgAction::Count)
                .help("Sets the verbosity level")
        )
        .arg(
            Arg::new("nvme-core-io-timeout")
                .long("nvme-core-io-timeout")
                .value_name("TIMEOUT")
                .required(false)
                .help("Sets the global nvme_core module io_timeout, in seconds or humantime")
        )
        .arg(
            Arg::new("nvme-io-timeout")
                .long("nvme-io-timeout")
                .required(false)
                .help("Sets io_timeout for nvme block devices")
        )
        .arg(
            Arg::new(crate::config::nvme_nr_io_queues())
                .long(crate::config::nvme_nr_io_queues())
                .value_name("NUMBER")
                .required(false)
                .help("Sets the nvme-nr-io-queues parameter when connecting to a volume target")
        )
        .arg(
            Arg::new(crate::config::nvme_ctrl_loss_tmo())
                .long(crate::config::nvme_ctrl_loss_tmo())
                .value_name("NUMBER")
                .required(false)
                .help("Sets the nvme-ctrl-loss-tmo parameter when connecting to a volume target. (May be overridden through the storage class)")
        )
        .arg(
            Arg::new(crate::config::nvme_reconnect_delay())
                .long(crate::config::nvme_reconnect_delay())
                .value_name("NUMBER")
                .required(false)
                .help("Sets the nvme-reconnect-delay parameter when connecting to a volume target. (May be overridden through the storage class)")
        )
        .arg(
            Arg::new(crate::config::nvme_keep_alive_tmo())
                .long(crate::config::nvme_keep_alive_tmo())
                .value_name("NUMBER")
                .required(false)
                .help("Sets the nvme-keep-alive-tmo parameter when connecting to a volume target")
        )
        .arg(
            Arg::new("node-selector")
                .long("node-selector")
                .action(clap::ArgAction::Append)
                .num_args(1)
                .allow_hyphen_values(true)
                .default_value(csi_driver::csi_node_selector())
                .help(
                    "The node selector label which this plugin will report as part of its topology.\n\
                    Example:\n --node-selector key=value --node-selector key2=value2",
                )
            ,
        )
        .arg(
            Arg::new("fmt-style")
                .long("fmt-style")
                .default_value(FmtStyle::Pretty.as_ref())
                .value_parser(clap::value_parser!(FmtStyle))
                .help("Formatting style to be used while logging")
        )
        .arg(
            Arg::new("ansi-colors")
                .long("ansi-colors")
                .default_value("true")
                .value_parser(clap::value_parser!(bool))
                .help("Enable ansi color for logs")
        )
        .arg(
            Arg::new("nvme-connect-fallback")
                .long("nvme-connect-fallback")
                .default_value("false")
                .value_parser(clap::value_parser!(bool))
                .help(
                    "Enable falling back to nvme connect over tcp if initiator node is not rdma capable, \n\
                    even though volume target is rdma capable."
            )
        )
        .arg(
            Arg::new("kubelet-path")
                .long("kubelet-path")
                .default_value("/var/lib/kubelet")
                .help("Kubelet path on the host system")
        )
        .arg(
            Arg::new("tls-ca-file")
                .long("tls-ca-file")
                .value_parser(clap::value_parser!(PathBuf))
                .requires("enable-rest")
                .help("path to the CA certificate file")
        )
        .arg(
            Arg::new("tls-cert-file")
                .long("tls-cert-file")
                .value_parser(clap::value_parser!(PathBuf))
                .requires("enable-rest")
                .requires("tls-key-file")
                .help("path to the TLS client certificate file")
        )
        .arg(
            Arg::new("tls-key-file")
                .long("tls-key-file")
                .value_parser(clap::value_parser!(PathBuf))
                .requires("enable-rest")
                .requires("tls-cert-file")
                .help("path to the TLS client private key file")
        )
        .arg(
            Arg::new("jwt")
                .long("jwt")
                .requires("enable-rest")
                .value_parser(clap::value_parser!(PathBuf))
                .help("path to a file containing the JWT bearer token for REST authentication")
        )
        .arg(
            Arg::new("grpc-tls-ca-file")
                .long("grpc-tls-ca-file")
                .value_parser(clap::value_parser!(PathBuf))
                .help("path to the CA certificate file for the internal node plugin gRPC server")
        )
        .arg(
            Arg::new("grpc-tls-cert-file")
                .long("grpc-tls-cert-file")
                .value_parser(clap::value_parser!(PathBuf))
                .requires("grpc-tls-key-file")
                .help("path to the TLS certificate file for the internal node plugin gRPC server")
        )
        .arg(
            Arg::new("grpc-tls-key-file")
                .long("grpc-tls-key-file")
                .value_parser(clap::value_parser!(PathBuf))
                .requires("grpc-tls-cert-file")
                .help("path to the TLS private key file for the internal node plugin gRPC server")
        )
        .arg(
            Arg::new("grpc-auto-tls")
                .long("grpc-auto-tls")
                .action(clap::ArgAction::SetTrue)
                .conflicts_with_all(["grpc-tls-ca-file", "grpc-tls-cert-file", "grpc-tls-key-file"])
                .help("run the internal node plugin gRPC server with an ephemeral self-signed TLS certificate")
        )
        .subcommand(
            clap::Command::new("fs-freeze")
                .arg(
                    Arg::new("volume-id")
                        .short('v')
                        .long("volume-id")
                        .value_name("UUID")
                        .required(true)
                        .help("Uuid of the volume to freeze")
                )
        )
        .subcommand(
            clap::Command::new("fs-unfreeze")
                .arg(
                    Arg::new("volume-id")
                        .short('v')
                        .long("volume-id")
                        .value_name("UUID")
                        .required(true)
                        .help("Uuid of the volume to unfreeze")
                )
        );
    let matches = <utils::CryptoArgs as clap::Args>::augment_args(matches).get_matches();
    <utils::CryptoArgs as clap::FromArgMatches>::from_arg_matches(&matches)?.init()?;
    let tags = utils::tracing_telemetry::default_tracing_tags(
        utils::raw_version_str(),
        env!("CARGO_PKG_VERSION"),
    );

    // Parse the CSI socket file name from the command line arguments.
    let csi_socket = matches
        .get_one::<String>("csi-socket")
        .map(|s| s.as_str())
        .unwrap_or("/var/tmp/csi.sock");
    crate::config::config().csi_socket = csi_socket.into();

    // Handle fs-freeze and fs-unfreeze commands.
    if let Some(cmd) = matches.subcommand() {
        utils::tracing_telemetry::TracingTelemetry::builder()
            .with_writer(FmtLayer::Stderr)
            .with_style(FmtStyle::Compact)
            .with_colours(false)
            .with_tracing_tags(tags)
            .init("csi-node");
        match cmd {
            ("fs-freeze", arg_matches) => {
                let volume_id = arg_matches.get_one::<String>("volume-id").unwrap();
                fsfreeze(volume_id, FsFreezeOpt::Freeze).await
            }
            ("fs-unfreeze", arg_matches) => {
                let volume_id = arg_matches.get_one::<String>("volume-id").unwrap();
                fsfreeze(volume_id, FsFreezeOpt::Unfreeze).await
            }
            _ => Err(FsfreezeError::InvalidFreezeCommand),
        }?;
        return Ok(());
    }

    // Print package info and command line arguments.
    utils::print_package_info!();
    println!("{:?}", env::args().collect::<Vec<String>>());

    // Initialize tracing telemetry.
    let tags = utils::tracing_telemetry::default_tracing_tags(
        utils::raw_version_str(),
        env!("CARGO_PKG_VERSION"),
    );

    let fmt_style = matches.get_one::<FmtStyle>("fmt-style").unwrap();
    let colors = matches.get_flag("ansi-colors");
    utils::tracing_telemetry::TracingTelemetry::builder()
        .with_writer(FmtLayer::Stdout)
        .with_style(*fmt_style)
        .with_colours(colors)
        .with_tracing_tags(tags.clone())
        .init("csi-node");

    // Validate presence of nvme_tcp kernel module and set nvme_core parameters.
    if let Err(error) = crate::dev::nvmf::check_nvme_tcp_module() {
        anyhow::bail!("Failed to detect nvme_tcp kernel module. Run `modprobe nvme_tcp` to load the kernel module. {}", error);
    }
    if let Some(nvme_io_timeout) = matches.get_one::<String>("nvme-io-timeout") {
        let _ = humantime::Duration::from_str(nvme_io_timeout)
            .map_err(|error| anyhow::format_err!("Failed to parse 'nvme-io-timeout': {error}"))?;
    };
    if let Some(nvme_io_timeout) = matches.get_one::<String>("nvme-core-io-timeout") {
        let io_timeout_secs = match humantime::Duration::from_str(nvme_io_timeout) {
            Ok(human_time) => {
                human_time.as_secs() as u32
            }
            Err(_) => {
                nvme_io_timeout.parse().expect(
                    "nvme_core io_timeout should be in humantime or an integer number, representing the timeout in seconds",
                )
            }
        };

        if let Err(error) = crate::dev::nvmf::set_nvmecore_iotimeout(io_timeout_secs) {
            anyhow::bail!("Failed to set nvme_core io_timeout: {}", error);
        }
    }

    // Check for nvme ana multipath support and generate labels.
    let mut csi_labels = HashMap::new();
    let nvme_enabled = utils::check_nvme_core_ana()?;
    csi_labels.insert(utils::csi_node_nvme_ana(), nvme_enabled.to_string());

    // If running in k8s, label the nodes with generated labels.
    let node_name = matches.get_one::<String>("node-name").unwrap();
    if platform::current_platform_type() == platform::PlatformType::K8s {
        let kube_client = kube::Client::try_default().await?;
        check_ana_and_label_node(&kube_client, node_name, nvme_enabled).await?;
    }

    let conn_fallback = matches.get_flag("nvme-connect-fallback");
    // Check and store if this initiator node has an RDMA device so that nvme connect over RDMA
    // can be done. If this node is also an io-engine node with rdma enabled and working,
    // then this check will always set capability true.
    let ibv_output = tokio::process::Command::new("ibv_devinfo")
        .arg("-l")
        .output()
        .await;

    let hca_present = match &ibv_output {
        Ok(okstdout) if okstdout.status.success() => {
            // In an unlikely case string from utf8 fails, err towards incapability.
            let outstr =
                String::from_utf8(okstdout.stdout.clone()).unwrap_or_else(|_| "0 HCA".into());
            !outstr.starts_with("0 HCA")
        }
        Ok(_) | Err(_) => {
            error!("Error executing ibv_devinfo, or invalid command output. conn_fallback({conn_fallback:?}), {ibv_output:?}");
            false
        }
    };

    // The `nvme_rdma` kernel module has to be loaded for the initiator to
    // negotiate an RDMA transport at connect time; report both signals
    // independently to the control-plane so it can differentiate hardware
    // vs. software readiness when scheduling.
    let nvme_rdma_module_loaded = match crate::dev::nvmf::check_nvme_rdma_module() {
        Ok(()) => true,
        Err(error) => {
            if hca_present {
                warn!(
                    "host node has rdma hardware but nvme_rdma kernel module is not \
                    loaded, treating as rdma incapable. \
                    conn_fallback({conn_fallback:?}), error: {error}"
                );
            }
            false
        }
    };

    // Existing initiator-side RDMA gate: only attempt RDMA connect when both
    // hardware and kernel module are ready.
    let cap = hca_present && nvme_rdma_module_loaded;
    if cap {
        info!("host node rdma capable. conn_fallback({conn_fallback:?})");
    } else if !hca_present {
        info!("host node is not rdma capable (no HCA). conn_fallback({conn_fallback:?})");
    }
    let _ = RDMA_CONNECT_CHECK.set((conn_fallback, cap));

    // Transport capabilities forwarded to the control-plane at registration so
    // volume placement / mount decisions can take them into account. Reports
    // hardware and kernel-module readiness independently so the CP can
    // differentiate them.
    let transport_caps = Some(
        stor_port::types::v0::openapi::models::TransportCaps::new_all(
            hca_present,
            nvme_rdma_module_loaded,
            nvme_enabled,
        ),
    );

    let current = freeze_dir()?;
    if let Err(error) = cleanup_previous_boots(current) {
        warn!(%error, "Failed to scan previous boots for stale freeze records");
    }

    // Remove stale CSI socket from previous instance if there is any.
    match fs::remove_file(csi_socket) {
        Ok(_) => info!("Removed stale CSI socket {csi_socket}"),
        Err(err) => {
            if err.kind() != ErrorKind::NotFound {
                anyhow::bail!("Error removing stale CSI socket {csi_socket}: {err}");
            }
        }
    }

    // Build REST API configuration once, shared by all clients.
    let rest_config = match matches.get_one::<String>("rest-endpoint") {
        Some(endpoint) => {
            use stor_port::types::v0::openapi::clients::tower::{
                configuration::{ClientSecurity, TlsMode},
                Url,
            };

            let url = Url::parse(endpoint)
                .map_err(|e| anyhow::anyhow!("Invalid REST endpoint URL {endpoint}: {e}"))?;
            let tls = TlsMode::new(
                matches.get_one::<PathBuf>("tls-ca-file"),
                matches.get_one::<PathBuf>("tls-cert-file"),
                matches.get_one::<PathBuf>("tls-key-file"),
            )
            .map_err(|e| anyhow::anyhow!("Failed to create TLS configuration: {e}"))?;
            let security =
                ClientSecurity::try_new(&matches.get_one::<PathBuf>("jwt").cloned(), tls)
                    .map_err(|e| anyhow::anyhow!("Failed to read JWT file: {e}"))?;

            let config = stor_port::types::v0::openapi::clients::tower::Configuration::builder()
                .with_timeout(std::time::Duration::from_secs(10))
                .with_concurrency_limit(Some(10))
                .with_client_security(Some(security))
                .build_url(url)
                .map_err(|e| anyhow::anyhow!("Failed to create openapi configuration: {e:?}"))?;

            info!("REST API client configured for endpoint {endpoint}");
            Some(config)
        }
        None => None,
    };

    // Initialize the rest api client.
    let client = rest_config
        .as_ref()
        .map(|cfg| AppNodesClientWrapper::new(cfg.clone()));

    let registration_enabled = matches.get_flag("enable-registration");

    // Parse instance and grpc endpoints from the command line arguments and validate.
    let grpc_sock_addr = validate_endpoints(&matches, registration_enabled)?;

    let kubelet_path = matches.get_one::<String>("kubelet-path").unwrap();

    // The TLS configuration of the internal node plugin gRPC server.
    let grpc_tls = grpc::tls::TlsConfig::new(
        matches.get_one::<PathBuf>("grpc-tls-ca-file").cloned(),
        matches.get_one::<PathBuf>("grpc-tls-cert-file").cloned(),
        matches.get_one::<PathBuf>("grpc-tls-key-file").cloned(),
    )?;
    let grpc_tls = grpc_tls.enabled().then_some(grpc_tls);
    let grpc_auto_tls = matches.get_flag("grpc-auto-tls");

    // Start the CSI server, node plugin grpc server and registration loop if registration is
    // enabled.
    *crate::config::config().nvme_as_mut() = TryFrom::try_from(&matches)?;
    let (csi, grpc, registration) = tokio::join!(
        CsiServer::run(csi_socket, &matches, &rest_config)?,
        NodePluginGrpcServer::run(
            grpc_sock_addr,
            kubelet_path.to_owned(),
            grpc_tls,
            grpc_auto_tls
        ),
        run_registration_loop(
            node_name.clone(),
            grpc_sock_addr.to_string(),
            Some(csi_labels),
            transport_caps,
            &client,
            registration_enabled
        )
    );
    vec![csi, grpc, registration].into_iter().collect()
}

struct CsiServer {}

impl CsiServer {
    fn run(
        csi_socket: &str,
        cli_args: &clap::ArgMatches,
        rest_config: &Option<stor_port::types::v0::openapi::clients::tower::Configuration>,
    ) -> anyhow::Result<impl Future<Output = anyhow::Result<()>>> {
        let node_name = cli_args.get_one::<String>("node-name").expect("required");
        let node_selector = csi_driver::csi_node_selector_parse(
            cli_args
                .get_many::<String>("node-selector")
                .map(|s| s.map(|s| s.as_str())),
        )?;

        let incoming = {
            let uds = UnixListener::bind(csi_socket).unwrap();
            info!("CSI plugin bound to {csi_socket}");

            // Change permissions on CSI socket to allow non-privileged clients to access it
            // to simplify testing.
            if let Err(error) = fs::set_permissions(
                csi_socket,
                std::os::unix::fs::PermissionsExt::from_mode(0o777),
            ) {
                error!("Failed to change permissions for CSI socket: {error:?}");
            } else {
                debug!("Successfully changed file permissions for CSI socket");
            }
            UnixListenerStream::new(uds)
        };

        let vol_client = match rest_config {
            Some(cfg) if cli_args.get_flag("enable-rest") => {
                Some(VolumesClientWrapper::new(cfg.clone()))
            }
            _ => {
                tracing::warn!("The rest client is not enabled - functionality may be limited");
                None
            }
        };

        let node = Node::new(
            node_name.into(),
            node_selector,
            probe_filesystems(),
            vol_client,
        );
        let node_name = node_name.to_string();
        Ok(async move {
            Server::builder()
                .add_service(NodeServer::new(node))
                .add_service(IdentityServer::new(Identity {}))
                .add_service(NvmeOperationsServer::new(NvmeOperationsSvc::new(node_name)))
                .serve_with_incoming_shutdown(incoming, Shutdown::wait())
                .await
                .map_err(|error| {
                    use stor_port::transport_api::ErrorChain;
                    error!(error = error.full_string(), "CsiServer failed");
                    error.into()
                })
        })
    }
}

/// Gets the nvme ana multipath parameter and sets on the node as a label.
async fn check_ana_and_label_node(
    client: &kube::client::Client,
    node_name: &str,
    nvme_enabled: bool,
) -> anyhow::Result<()> {
    let nvme_enabled = nvme_enabled.to_string();
    let node_patch = json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "labels": {
                utils::csi_node_nvme_ana(): nvme_enabled,
            },
        },
    });
    patch_k8s_node(client, node_name, &node_patch).await?;
    Ok(())
}

/// Validate that the grpc endpoint is valid.
fn validate_endpoints(
    matches: &clap::ArgMatches,
    registration_enabled: bool,
) -> anyhow::Result<SocketAddr> {
    let grpc_endpoint = matches.get_one::<String>("grpc-endpoint");
    let grpc_ip = matches.get_one::<IpAddr>("grpc-ip");
    let grpc_port = matches.get_one::<u16>("grpc-port");
    let grpc_endpoint_socket_addr = match grpc_endpoint {
        None => SocketAddr::new(
            *grpc_ip.expect("grpc-ip must be provided if grpc-endpoint is missing"),
            *grpc_port.expect("grpc-port must be provided if grpc-endpoint is missing"),
        ),
        Some(grpc_endpoint) => {
            let grpc_endpoint = if grpc_endpoint.contains(':') {
                grpc_endpoint.to_string()
            } else {
                format!("{grpc_endpoint}:{GRPC_PORT}")
            };
            SocketAddr::from_str(&grpc_endpoint)?
        }
    };
    // Should not allow using an unspecified ip if registration is enabled as grpc endpoint gets
    // sent in registration request.
    if registration_enabled && grpc_endpoint_socket_addr.ip().is_unspecified() {
        return Err(anyhow::format_err!(
            "gRPC endpoint: `[::]`/`0.0.0.0` is not allowed if registration is enabled"
        ));
    }
    Ok(grpc_endpoint_socket_addr)
}
