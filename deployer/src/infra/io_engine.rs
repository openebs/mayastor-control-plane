use crate::infra::{
    async_trait, dr_mover, grpc_mtls::GrpcMtls, Builder, ComponentAction, Error, IoEngine,
    StartOptions,
};
use composer::{Binary, ContainerSpec};
use rpc::io_engine::{IoEngineApiVersion, RpcHandle};
use std::net::{IpAddr, SocketAddr};
use stor_port::types::v0::openapi::apis::Uuid;
use utils::DEFAULT_GRPC_REGISTRATION_CLIENT_ADDR;

#[async_trait]
impl ComponentAction for IoEngine {
    fn configure(&self, options: &StartOptions, cfg: Builder) -> Result<Builder, Error> {
        let mut cfg = cfg;
        let host_tmp = crate::host_tmp()?;
        let mtls = GrpcMtls::from_options(options)?;
        if options.dr {
            dr_mover::build(options)?;
        }
        for i in 0..options.io_engines + options.idle_io_engines {
            let io_engine_socket =
                format!("{}:10124", cfg.next_ip_for_name(&Self::name(i, options))?);
            let name = Self::name(i, options);
            let reg_name = Self::idle_name(i, options);

            let ptpl_dir = format!("{}/{}", Self::ptpl().1, name);

            let binary = match options.prev_io_engine() {
                (_, Some(prev_bin)) if i < options.io_engines => Some(prev_bin.clone()),
                (Some(_), _) if i < options.io_engines => None,
                _ if i < options.io_engines && options.idle_io_engines > 0 => None,
                _ => options.io_engine_bin.clone(),
            };

            let mut spec = if let Some(binary) = binary {
                ContainerSpec::from_binary(&name, options.fips_env(Binary::from_path(&binary)))
                    .with_bind_binary_dir(true)
            } else {
                let image = match options.prev_io_engine() {
                    (Some(prev_image), _) if i < options.io_engines => prev_image,
                    _ => &options.io_engine_image,
                };
                ContainerSpec::from_image(&name, image)
                    .with_pull_policy(options.image_pull_policy.clone())
            }
            .with_args(vec!["-N", &reg_name])
            .with_args(vec!["-g", &io_engine_socket])
            .with_args(vec!["-R", DEFAULT_GRPC_REGISTRATION_CLIENT_ADDR])
            .with_args(vec![
                "--api-versions".to_string(),
                IoEngineApiVersion::vec_to_str(options.io_engine_api_versions.clone()),
            ])
            .with_env(
                "POOL_IO_ERROR_THRESHOLD",
                &options.pool.io_error_threshold.to_string(),
            )
            .with_args(vec!["-r", format!("/host/tmp/{reg_name}.sock").as_str()])
            .with_args(vec!["--ptpl-dir", &ptpl_dir])
            .with_env("MAYASTOR_NVMF_HOSTID", Uuid::new_v4().to_string().as_str())
            .with_env("NEXUS_NVMF_RESV_ENABLE", "1")
            .with_env("NEXUS_NVMF_ANA_ENABLE", "1")
            .with_env("NVMF_TGT_CRDT", "0")
            .with_env("ENABLE_SNAPSHOT_REBUILD", "true")
            .with_bind(&host_tmp, "/host/tmp")
            .with_bind("/var/run/dpdk", "/var/run/dpdk")
            .with_env("MAYASTOR_HB_INITIAL_INTERVAL", "50ms"); // we're starting the io-engine eagerly, so core may not be up yet

            if let Some(mtls) = &mtls {
                spec = mtls.bind(spec).with_args(GrpcMtls::args(&name));
            } else if !options.no_grpc_tls {
                // In a mixed fleet (a plaintext -> TLS rollout) the regular io-engines can be the
                // old, plaintext release while the idle io-engines are the new, TLS one that takes
                // over.
                let is_regular = i < options.io_engines;
                let auto_tls = !(is_regular && options.io_engine_no_grpc_tls);
                spec = spec.with_env("GRPC_AUTO_TLS", if auto_tls { "true" } else { "false" });
            }

            if options.mount_host_dev_udev {
                spec = spec
                    .with_bind("/dev", "/dev")
                    .with_bind("/run/udev", "/run/udev");
            }

            if options.io_engine_delay {
                spec = spec.with_env("MAYASTOR_DELAY", "true");
            } else if !options.io_engine_isolate || options.io_engine_interrupt {
                spec = spec.with_env("ENABLE_INTERRUPT_MODE", "true")
            }

            let core_list = match options.io_engine_isolate {
                true => {
                    let cores = 1.max(options.io_engine_cores);
                    let initial = i * cores;
                    initial..initial + cores
                }
                false => 0..options.io_engine_cores,
            }
            .map(|c| c.to_string())
            .collect::<Vec<_>>()
            .join(",");
            if !core_list.is_empty() {
                spec = spec.with_args(vec!["-l", core_list.as_str()]);
            }

            if let Some(env) = &options.io_engine_env {
                for kv in env {
                    spec = spec.with_env(kv.key.as_str(), kv.value.as_str().as_ref());
                }
            }

            if !options.io_engine_devices.is_empty() {
                spec = spec.with_privileged(Some(true));
                for device in options.io_engine_devices.iter() {
                    spec = spec.with_bind(device, device);
                }
            }

            if options.developer_delayed {
                spec = spec.with_env("DEVELOPER_DELAYED", "1");
            }

            if !options.no_etcd && !options.io_engine_no_pstor {
                let etcd = format!("etcd.{}:2379", options.cluster_label.name());
                spec = spec.with_args(vec!["-p", &etcd]);
            }

            if options.eventing {
                let nats_server_url = "nats://nats:4222";
                spec = spec.with_args(vec!["--events-url", nats_server_url]);
            }

            // As in the io-engine pod, a dr mover runs beside each io-engine and reaches it
            // over a socket in a directory only the two share. The engine is not told the
            // socket yet: it serves none until its snapshot rebuild stream is there.
            let mover = options.dr && i < options.io_engines;
            if mover {
                let (host, dir) = dr_mover::socket_dir(&name)?;
                spec = spec.with_bind(&host, dir);
            }

            cfg = cfg.add_container_spec(spec);
            if mover {
                cfg = dr_mover::configure(options, cfg, &name)?;
            }
        }
        Ok(cfg)
    }
    async fn start(&self, options: &StartOptions, cfg: &crate::ComposeTestNt) -> Result<(), Error> {
        let io_engines = (0..options.io_engines)
            .map(|i| async move { cfg.start(&Self::name(i, options)).await });
        futures::future::try_join_all(io_engines).await?;
        if options.dr {
            // Each after its io-engine, whose network namespace it joins.
            let movers = (0..options.io_engines)
                .map(|i| async move { cfg.start(&dr_mover::name(&Self::name(i, options))).await });
            futures::future::try_join_all(movers).await?;
        }
        Ok(())
    }
    async fn wait_on(
        &self,
        options: &StartOptions,
        cfg: &crate::ComposeTestNt,
    ) -> Result<(), Error> {
        let mtls = GrpcMtls::from_options(options)?;
        for i in 0..options.io_engines {
            let name = Self::name(i, options);
            let container_ip = cfg.container_ip_as_ref(&name);
            let socket = SocketAddr::new(IpAddr::from(*container_ip), 10124);
            let tls = !options.no_grpc_tls;
            let enforce_tls = options.grpc_enforce_tls;
            let mtls = mtls.clone();
            let connector = move |endpoint: tonic::transport::Endpoint| {
                let mtls = mtls.clone();
                async move {
                    if let Some(mtls) = mtls {
                        return mtls.io_connect(endpoint).await;
                    }
                    if !tls {
                        return grpc::tls::io_connect(endpoint, false).await;
                    }
                    // The io-engine may not be TLS-capable (e.g. an older binary that ignores
                    // GRPC_AUTO_TLS and serves plaintext). Unless TLS is enforced, fall back to
                    // a plaintext connection when the TLS handshake fails.
                    match grpc::tls::io_connect(endpoint.clone(), true).await {
                        Ok(channel) => Ok(channel),
                        Err(error) if enforce_tls => Err(error),
                        Err(_) => grpc::tls::io_connect(endpoint, false).await,
                    }
                }
            };
            // Readiness probe: connect and ping. The connection handshake (including TLS) can
            // succeed while the io-engine is still coming up, after which the first request may
            // see a transient error (e.g. the freshly established h2 connection being reset during
            // heavy startup). Reconnect and retry the ping until it succeeds or we run out of
            // attempts, rather than failing the whole cluster start on a single startup hiccup.
            let mut attempts = 100;
            loop {
                let ping = async {
                    let mut hdl = RpcHandle::connect(
                        options.latest_io_api_version(),
                        &name,
                        socket,
                        100,
                        tokio::time::sleep,
                        connector.clone(),
                    )
                    .await?;
                    hdl.ping().await.map_err(|error| error.to_string())
                }
                .await;
                match ping {
                    Ok(()) => break,
                    Err(error) => {
                        attempts -= 1;
                        if attempts == 0 {
                            return Err(
                                format!("Failed to ping io-engine '{name}': {error}").into()
                            );
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }
        for i in 0..options.io_engines {
            let name = Self::name(i, options);
            if i == 0 {
                let rm = match options.io_engine_bin.is_some() {
                    true => Binary::which("rm").unwrap(),
                    false => "rm".to_string(),
                };
                cfg.exec(&name, vec![rm.as_str(), "-rf", Self::ptpl().1])
                    .await?;
            }
            super::CoreAgent::wait_node_online(cfg, options, &name).await?;
            if options.dr {
                dr_mover::wait_on(cfg, &name).await?;
            }
        }
        Ok(())
    }
}

impl IoEngine {
    /// Get the `IoEngine` container and node name.
    pub fn name(i: u32, _options: &StartOptions) -> String {
        format!("io-engine-{}", i + 1)
    }
    fn idle_name(i: u32, options: &StartOptions) -> String {
        let index = if options.idle_io_engines == 0 {
            i + 1
        } else {
            (i % options.idle_io_engines) + 1
        };
        format!("io-engine-{index}")
    }
    pub fn nqn(i: u32, options: &StartOptions) -> String {
        format!(
            "{}:{}",
            utils::constants::nvme_initiator_nqn_prefix(),
            Self::name(i, options)
        )
    }
    /// Get the persistent reservation base path for host and container.
    pub fn ptpl() -> (&'static str, &'static str) {
        ("/tmp/ptpl", "/host/tmp/ptpl")
    }
}
