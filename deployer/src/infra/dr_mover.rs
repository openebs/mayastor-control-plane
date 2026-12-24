//! The dr mover beside each io-engine, as the io-engine pod runs one.

use crate::{
    build_error,
    infra::{agents::dr, Builder, Error, StartOptions},
};
use composer::Binary;
use grpc::operations::dr_mover::{registry::MoverRegistryClient, traits::MoverRegistryOperations};
use std::net::{IpAddr, SocketAddr};
use utils::DEFAULT_DR_MOVER_PORT;

/// The mover's binary, and the prefix of its containers' names.
const BINARY: &str = "dr-mover";
/// Where the engine's snapshot rebuild socket is, in both containers: a directory only the
/// two share, as a pod-local volume is.
const SOCKET_DIR: &str = "/var/run/dr";

/// The name of the mover beside the io-engine `engine`, numbered as it is.
pub(crate) fn name(engine: &str) -> String {
    match engine.strip_prefix("io-engine") {
        Some(index) => format!("{BINARY}{index}"),
        None => format!("{BINARY}-{engine}"),
    }
}

/// The engine's snapshot rebuild socket, as both containers see it.
pub(crate) fn socket() -> String {
    format!("{SOCKET_DIR}/engine.sock")
}

/// The host directory the io-engine `engine` and its mover share the socket through.
pub(crate) fn socket_dir(engine: &str) -> Result<(String, &'static str), Error> {
    let dir = format!("{}/dr/{engine}", crate::host_tmp()?);
    // Made here rather than by docker, which would make it root's.
    std::fs::create_dir_all(&dir)?;
    Ok((dir, SOCKET_DIR))
}

/// Build the mover, when the cluster builds what it runs.
pub(crate) fn build(options: &StartOptions) -> Result<(), Error> {
    if options.build {
        let status = std::process::Command::new("cargo")
            .args(["build", "-p", "agents", "--bin", BINARY])
            .status()?;
        build_error(&format!("the {BINARY}"), status.code())?;
    }
    Ok(())
}

/// Add the mover beside the io-engine `engine`, which registers as `node`. The mover has an
/// address of its own, which it registers with agent-dr.
pub(crate) fn configure(
    options: &StartOptions,
    cfg: Builder,
    engine: &str,
    node: &str,
) -> Result<Builder, Error> {
    let name = name(engine);
    let ip = cfg.next_ip_for_name(&name)?.to_string();
    let (host, dir) = socket_dir(engine)?;
    let mut binary = Binary::from_dbg(BINARY)
        .with_args(vec!["--engine-socket", &socket()])
        .with_bind(&host, dir)
        .with_args(vec!["--grpc-ip", &ip])
        .with_args(vec!["--node-name", node]);

    // agent-dr serves over TLS, and dials a mover over it, exactly when the cluster's gRPC
    // is TLS.
    let scheme = scheme(options);
    if !options.no_grpc_tls {
        binary = binary.with_arg("--grpc-auto-tls");
    }
    let agent_dr = format!("{scheme}://{}:{}", dr::CONTAINER, dr::GRPC_PORT);
    binary = binary.with_args(vec!["--agent-dr", &agent_dr]);
    if let Some(env) = &options.agents_env {
        for kv in env {
            binary = binary.with_env(kv.key.as_str(), kv.value.as_str().as_ref());
        }
    }
    if cfg.container_exists("jaeger") {
        let jaeger = format!("jaeger.{}", cfg.get_name());
        binary = binary.with_args(vec!["--jaeger", &jaeger]);
    }

    Ok(cfg.add_container_bin(&name, options.fips_env(binary)))
}

/// Wait for the mover beside `engine`, which registers as `node`, to take connections and to
/// be registered with agent-dr where it takes them.
pub(crate) async fn wait_on(
    cfg: &crate::ComposeTestNt,
    options: &StartOptions,
    engine: &str,
    node: &str,
) -> Result<(), Error> {
    let ip = IpAddr::from(*cfg.container_ip_as_ref(&name(engine)));
    let mover = SocketAddr::new(ip, DEFAULT_DR_MOVER_PORT);
    let agent_dr = format!(
        "{}://{}:{}",
        scheme(options),
        cfg.container_ip(dr::CONTAINER),
        dr::GRPC_PORT
    );
    let timeout = grpc::context::TimeoutOptions::new()
        .with_req_timeout(std::time::Duration::from_millis(100));
    let registry =
        MoverRegistryClient::new(agent_dr.parse().expect("a well-formed uri"), timeout).await;
    // A mover that started before agent-dr retries its registration every few seconds.
    for _ in 0..200 {
        let registered = registry.get(&node.into(), None).await;
        if registered.is_ok_and(|spec| spec.endpoint == mover)
            && tokio::net::TcpStream::connect(mover).await.is_ok()
        {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    Err(format!("the dr mover beside '{engine}' is not registered with agent-dr at {mover}").into())
}

/// How the cluster's gRPC is served: over TLS unless it is off.
fn scheme(options: &StartOptions) -> &'static str {
    match options.no_grpc_tls {
        true => "http",
        false => "https",
    }
}
