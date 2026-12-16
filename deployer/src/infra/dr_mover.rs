//! The dr mover beside each io-engine, as the io-engine pod runs one.

use crate::{
    build_error,
    infra::{Builder, Error, StartOptions},
};
use composer::Binary;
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

/// Add the mover beside the io-engine `engine`, in its network namespace: the mover is at
/// the engine's address, which is where agent-dr looks for it.
pub(crate) fn configure(
    options: &StartOptions,
    cfg: Builder,
    engine: &str,
) -> Result<Builder, Error> {
    let (host, dir) = socket_dir(engine)?;
    let mut binary = Binary::from_dbg(BINARY)
        .with_args(vec!["--engine-socket", &socket()])
        .with_bind(&host, dir);

    // agent-dr dials a mover over TLS exactly when it serves its own over TLS.
    if !options.no_grpc_tls {
        binary = binary.with_arg("--grpc-auto-tls");
    }
    if let Some(env) = &options.agents_env {
        for kv in env {
            binary = binary.with_env(kv.key.as_str(), kv.value.as_str().as_ref());
        }
    }
    if cfg.container_exists("jaeger") {
        let jaeger = format!("jaeger.{}", cfg.get_name());
        binary = binary.with_args(vec!["--jaeger", &jaeger]);
    }

    let spec = composer::ContainerSpec::from_binary(&name(engine), options.fips_env(binary))
        .with_network_of(engine);
    Ok(cfg.add_container_spec(spec))
}

/// Wait for the mover beside `engine` to take connections.
pub(crate) async fn wait_on(cfg: &crate::ComposeTestNt, engine: &str) -> Result<(), Error> {
    let ip = IpAddr::from(*cfg.container_ip_as_ref(engine));
    let mover = SocketAddr::new(ip, DEFAULT_DR_MOVER_PORT);
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(mover).await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    Err(format!("the dr mover beside '{engine}' is not taking connections on {mover}").into())
}
