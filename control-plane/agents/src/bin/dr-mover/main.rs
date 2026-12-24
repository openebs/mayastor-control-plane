//! The dr mover: moves a volume's data between the io-engine beside it and the dr store.
//!
//! One runs beside every io-engine, in the io-engine pod, and reaches the engine over the
//! unix socket that serves the engine's snapshot rebuild and nothing else. It registers with
//! agent-dr, saying which node it is on and where it serves, renews that for as long as it
//! runs, and deregisters when it stops. agent-dr never moves bytes: it starts a job on the
//! mover on the right node and follows it, and the job runs until it ends, whoever is
//! following it.
//!
//! The mover is shared by every relationship on its node, so each job brings the store it is
//! for, and usually the keys to sign with. A job without keys signs with the mover's own
//! credentials, whatever its environment gives it.

mod jobs;
mod mover;

use agents::Service;
use clap::Parser;
use grpc::operations::dr_mover::{
    registry::MoverRegistryClient,
    server::MoverServer,
    traits::{MoverEndpoint, MoverRegistryOperations},
};
use jobs::Jobs;
use mover::Mover;
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use stor_port::types::v0::transport::NodeId;
use tracing::info;
use utils::{
    package_description,
    tracing_telemetry::{FmtLayer, FmtStyle, KeyValue},
    version_info_string, DEFAULT_DR_AGENT_CLIENT_ADDR, DEFAULT_DR_MOVER_PORT,
};

/// How soon a registration that failed is tried again.
const REGISTER_RETRY: Duration = Duration::from_secs(2);

#[derive(Debug, Parser)]
#[structopt(name = package_description!(), version = version_info_string!())]
struct Cli {
    /// IP address for the mover to serve its jobs on, which it registers with agent-dr as where
    /// to reach it: so a specific one, not an unspecified address.
    #[clap(long)]
    grpc_ip: IpAddr,

    /// Port for the mover to serve its jobs on.
    #[clap(long, default_value_t = DEFAULT_DR_MOVER_PORT)]
    grpc_port: u16,

    /// The node this mover is on: the id the io-engine beside it registers with.
    #[clap(long, short = 'N')]
    node_name: NodeId,

    /// agent-dr's gRPC URL, which the mover registers with. https verifies agent-dr with the
    /// CA bundle when one is given, and trusts an auto-TLS agent-dr otherwise.
    #[clap(long, default_value = DEFAULT_DR_AGENT_CLIENT_ADDR)]
    agent_dr: http::Uri,

    /// Path to the CA bundle used to authenticate agent-dr, both as the mover's one client and
    /// as the server it registers with.
    #[clap(long = "grpc-tls-ca-file")]
    grpc_tls_ca_file: Option<PathBuf>,
    /// Path to the TLS certificate the mover serves with, and presents to agent-dr.
    #[clap(long = "grpc-tls-cert-file", requires = "grpc_tls_key_file")]
    grpc_tls_cert_file: Option<PathBuf>,
    /// Path to the TLS private key the mover serves with, and presents to agent-dr.
    #[clap(long = "grpc-tls-key-file", requires = "grpc_tls_cert_file")]
    grpc_tls_key_file: Option<PathBuf>,
    /// Auto-generate an ephemeral self-signed certificate to serve with.
    #[clap(long = "grpc-auto-tls", conflicts_with_all = ["grpc_tls_ca_file", "grpc_tls_cert_file", "grpc_tls_key_file"])]
    grpc_auto_tls: bool,

    /// The unix socket the io-engine beside this mover serves its snapshot rebuild on.
    #[clap(long)]
    engine_socket: PathBuf,

    /// How long an ended job is kept, for its end to be watched, before it is forgotten.
    #[clap(long, default_value = "10m")]
    job_retention: humantime::Duration,

    /// Sends opentelemetry spans to the Jaeger endpoint agent.
    #[clap(long, short)]
    jaeger: Option<String>,

    /// Add process service tags to the traces.
    #[clap(short, long, env = "TRACING_TAGS", value_delimiter=',', value_parser = utils::tracing_telemetry::parse_key_value)]
    tracing_tags: Vec<KeyValue>,

    /// Formatting style to be used while logging.
    #[clap(default_value = FmtStyle::Pretty.as_ref(), short, long)]
    fmt_style: FmtStyle,

    /// Enable ansi colors for logs.
    #[clap(long, default_value_t = true, action = clap::ArgAction::Set)]
    ansi_colors: bool,

    /// Crypto options.
    #[clap(flatten)]
    crypto: utils::CryptoArgs,
}

impl Cli {
    fn grpc_endpoint(&self) -> SocketAddr {
        SocketAddr::new(self.grpc_ip, self.grpc_port)
    }

    fn grpc_tls(&self) -> anyhow::Result<Option<grpc::tls::TlsConfig>> {
        if self.grpc_tls_ca_file.is_some() && self.grpc_tls_cert_file.is_none() {
            anyhow::bail!(
                "a TLS-enabled dr mover requires both gRPC TLS certificate and private key files"
            );
        }
        let tls = grpc::tls::TlsConfig::new(
            self.grpc_tls_ca_file.clone(),
            self.grpc_tls_cert_file.clone(),
            self.grpc_tls_key_file.clone(),
        )?;
        Ok(tls.enabled().then_some(tls))
    }
}

fn initialize_tracing(args: &Cli) {
    utils::tracing_telemetry::TracingTelemetry::builder()
        .with_writer(FmtLayer::Stdout)
        .with_style(args.fmt_style)
        .with_colours(args.ansi_colors)
        .with_jaeger(args.jaeger.clone())
        .with_tracing_tags(args.tracing_tags.clone())
        .init("dr-mover");
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    utils::print_package_info!();
    let cli = Cli::parse();
    cli.crypto.init()?;
    println!("Using options: {cli:?}");
    initialize_tracing(&cli);

    let endpoint = cli.grpc_endpoint();
    if endpoint.ip().is_unspecified() {
        anyhow::bail!("--grpc-ip is where agent-dr reaches this mover: {endpoint} is nowhere");
    }
    let grpc_tls = cli.grpc_tls()?;
    if grpc_tls.is_some() && cli.agent_dr.scheme_str() != Some("https") {
        anyhow::bail!("a TLS-enabled agent-dr client requires an https:// URL");
    }
    let registry = match grpc_tls.clone() {
        Some(tls) => MoverRegistryClient::new_with_tls(cli.agent_dr.clone(), None, tls).await?,
        None => MoverRegistryClient::new(cli.agent_dr.clone(), None).await,
    };
    let registration = MoverEndpoint {
        node: cli.node_name.clone(),
        endpoint,
    };
    let mover = Mover::new(cli.engine_socket.clone());
    let jobs = Jobs::new(Arc::new(mover), cli.job_retention.into());
    let service =
        Service::builder().with_service(MoverServer::new(Arc::new(jobs)).into_grpc_server());

    info!(%endpoint, engine = %cli.engine_socket.display(), "Starting dr mover server");
    let serve = async {
        match (cli.grpc_auto_tls, grpc_tls) {
            (true, None) => service.run_auto_tls_err(endpoint, false).await,
            (true, Some(_)) => unreachable!("clap prevents combining gRPC TLS files and auto TLS"),
            (false, Some(tls)) => service.run_tls_err(endpoint, tls, false).await,
            (false, None) => service.run_err(endpoint).await,
        }
    };
    let result = tokio::select! {
        result = serve => result,
        never = register(&registry, &registration) => match never {},
    };
    // Served until a shutdown: the mover is going away, so it says so rather than leave
    // agent-dr dialling an address nothing serves.
    if let Err(error) = registry.deregister(&registration.node, None).await {
        tracing::error!(%error, "Failed to deregister from agent-dr");
    }
    utils::tracing_telemetry::flush_traces();

    Ok(result?)
}

/// Register with agent-dr as `mover`, and renew it as often as agent-dr asks, for as long as
/// the mover runs.
async fn register(
    registry: &MoverRegistryClient,
    mover: &MoverEndpoint,
) -> std::convert::Infallible {
    // Logged once a failure starts and once it ends, rather than on every attempt.
    let mut failing = false;
    let mut registered = false;
    loop {
        let wait = match registry.register(mover, None).await {
            Ok(renew) => {
                if !registered || failing {
                    info!(node = %mover.node, endpoint = %mover.endpoint, "Registered with agent-dr");
                }
                registered = true;
                failing = false;
                renew
            }
            Err(error) => {
                if !failing {
                    tracing::warn!(%error, "Failed to register with agent-dr, retrying");
                }
                failing = true;
                REGISTER_RETRY
            }
        };
        tokio::time::sleep(wait).await;
    }
}
