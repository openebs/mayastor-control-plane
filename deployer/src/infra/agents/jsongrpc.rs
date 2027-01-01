use crate::{
    build_error,
    infra::{async_trait, Builder, ComponentAction, Error, JsonGrpcAgent, StartOptions},
};
use composer::Binary;
use grpc::operations::jsongrpc::client::JsonGrpcClient;
use std::str::FromStr;

#[async_trait]
impl ComponentAction for JsonGrpcAgent {
    fn configure(&self, options: &StartOptions, cfg: Builder) -> Result<Builder, Error> {
        let name = "jsongrpc";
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

        // The jsongrpc agent's CoreClient enables TLS based on the core gRPC URI scheme (https),
        // so the scheme must match how the core server was started, otherwise the client and
        // server disagree on TLS (e.g. "received corrupt message of type InvalidContentType").
        let grpc_scheme = if options.no_grpc_tls { "http" } else { "https" };
        let core_grpc = format!("{grpc_scheme}://{}:50051/", options.host("core"));
        binary = binary.with_args(vec!["--core-grpc", &core_grpc]);

        if !options.no_grpc_tls {
            binary = binary.with_arg("--grpc-auto-tls");
            if options.grpc_enforce_tls {
                binary = binary.with_arg("--grpc-enforce-tls");
            }
        }

        if let Some(size) = &options.otel_max_batch_size {
            binary = binary.with_env("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", size);
        }
        Ok(cfg.add_container_bin(name, options.fips_env(binary)))
    }
    async fn start(
        &self,
        _options: &StartOptions,
        cfg: &crate::ComposeTestNt,
    ) -> Result<(), Error> {
        cfg.start("jsongrpc").await?;
        Ok(())
    }
    async fn wait_on(
        &self,
        options: &StartOptions,
        cfg: &crate::ComposeTestNt,
    ) -> Result<(), Error> {
        let ip = cfg.container_ip("jsongrpc");
        let scheme = if options.no_grpc_tls { "http" } else { "https" };
        let uri = tonic::transport::Uri::from_str(&format!("{scheme}://{ip}:50052")).unwrap();
        let timeout = grpc::context::TimeoutOptions::new()
            .with_req_timeout(std::time::Duration::from_millis(5));
        let json_grpc = JsonGrpcClient::new(uri, Some(timeout.with_max_retries(Some(10)))).await;
        json_grpc.wait_ready(None).await.map_err(|_| {
            let error = "Failed to wait for jsongrpc service to get ready";
            std::io::Error::new(std::io::ErrorKind::TimedOut, error)
        })?;
        Ok(())
    }
}
