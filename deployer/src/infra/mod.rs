pub(crate) mod agents;
#[path = "csi-driver/mod.rs"]
pub(crate) mod csi_driver;
pub mod dns;
mod elastic;
mod empty;
mod etcd;
mod fio_spdk;
pub mod grpc_mtls;
mod io_engine;
mod jaeger;
mod kibana;
pub mod nats;
mod rest;
mod rustfs;
mod rwx_vm;
pub mod s3;

use crate::ComposeTestNt;

use super::StartOptions;
use async_trait::async_trait;

use clap::Parser;
use composer::{Builder, BuilderConfigure, ComposeTest};
use futures::future::{join_all, try_join_all};
use paste::paste;
use std::{cmp::Ordering, collections::HashMap, convert::TryFrom, str::FromStr};
use strum_macros::{Display, VariantNames};

/// Error type used by the deployer.
pub type Error = Box<dyn std::error::Error>;

#[macro_export]
macro_rules! impl_ctrlp_agents {
    ($($name:ident,)+) => {
        /// List of Control Plane Agents to deploy.
        #[derive(Debug, Clone)]
        pub struct ControlPlaneAgents(Vec<ControlPlaneAgent>);

        impl ControlPlaneAgents {
            /// Get inner vector of ControlPlaneAgent's.
            pub fn into_inner(self) -> Vec<ControlPlaneAgent> {
                self.0
            }
        }

        /// All the Control Plane Agents.
        /// concat_idents!($name, Agent)(concat_idents!($name, Agent)),
        #[derive(Debug, Clone, Parser, Display)]
        #[clap(about = "Control Plane Agents")]
        pub enum ControlPlaneAgent {
            Empty(Empty),
            $(
                $name($name),
            )+
        }
        impl ControlPlaneAgent {
            pub fn variants() -> Vec<&'static str> {
                vec![$(
                    stringify!($name).trim_end_matches("Agent"),
                )+]
            }
        }

        impl TryFrom<Vec<&str>> for ControlPlaneAgents {
            type Error = String;

            fn try_from(src: Vec<&str>) -> Result<Self, Self::Error> {
                let mut vec = vec![];
                for src in src {
                    vec.push(ControlPlaneAgent::from_str(src)?);
                }
                Ok(ControlPlaneAgents(vec))
            }
        }

        impl From<&ControlPlaneAgent> for Component {
            fn from(ctrlp_svc: &ControlPlaneAgent) -> Self {
                match ctrlp_svc {
                    ControlPlaneAgent::Empty(obj) => Component::Empty(obj.clone()),
                    $(ControlPlaneAgent::$name(obj) => Component::$name(obj.clone()),)+
                }
            }
        }

        paste! {
            impl FromStr for ControlPlaneAgent {
                type Err = String;

                fn from_str(source: &str) -> Result<Self, Self::Err> {
                    let name = source.trim().to_ascii_lowercase();
                    Ok(match format!("{}agent", name.trim_end_matches("agent")).as_str() {
                        "" => Self::Empty(Empty::default()),
                        "empty" => Self::Empty(Empty::default()),
                        $(stringify!([<$name:lower>]) => Self::$name($name::default()),)+
                        _ => return Err(format!(
                            "\"{}\" is an invalid type of agent! Available types: {:?}",
                            source,
                            Self::variants()
                        )),
                    })
                }
            }
        }
    };
    ($($name:ident), +) => {
        impl_ctrlp_agents!($($name,)+);
    };
}

pub fn build_error(name: &str, status: Option<i32>) -> Result<(), Error> {
    let make_error = |extra: &str| {
        let error = format!("Failed to build {name}: {extra}");
        std::io::Error::other(error)
    };
    match status {
        Some(0) => Ok(()),
        Some(code) => {
            let error = format!("exited with code {code}");
            Err(make_error(&error).into())
        }
        None => Err(make_error("interrupted by signal").into()),
    }
}

impl Components {
    /// Wait for the url endpoint to return success to a GET request with a default timeout.
    pub async fn wait_url(url: &str) -> Result<(), Error> {
        Self::wait_url_timeout(url, std::time::Duration::from_secs(20)).await
    }
    /// Wait for the url endpoint to return success to a GET request with a provided timeout.
    pub async fn wait_url_timeout(url: &str, timeout: std::time::Duration) -> Result<(), Error> {
        Self::wait_url_timeouts(url, timeout, std::time::Duration::from_millis(200)).await
    }
    /// Wait for the url endpoint to return success to a GET request with provided timeouts.
    pub async fn wait_url_timeouts(
        url: &str,
        total: std::time::Duration,
        each: std::time::Duration,
    ) -> Result<(), Error> {
        let start_time = std::time::Instant::now();
        let get_timeout = each;
        let timeout = total;
        loop {
            let request = reqwest::Client::new().get(url).timeout(get_timeout);
            match request.send().await {
                Ok(_) => {
                    return Ok(());
                }
                Err(error) => {
                    if std::time::Instant::now() > (start_time + timeout) {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::AddrNotAvailable,
                            format!("URL '{url}' not ready yet: '{error:?}'"),
                        )
                        .into());
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    /// Start all components and wait up to the provided timeout.
    pub async fn start_wait(
        &self,
        cfg: &ComposeTestNt,
        timeout: std::time::Duration,
    ) -> Result<(), Error> {
        match tokio::time::timeout(timeout, self.start_wait_inner(cfg)).await {
            Ok(result) => result,
            Err(_) => {
                let error = format!("Time out of {timeout:?} expired");
                Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error).into())
            }
        }
    }
    /// Start all components, in order, but don't wait for them.
    pub async fn start(&self, cfg: &ComposeTestNt) -> Result<(), Error> {
        self.pre_start(cfg)?;
        let mut last_done = None;
        for component in &self.0 {
            if let Some(last_done) = last_done {
                if component.boot_order() == last_done {
                    continue;
                }
            }
            let components = self
                .0
                .iter()
                .filter(|c| c.boot_order() == component.boot_order());

            let start_components = components.map(|component| async move {
                tracing::trace!(component=%component.to_string(), "Starting");
                component.start(&self.1, cfg).await
            });
            try_join_all(start_components).await?;
            last_done = Some(component.boot_order());
        }
        Ok(())
    }
    /// Start all components, in order. Then wait for all components with a wait between each
    /// component to make sure they start orderly.
    async fn start_wait_inner(&self, cfg: &ComposeTestNt) -> Result<(), Error> {
        self.pre_start(cfg)?;
        let mut last_done = None;

        for component in &self.0 {
            if let Some(last_done) = last_done {
                if component.boot_order() == last_done {
                    continue;
                }
            }
            let components = self
                .0
                .iter()
                .filter(|c| c.boot_order() == component.boot_order())
                .collect::<Vec<&Component>>();

            let wait_components = components
                .iter()
                .map(|c| async move { c.start(&self.1, cfg).await });
            try_join_all(wait_components).await?;
            self.wait_on_components(&components, cfg).await?;
            last_done = Some(component.boot_order());
        }
        Ok(())
    }
    #[allow(unused)]
    fn components_ordered(&self) -> HashMap<u32, Vec<&Component>> {
        let components = self.0.iter();
        components.fold(HashMap::<u32, Vec<&Component>>::new(), |mut acc, n| {
            acc.entry(n.boot_order())
                .and_modify(|e| e.push(n))
                .or_insert(vec![n]);
            acc
        })
    }
    /// Prepare what the components need before any of them is started: once the containers
    /// exist (so their IPs are known) the gRPC mTLS certificates can be issued.
    fn pre_start(&self, cfg: &ComposeTestNt) -> Result<(), Error> {
        if let Some(mtls) = grpc_mtls::GrpcMtls::from_options(&self.1)? {
            mtls.provision(&self.1, cfg)?;
        }
        Ok(())
    }
    pub fn shutdown_order(&self) -> Vec<Vec<String>> {
        todo!("Must get actual container names!")
    }

    /// Check whether core agent is being deployed.
    pub fn core_enabled(&self) -> bool {
        self.0.contains(&Component::CoreAgent(Default::default()))
    }

    /// The deployment start options.
    pub fn options(&self) -> &StartOptions {
        &self.1
    }
}

#[macro_export]
macro_rules! impl_component {
    ($($name:ident,$order:literal,)+) => {
        /// All the Control Plane Components.
        #[derive(Debug, Clone, Parser, Display, VariantNames, Eq, PartialEq)]
        #[clap(about = "Control Plane Components")]
        pub enum Component {
            $(
                $name($name),
            )+
        }

        impl Components {
            pub fn new(mut options: StartOptions) -> Components {
                // `--dr` is a shorthand for the dr agent and a store. The agent has to be
                // in the list here, because an agent is only a component if it is.
                if options.dr
                    && !options
                        .agents
                        .iter()
                        .any(|agent| matches!(agent, ControlPlaneAgent::DrAgent(_)))
                {
                    options
                        .agents
                        .push(ControlPlaneAgent::DrAgent(DrAgent::default()));
                }
                let components = options
                    .agents
                    .iter()
                    .map(Component::from)
                    .collect::<Vec<Component>>();

                let mut components = Components(components, options);
                $(components.push_generic_components(stringify!($name), $name::default().into());)+
                components.0.sort();
                components
            }
        }

        #[async_trait]
        impl ComponentAction for Component {
            fn configure(&self, options: &StartOptions, cfg: Builder) -> Result<Builder, Error> {
                let _trace = TraceFn::new(self, "configure");
                match self {
                    $(Self::$name(obj) => obj.configure(options, cfg),)+
                }
            }
            async fn start(&self, options: &StartOptions, cfg: &ComposeTestNt) -> Result<(), Error> {
                let _trace = TraceFn::new(self, "start");
                match self {
                    $(Self::$name(obj) => obj.start(options, cfg).await,)+
                }
            }
            async fn wait_on(&self, options: &StartOptions, cfg: &ComposeTestNt) -> Result<(), Error> {
                let _trace = TraceFn::new(self, "wait_on");
                match self {
                    $(Self::$name(obj) => obj.wait_on(options, cfg).await,)+
                }
            }
        }

        $(impl From<$name> for Component {
            fn from(from: $name) -> Component {
                Component::$name(from)
            }
        })+

        /// An individual Component.
        $(#[derive(Default, Debug, Clone, Parser, Eq, PartialEq)]
        pub struct $name {})+

        impl Component {
            fn boot_order(&self) -> u32 {
                match self {
                    $(Self::$name(_) => $order,)+
                }
            }
        }
    };
    ($($name:ident, $order:ident), +) => {
        impl_component!($($name,$order)+);
    };
}

/// Trait to manage a component startup sequence.
#[async_trait]
pub trait ComponentAction {
    fn configure(&self, options: &StartOptions, cfg: Builder) -> Result<Builder, Error>;
    async fn start(&self, options: &StartOptions, cfg: &ComposeTestNt) -> Result<(), Error>;
    async fn wait_on(&self, options: &StartOptions, cfg: &ComposeTestNt) -> Result<(), Error>;
}
/// List of Control Plane Components to deploy.
#[derive(Debug, Clone)]
pub struct Components(Vec<Component>, StartOptions);

/// Where the machine's uuid is, which is used as the nvme host id.
pub(crate) const PRODUCT_UUID: &str = "/sys/class/dmi/id/product_uuid";
impl BuilderConfigure for Components {
    fn configure(&self, cfg: Builder) -> Result<Builder, Error> {
        if self.1.build_all {
            let path = std::path::PathBuf::from(std::env!("CARGO_MANIFEST_DIR"));
            let status = std::process::Command::new("cargo")
                .current_dir(path.parent().expect("main workspace"))
                .args(["build", "--bins"])
                .status()?;
            build_error("all the workspace binaries", status.code())?;
        }
        let mut cfg = cfg;
        if let Some(mtls) = grpc_mtls::GrpcMtls::from_options(&self.1)? {
            mtls.prepare()?;
        }
        for component in &self.0 {
            cfg = component.configure(&self.1, cfg)?;
        }
        let product_uuid = self.1.product_uuid()?;
        Ok(cfg.with_spec_map(|spec| {
            let spec = spec
                .with_direct_bind("/etc/machine-id")
                .with_bind(&product_uuid, PRODUCT_UUID)
                .with_env("PLATFORM_TYPE", "deployer");
            let spec = if let Some(uid) = &self.1.cluster_uid {
                spec.with_env("NOPLATFORM_UUID", uid)
            } else {
                spec
            };
            if let Some(ns) = &self.1.cluster_ns {
                spec.with_env("NOPLATFORM_NS", ns)
            } else {
                spec
            }
        }))
    }
}
impl Components {
    fn push_generic_components(&mut self, name: &str, component: Component) {
        if !ControlPlaneAgent::variants()
            .iter()
            .any(|&s| s == name.trim_end_matches("Agent"))
        {
            self.0.push(component);
        }
    }
    pub async fn wait_on(
        &self,
        cfg: &ComposeTestNt,
        timeout: std::time::Duration,
    ) -> Result<(), Error> {
        match tokio::time::timeout(timeout, self.wait_on_inner(cfg)).await {
            Ok(result) => result,
            Err(_) => {
                let error = format!("Time out of {timeout:?} expired");
                Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error).into())
            }
        }
    }
    async fn wait_on_components(
        &self,
        components: &[&Component],
        cfg: &ComposeTestNt,
    ) -> Result<(), Error> {
        let mut futures = vec![];
        for component in components {
            futures.push(async move {
                let before = std::time::Instant::now();
                let result = component.wait_on(&self.1, cfg).await;
                if before.elapsed() > std::time::Duration::from_secs(1) {
                    tracing::debug!("waited {:?} for {:?}", before.elapsed(), component);
                }
                result
            })
        }
        let result = join_all(futures).await;
        result.iter().for_each(|result| {
            if let Err(error) = result {
                println!("Failed to wait for component: {error:?}")
            }
        });
        if let Some(Err(error)) = result.iter().find(|result| result.is_err()) {
            Err(std::io::Error::new(std::io::ErrorKind::AddrNotAvailable, error.to_string()).into())
        } else {
            Ok(())
        }
    }
    async fn wait_on_inner(&self, cfg: &ComposeTestNt) -> Result<(), Error> {
        self.wait_on_components(&self.0.iter().collect::<Vec<_>>(), cfg)
            .await
    }
}
impl PartialOrd for Component {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Component {
    fn cmp(&self, other: &Self) -> Ordering {
        self.boot_order().cmp(&other.boot_order())
    }
}
struct TraceFn(String, String, std::time::Instant);
impl TraceFn {
    fn new(component: &Component, func: &str) -> Self {
        let component = component.to_string();
        tracing::trace!(component=%component, func=%func, "Entering");
        Self(component, func.to_string(), std::time::Instant::now())
    }
}
impl Drop for TraceFn {
    fn drop(&mut self) {
        let elapsed = self.2.elapsed();
        tracing::trace!(component=%self.0, func=%self.1, ?elapsed, "Exiting");
    }
}

// Component Name and bootstrap ordering
// from lower to high
impl_component! {
    Empty,          0,
    Jaeger,         0,
    Nats,           0,
    Dns,            0,
    Etcd,           0,
    FioSpdk,        0,
    Rustfs,         0,
    RwxVm,          0,
    Elastic,        1,
    Kibana,         1,
    CoreAgent,      2,
    JsonGrpcAgent,  2,
    DrAgent,        2,
    Rest,           2,
    HaClusterAgent, 2,
    IoEngine,       2,
    CsiNode,        3,
    CsiController,  3,
    HaNodeAgent,    3,
}

// Control Plane Agents
impl_ctrlp_agents!(
    CoreAgent,
    JsonGrpcAgent,
    HaNodeAgent,
    HaClusterAgent,
    DrAgent
);
