use crate::{
    context::{Client, Context, TracedChannel},
    dr_mover::{
        dr_mover_registry_client::DrMoverRegistryClient, get_mover_reply, register_mover_reply,
        DeregisterMoverRequest, GetMoverRequest, RegisterMoverRequest,
    },
    operations::dr_mover::traits::{MoverEndpoint, MoverRegistryOperations},
};
use std::{ops::Deref, time::Duration};
use stor_port::{
    transport_api::{ReplyError, ResourceKind, TimeoutOptions},
    types::v0::transport::NodeId,
};
use tonic::transport::Uri;

/// The client of agent-dr's registry of movers, which a mover registers through.
#[derive(Clone)]
pub struct MoverRegistryClient {
    inner: Client<DrMoverRegistryClient<TracedChannel>>,
}

impl MoverRegistryClient {
    /// Creates a new base tonic endpoint with the timeout options and the address.
    pub async fn new<O: Into<Option<TimeoutOptions>>>(addr: Uri, opts: O) -> Self {
        let client = Client::new(addr, opts, DrMoverRegistryClient::new)
            .await
            .expect("a plaintext gRPC channel cannot fail to initialise");
        Self { inner: client }
    }
    /// Creates a TLS-enabled client whose certificate files are reloaded after rotation.
    pub async fn new_with_tls<O: Into<Option<TimeoutOptions>> + Clone>(
        addr: Uri,
        opts: O,
        tls: crate::tls::TlsConfig,
    ) -> anyhow::Result<Self> {
        let client =
            Client::new_with_tls(addr, opts, Some(tls), DrMoverRegistryClient::new).await?;
        Ok(Self { inner: client })
    }
}

impl Deref for MoverRegistryClient {
    type Target = Client<DrMoverRegistryClient<TracedChannel>>;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[tonic::async_trait]
impl MoverRegistryOperations for MoverRegistryClient {
    #[tracing::instrument(
        name = "MoverRegistryClient::register",
        level = "debug",
        skip(self),
        err
    )]
    async fn register(
        &self,
        mover: &MoverEndpoint,
        _ctx: Option<Context>,
    ) -> Result<Duration, ReplyError> {
        let request = RegisterMoverRequest {
            mover: Some(mover.into()),
        };
        let reply = self.client().register_mover(request).await?.into_inner();
        let registered = match reply.reply {
            Some(register_mover_reply::Reply::Registered(registered)) => registered,
            Some(register_mover_reply::Reply::Error(error)) => return Err(error.into()),
            None => return Err(ReplyError::invalid_response(ResourceKind::Node)),
        };
        registered
            .renew
            .and_then(|renew| Duration::try_from(renew).ok())
            .ok_or_else(|| ReplyError::invalid_response(ResourceKind::Node))
    }

    #[tracing::instrument(
        name = "MoverRegistryClient::deregister",
        level = "debug",
        skip(self),
        err
    )]
    async fn deregister(&self, node: &NodeId, _ctx: Option<Context>) -> Result<(), ReplyError> {
        let request = DeregisterMoverRequest {
            node: node.to_string(),
        };
        let reply = self.client().deregister_mover(request).await?.into_inner();
        match reply.error {
            Some(error) => Err(error.into()),
            None => Ok(()),
        }
    }

    #[tracing::instrument(name = "MoverRegistryClient::get", level = "debug", skip(self), err)]
    async fn get(&self, node: &NodeId, _ctx: Option<Context>) -> Result<MoverEndpoint, ReplyError> {
        let request = GetMoverRequest {
            node: node.to_string(),
        };
        let reply = self.client().get_mover(request).await?.into_inner();
        match reply.reply {
            Some(get_mover_reply::Reply::Mover(mover)) => mover.try_into(),
            Some(get_mover_reply::Reply::Error(error)) => Err(error.into()),
            None => Err(ReplyError::invalid_response(ResourceKind::Node)),
        }
    }
}
