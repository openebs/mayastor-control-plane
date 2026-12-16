use crate::{
    context::TracedChannel,
    dr_mover::{
        download_reply, dr_mover_client::DrMoverClient, upload_reply, DownloadRequest, Downloaded,
        UploadRequest, Uploaded,
    },
    operations::dr_mover::{traits::MoverOperations, MAX_MESSAGE_SIZE},
    tls::TlsConfig,
    tracing::OpenTelClient,
};
use std::time::Duration;
use stor_port::transport_api::{ReplyError, ReplyErrorKind, ResourceKind};
use tonic::transport::{Endpoint, Uri};

/// How long connecting to a mover may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How often an idle connection to a mover is checked, and how long it has to answer.
///
/// A job's call is idle for as long as the job runs, so this - not a request timeout - is
/// what notices a mover that died or a node that went away mid-job, and fails the job back.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// The client agent-dr reaches a mover with.
///
/// Unlike the other clients here, a call has no timeout: a job runs for as long as it has
/// data to move, and it is the caller that bounds it, by dropping the call.
#[derive(Clone)]
pub struct MoverClient {
    client: DrMoverClient<TracedChannel>,
}

impl MoverClient {
    /// A client for the mover at `uri`. The connection is made on the first job.
    ///
    /// With `tls`, the mover's certificate is verified against its CA and the files are
    /// reloaded when they rotate; an `https` uri without it trusts an auto-TLS mover.
    pub fn new(uri: Uri, tls: Option<TlsConfig>) -> anyhow::Result<Self> {
        let tls = tls.filter(TlsConfig::enabled);
        let auto_tls = tls.is_none() && uri.scheme_str() == Some("https");
        // Both kinds of TLS dial through a custom connector, which needs an `http` scheme.
        let uri = if tls.is_some() || auto_tls {
            let mut parts = uri.into_parts();
            parts.scheme = Some(http::uri::Scheme::HTTP);
            Uri::from_parts(parts)?
        } else {
            uri
        };
        let endpoint = Endpoint::from(uri)
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
            .keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
            .keep_alive_while_idle(true);
        let channel = crate::tls::client_channel(endpoint, tls, auto_tls)?;
        let channel = tower::ServiceBuilder::new()
            .layer(OpenTelClient::new())
            .service(channel);
        let client = DrMoverClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE);
        Ok(Self { client })
    }
}

/// A reply that carried nothing, which no mover sends.
fn empty() -> ReplyError {
    ReplyError::invalid_response(ResourceKind::DrVolume)
}

/// A call that ended without a reply.
///
/// A job's own failures travel in its reply, so a call failing is the mover or the way to it
/// failing: the mover is gone, restarting, or unreachable. tonic reports a connection lost
/// mid-call as `Unknown`, which would read as the job having failed for good; it, and the
/// other codes a call ends with when nothing answered it, fail the job as `Unavailable`, for
/// the next cycle to ask again. The rest - a mover that does not serve the call, or a
/// message too large for it - are kept as they are, since asking again changes nothing.
fn unanswered(status: tonic::Status) -> ReplyError {
    let mut error = ReplyError::from(status);
    if matches!(
        error.kind,
        ReplyErrorKind::Internal
            | ReplyErrorKind::Cancelled
            | ReplyErrorKind::DeadlineExceeded
            | ReplyErrorKind::Unavailable
    ) {
        error.kind = ReplyErrorKind::Unavailable;
    }
    error.resource = ResourceKind::DrVolume;
    error
}

#[tonic::async_trait]
impl MoverOperations for MoverClient {
    #[tracing::instrument(name = "MoverClient::upload", level = "debug", skip(self, req), fields(job = %req.job), err)]
    async fn upload(&self, req: UploadRequest) -> Result<Uploaded, ReplyError> {
        let reply = self
            .client
            .clone()
            .upload(req)
            .await
            .map_err(unanswered)?
            .into_inner();
        match reply.reply {
            Some(upload_reply::Reply::Uploaded(uploaded)) => Ok(uploaded),
            Some(upload_reply::Reply::Error(error)) => Err(error.into()),
            None => Err(empty()),
        }
    }

    #[tracing::instrument(name = "MoverClient::download", level = "debug", skip(self, req), fields(job = %req.job), err)]
    async fn download(&self, req: DownloadRequest) -> Result<Downloaded, ReplyError> {
        let reply = self
            .client
            .clone()
            .download(req)
            .await
            .map_err(unanswered)?
            .into_inner();
        match reply.reply {
            Some(download_reply::Reply::Downloaded(downloaded)) => Ok(downloaded),
            Some(download_reply::Reply::Error(error)) => Err(error.into()),
            None => Err(empty()),
        }
    }
}
