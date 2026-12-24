use crate::{
    context::TracedChannel,
    dr_mover::{
        dr_mover_client::DrMoverClient, job_reply, list_jobs_reply, DownloadRequest, Job, JobId,
        JobReply, ListJobsRequest, UploadRequest,
    },
    operations::dr_mover::traits::{JobWatch, MoverOperations},
    tls::TlsConfig,
    tracing::OpenTelClient,
};
use futures::StreamExt;
use std::time::Duration;
use stor_port::transport_api::{ReplyError, ResourceKind};
use tonic::{
    transport::{Endpoint, Uri},
    IntoRequest,
};

/// How long connecting to a mover may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a mover has to answer a call about a job: starting one returns at once, and so
/// does asking about or cancelling one.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// How often an idle connection to a mover is checked, and how long it has to answer.
///
/// A watch is quiet for as long as its job makes no progress, so this - not a request
/// timeout - is what notices a mover that died or a node that went away while watching.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// The client agent-dr reaches a mover with.
#[derive(Clone)]
pub struct MoverClient {
    client: DrMoverClient<TracedChannel>,
}

impl MoverClient {
    /// A client for the mover at `uri`. The connection is made on the first call.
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
        Ok(Self {
            client: DrMoverClient::new(channel),
        })
    }
}

/// `message` as a call that has `REQUEST_TIMEOUT` to answer.
fn request<T>(message: T) -> tonic::Request<T> {
    let mut request = message.into_request();
    request.set_timeout(REQUEST_TIMEOUT);
    request
}

/// A call that did not get an answer, about a job.
fn failed(status: tonic::Status) -> ReplyError {
    let mut error = ReplyError::from(status);
    error.resource = ResourceKind::DrVolume;
    error
}

/// A job, or why there is none.
fn job(reply: JobReply) -> Result<Job, ReplyError> {
    match reply.reply {
        Some(job_reply::Reply::Job(job)) => Ok(job),
        Some(job_reply::Reply::Error(error)) => Err(error.into()),
        None => Err(ReplyError::invalid_response(ResourceKind::DrVolume)),
    }
}

#[tonic::async_trait]
impl MoverOperations for MoverClient {
    #[tracing::instrument(name = "MoverClient::start_upload", level = "debug", skip_all, err)]
    async fn start_upload(&self, req: UploadRequest) -> Result<Job, ReplyError> {
        let reply = self.client.clone().start_upload(request(req)).await;
        job(reply.map_err(failed)?.into_inner())
    }

    #[tracing::instrument(name = "MoverClient::start_download", level = "debug", skip_all, err)]
    async fn start_download(&self, req: DownloadRequest) -> Result<Job, ReplyError> {
        let reply = self.client.clone().start_download(request(req)).await;
        job(reply.map_err(failed)?.into_inner())
    }

    #[tracing::instrument(name = "MoverClient::watch_job", level = "debug", skip(self), fields(job = %id), err)]
    async fn watch_job(&self, id: JobId) -> Result<JobWatch, ReplyError> {
        // No timeout: a watch lasts as long as its job.
        let replies = self.client.clone().watch_job(id).await.map_err(failed)?;
        let watch = replies
            .into_inner()
            .map(|reply| reply.map_err(failed).and_then(job));
        Ok(watch.boxed())
    }

    #[tracing::instrument(name = "MoverClient::list_jobs", level = "debug", skip(self), err)]
    async fn list_jobs(&self) -> Result<Vec<Job>, ReplyError> {
        let reply = self
            .client
            .clone()
            .list_jobs(request(ListJobsRequest {}))
            .await;
        match reply.map_err(failed)?.into_inner().reply {
            Some(list_jobs_reply::Reply::Jobs(jobs)) => Ok(jobs.jobs),
            Some(list_jobs_reply::Reply::Error(error)) => Err(error.into()),
            None => Err(ReplyError::invalid_response(ResourceKind::DrVolume)),
        }
    }

    #[tracing::instrument(name = "MoverClient::cancel_job", level = "debug", skip(self), fields(job = %id), err)]
    async fn cancel_job(&self, id: JobId) -> Result<Job, ReplyError> {
        let reply = self.client.clone().cancel_job(request(id)).await;
        job(reply.map_err(failed)?.into_inner())
    }
}
