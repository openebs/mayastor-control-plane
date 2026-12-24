use crate::{
    dr_mover::{
        dr_mover_registry_server, dr_mover_server, get_mover_reply, job_reply, list_jobs_reply,
        register_mover_reply, DeregisterMoverReply, DeregisterMoverRequest, DownloadRequest,
        GetMoverReply, GetMoverRequest, Job, JobId, JobReply, Jobs, ListJobsReply, ListJobsRequest,
        RegisterMoverReply, RegisterMoverRequest, Registered, UploadRequest,
    },
    operations::dr_mover::traits::{node, MoverEndpoint, MoverOperations, MoverRegistryOperations},
};
use futures::{stream, StreamExt};
use std::{pin::Pin, sync::Arc};
use stor_port::transport_api::{ReplyError, ResourceKind};
use tonic::{Request, Response, Status};

/// The server a mover answers about its jobs from.
#[derive(Clone)]
pub struct MoverServer {
    /// What runs the jobs.
    service: Arc<dyn MoverOperations>,
}

impl MoverServer {
    /// A server for the jobs `service` runs.
    pub fn new(service: Arc<dyn MoverOperations>) -> Self {
        Self { service }
    }
    /// The server as the grpc service it is served as.
    pub fn into_grpc_server(self) -> dr_mover_server::DrMoverServer<Self> {
        dr_mover_server::DrMoverServer::new(self)
    }
}

/// A job, or why there is none.
fn job_reply(result: Result<Job, ReplyError>) -> JobReply {
    let reply = match result {
        Ok(job) => job_reply::Reply::Job(job),
        Err(error) => job_reply::Reply::Error(error.into()),
    };
    JobReply { reply: Some(reply) }
}

/// Errors travel in the reply rather than as a `tonic::Status`, so their kind and resource
/// survive the hop instead of being flattened into a string.
#[tonic::async_trait]
impl dr_mover_server::DrMover for MoverServer {
    async fn start_upload(
        &self,
        request: Request<UploadRequest>,
    ) -> Result<Response<JobReply>, Status> {
        let result = self.service.start_upload(request.into_inner()).await;
        Ok(Response::new(job_reply(result)))
    }

    async fn start_download(
        &self,
        request: Request<DownloadRequest>,
    ) -> Result<Response<JobReply>, Status> {
        let result = self.service.start_download(request.into_inner()).await;
        Ok(Response::new(job_reply(result)))
    }

    type WatchJobStream = Pin<Box<dyn futures::Stream<Item = Result<JobReply, Status>> + Send>>;

    async fn watch_job(
        &self,
        request: Request<JobId>,
    ) -> Result<Response<Self::WatchJobStream>, Status> {
        let replies: Self::WatchJobStream = match self.service.watch_job(request.into_inner()).await
        {
            Ok(watch) => Box::pin(watch.map(|job| Ok(job_reply(job)))),
            // Why there is nothing to watch travels as the one reply, like any other error.
            Err(error) => Box::pin(stream::once(async move { Ok(job_reply(Err(error))) })),
        };
        Ok(Response::new(replies))
    }

    async fn list_jobs(
        &self,
        _request: Request<ListJobsRequest>,
    ) -> Result<Response<ListJobsReply>, Status> {
        let reply = match self.service.list_jobs().await {
            Ok(jobs) => list_jobs_reply::Reply::Jobs(Jobs { jobs }),
            Err(error) => list_jobs_reply::Reply::Error(error.into()),
        };
        Ok(Response::new(ListJobsReply { reply: Some(reply) }))
    }

    async fn cancel_job(&self, request: Request<JobId>) -> Result<Response<JobReply>, Status> {
        let result = self.service.cancel_job(request.into_inner()).await;
        Ok(Response::new(job_reply(result)))
    }
}

/// The server agent-dr keeps the movers' registrations from.
#[derive(Clone)]
pub struct MoverRegistryServer {
    /// What keeps the registrations.
    service: Arc<dyn MoverRegistryOperations>,
}

impl MoverRegistryServer {
    /// A server for the registrations `service` keeps.
    pub fn new(service: Arc<dyn MoverRegistryOperations>) -> Self {
        Self { service }
    }
    /// The server as the grpc service it is served as.
    pub fn into_grpc_server(self) -> dr_mover_registry_server::DrMoverRegistryServer<Self> {
        dr_mover_registry_server::DrMoverRegistryServer::new(self)
    }
}

#[tonic::async_trait]
impl dr_mover_registry_server::DrMoverRegistry for MoverRegistryServer {
    async fn register_mover(
        &self,
        request: Request<RegisterMoverRequest>,
    ) -> Result<Response<RegisterMoverReply>, Status> {
        let mover = request
            .into_inner()
            .mover
            .ok_or_else(|| ReplyError::missing_argument(ResourceKind::Node, "mover"))
            .and_then(MoverEndpoint::try_from);
        let renew = match mover {
            Ok(mover) => self.service.register(&mover, None).await,
            Err(error) => Err(error),
        };
        let renew = renew.and_then(|renew| {
            prost_types::Duration::try_from(renew)
                .map_err(|error| ReplyError::invalid_argument(ResourceKind::Node, "renew", error))
        });
        let reply = match renew {
            Ok(renew) => register_mover_reply::Reply::Registered(Registered { renew: Some(renew) }),
            Err(error) => register_mover_reply::Reply::Error(error.into()),
        };
        Ok(Response::new(RegisterMoverReply { reply: Some(reply) }))
    }

    async fn deregister_mover(
        &self,
        request: Request<DeregisterMoverRequest>,
    ) -> Result<Response<DeregisterMoverReply>, Status> {
        let result = match node(request.into_inner().node) {
            Ok(node) => self.service.deregister(&node, None).await,
            Err(error) => Err(error),
        };
        Ok(Response::new(DeregisterMoverReply {
            error: result.err().map(Into::into),
        }))
    }

    async fn get_mover(
        &self,
        request: Request<GetMoverRequest>,
    ) -> Result<Response<GetMoverReply>, Status> {
        let result = match node(request.into_inner().node) {
            Ok(node) => self.service.get(&node, None).await,
            Err(error) => Err(error),
        };
        let reply = match result {
            Ok(mover) => get_mover_reply::Reply::Mover((&mover).into()),
            Err(error) => get_mover_reply::Reply::Error(error.into()),
        };
        Ok(Response::new(GetMoverReply { reply: Some(reply) }))
    }
}
