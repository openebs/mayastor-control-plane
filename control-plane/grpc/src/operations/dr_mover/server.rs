use crate::{
    dr_mover::{
        download_reply, dr_mover_server, upload_reply, DownloadReply, DownloadRequest, UploadReply,
        UploadRequest,
    },
    operations::dr_mover::{traits::MoverOperations, MAX_MESSAGE_SIZE},
};
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// The server a mover answers its jobs from.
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
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE)
    }
}

/// Errors travel in the reply rather than as a `tonic::Status`, so their kind and resource
/// survive the hop instead of being flattened into a string.
#[tonic::async_trait]
impl dr_mover_server::DrMover for MoverServer {
    async fn upload(
        &self,
        request: Request<UploadRequest>,
    ) -> Result<Response<UploadReply>, Status> {
        let reply = match self.service.upload(request.into_inner()).await {
            Ok(uploaded) => upload_reply::Reply::Uploaded(uploaded),
            Err(error) => upload_reply::Reply::Error(error.into()),
        };
        Ok(Response::new(UploadReply { reply: Some(reply) }))
    }

    async fn download(
        &self,
        request: Request<DownloadRequest>,
    ) -> Result<Response<DownloadReply>, Status> {
        let reply = match self.service.download(request.into_inner()).await {
            Ok(downloaded) => download_reply::Reply::Downloaded(downloaded),
            Err(error) => download_reply::Reply::Error(error.into()),
        };
        Ok(Response::new(DownloadReply { reply: Some(reply) }))
    }
}
