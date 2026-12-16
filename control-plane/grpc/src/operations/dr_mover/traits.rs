use crate::dr_mover::{DownloadRequest, Downloaded, UploadRequest, Uploaded};
use stor_port::transport_api::ReplyError;

/// The jobs a mover runs.
///
/// Each answers when its job is done, and dropping the future cancels the job: there is no
/// job to poll and none to resume.
#[tonic::async_trait]
pub trait MoverOperations: Send + Sync {
    /// Copy what a snapshot holds into the store, and answer the chunks it named.
    async fn upload(&self, req: UploadRequest) -> Result<Uploaded, ReplyError>;
    /// Write chunks from the store into a replica.
    async fn download(&self, req: DownloadRequest) -> Result<Downloaded, ReplyError>;
}
