use crate::dr_mover::{job_id, DownloadRequest, Job, JobId, UploadRequest};
use futures::stream::BoxStream;
use stor_port::transport_api::{ReplyError, ResourceKind};

/// A job as it changes: the job as it is, then again on every change, until it ends.
pub type JobWatch = BoxStream<'static, Result<Job, ReplyError>>;

/// The jobs a mover runs.
///
/// A job outlives the calls about it: starting one returns at once, and the job runs until
/// it ends whoever is watching. A job is identified by what it moves, so starting one already
/// running is that job rather than a second beside it.
#[tonic::async_trait]
pub trait MoverOperations: Send + Sync {
    /// Start copying a snapshot into the store, or find the job already doing it.
    async fn start_upload(&self, req: UploadRequest) -> Result<Job, ReplyError>;
    /// Start writing a point from the store into a replica, or find the job already doing it.
    async fn start_download(&self, req: DownloadRequest) -> Result<Job, ReplyError>;
    /// Follow the job `id` until it ends.
    async fn watch_job(&self, id: JobId) -> Result<JobWatch, ReplyError>;
    /// Every job the mover holds, running or ended and not yet forgotten.
    async fn list_jobs(&self) -> Result<Vec<Job>, ReplyError>;
    /// Stop the job `id`, when it is running.
    async fn cancel_job(&self, id: JobId) -> Result<Job, ReplyError>;
}

impl JobId {
    /// The job uploading `req`, which there is one of per point.
    pub fn upload(req: &UploadRequest) -> Result<Self, ReplyError> {
        Ok(Self {
            dr: dr(req.relationship.as_ref())?,
            seq: req.seq,
            kind: Some(job_id::Kind::Upload(job_id::Upload {})),
        })
    }

    /// The job downloading `req`, which there is one of per point and replica.
    pub fn download(req: &DownloadRequest) -> Result<Self, ReplyError> {
        if req.replica.is_empty() {
            return Err(ReplyError::missing_argument(
                ResourceKind::DrVolume,
                "replica",
            ));
        }
        Ok(Self {
            dr: dr(req.relationship.as_ref())?,
            seq: req.seq,
            kind: Some(job_id::Kind::Replica(req.replica.clone())),
        })
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.kind {
            Some(job_id::Kind::Upload(_)) => write!(f, "{}/{}/upload", self.dr, self.seq),
            Some(job_id::Kind::Replica(replica)) => {
                write!(f, "{}/{}/download/{replica}", self.dr, self.seq)
            }
            None => write!(f, "{}/{}", self.dr, self.seq),
        }
    }
}

/// The relationship a job is for, which it must name.
fn dr(relationship: Option<&crate::dr_mover::Relationship>) -> Result<String, ReplyError> {
    match relationship.map(|relationship| relationship.dr.as_str()) {
        Some(dr) if !dr.is_empty() => Ok(dr.to_string()),
        _ => Err(ReplyError::missing_argument(
            ResourceKind::DrVolume,
            "relationship",
        )),
    }
}
