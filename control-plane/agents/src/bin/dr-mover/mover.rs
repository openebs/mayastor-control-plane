//! The work the mover's jobs do.

use crate::jobs::{Progress, Work};
use grpc::dr_mover::{DownloadRequest, UploadRequest};
use std::path::PathBuf;
use stor_port::transport_api::{ReplyError, ReplyErrorKind, ResourceKind};

/// The mover beside one io-engine.
pub(crate) struct Mover {
    /// The unix socket the engine serves its snapshot rebuild on.
    engine: PathBuf,
}

impl Mover {
    /// A mover for the engine serving its snapshot rebuild on `engine`.
    pub(crate) fn new(engine: PathBuf) -> Self {
        Self { engine }
    }

    /// Work this mover cannot do yet.
    fn unimplemented(&self, job: &str) -> ReplyError {
        ReplyError {
            kind: ReplyErrorKind::Unimplemented,
            resource: ResourceKind::DrVolume,
            source: "dr-mover".to_string(),
            extra: format!(
                "{job}, for the engine at '{}', is not built yet",
                self.engine.display()
            ),
        }
    }
}

#[tonic::async_trait]
impl Work for Mover {
    async fn upload(&self, _req: UploadRequest, _progress: Progress) -> Result<(), ReplyError> {
        Err(self.unimplemented("Copying a snapshot into the store"))
    }

    async fn download(&self, _req: DownloadRequest, _progress: Progress) -> Result<(), ReplyError> {
        Err(self.unimplemented("Writing a point from the store into a replica"))
    }
}
