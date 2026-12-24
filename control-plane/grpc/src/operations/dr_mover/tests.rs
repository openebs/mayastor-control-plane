use crate::{
    dr_mover::{
        job, DownloadRequest, Job, JobId, JobState, Relationship, Store, StoreKeys, UploadProgress,
        UploadRequest,
    },
    operations::dr_mover::{
        client::MoverClient,
        server::MoverServer,
        traits::{JobWatch, MoverOperations},
    },
};
use futures::{stream, StreamExt};
use std::sync::Arc;
use stor_port::transport_api::{ReplyError, ReplyErrorKind, ResourceKind};
use tonic::transport::Uri;

/// A mover that knows one job: an upload of `dr-1` point 7, watched through three changes.
struct Fake;

fn upload() -> UploadRequest {
    UploadRequest {
        relationship: Some(Relationship {
            prefix: None,
            dr: "dr-1".to_string(),
        }),
        seq: 7,
        snapshot: "snap".to_string(),
        ..Default::default()
    }
}

/// The fake's job, `read` bytes in, as `state`.
fn job(read: u64, state: JobState) -> Job {
    Job {
        id: Some(JobId::upload(&upload()).unwrap()),
        state: state.into(),
        kind: Some(job::Kind::Upload(UploadProgress {
            bytes_read: read,
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn not_found() -> ReplyError {
    ReplyError {
        kind: ReplyErrorKind::NotFound,
        resource: ResourceKind::DrVolume,
        source: "fake".to_string(),
        extra: "no such job".to_string(),
    }
}

#[tonic::async_trait]
impl MoverOperations for Fake {
    async fn start_upload(&self, req: UploadRequest) -> Result<Job, ReplyError> {
        JobId::upload(&req)?;
        Ok(job(0, JobState::Running))
    }

    async fn start_download(&self, req: DownloadRequest) -> Result<Job, ReplyError> {
        JobId::download(&req)?;
        Err(not_found())
    }

    async fn watch_job(&self, id: JobId) -> Result<JobWatch, ReplyError> {
        if id != JobId::upload(&upload())? {
            return Err(not_found());
        }
        let changes = [
            job(0, JobState::Running),
            job(5, JobState::Running),
            job(9, JobState::Succeeded),
        ];
        Ok(stream::iter(changes.map(Ok)).boxed())
    }

    async fn list_jobs(&self) -> Result<Vec<Job>, ReplyError> {
        Ok(vec![job(0, JobState::Running)])
    }

    async fn cancel_job(&self, _id: JobId) -> Result<Job, ReplyError> {
        Ok(job(5, JobState::Cancelled))
    }
}

/// A mover served on a free local port, and a client for it.
async fn serve() -> MoverClient {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MoverServer::new(Arc::new(Fake)).into_grpc_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let uri: Uri = format!("http://{addr}").parse().unwrap();
    MoverClient::new(uri, None).unwrap()
}

/// How far an upload got.
fn read(job: &Job) -> u64 {
    match &job.kind {
        Some(job::Kind::Upload(progress)) => progress.bytes_read,
        _ => panic!("an upload: {job:?}"),
    }
}

#[tokio::test]
async fn a_job_is_followed_to_its_end() {
    let client = serve().await;
    let started = client.start_upload(upload()).await.unwrap();
    assert_eq!(started.state(), JobState::Running);
    let id = started.id.unwrap();
    assert_eq!(id.to_string(), "dr-1/7/upload");

    let seen = client
        .watch_job(id)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    let seen = seen.into_iter().map(Result::unwrap).collect::<Vec<_>>();
    assert_eq!(seen.iter().map(read).collect::<Vec<_>>(), vec![0, 5, 9]);
    assert_eq!(seen.last().unwrap().state(), JobState::Succeeded);
}

#[tokio::test]
async fn a_failed_call_keeps_its_kind() {
    let client = serve().await;
    let error = client
        .start_upload(UploadRequest::default())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ReplyErrorKind::InvalidArgument);
    assert_eq!(error.resource, ResourceKind::DrVolume);

    // Why there is nothing to watch arrives as what the watch sees, and ends it.
    let other = JobId {
        seq: 8,
        ..JobId::upload(&upload()).unwrap()
    };
    let seen = client
        .watch_job(other)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].as_ref().unwrap_err().kind, ReplyErrorKind::NotFound);
}

#[tokio::test]
async fn jobs_are_listed_and_cancelled() {
    let client = serve().await;
    let jobs = client.list_jobs().await.unwrap();
    assert_eq!(jobs, vec![job(0, JobState::Running)]);
    let id = JobId::upload(&upload()).unwrap();
    let cancelled = client.cancel_job(id).await.unwrap();
    assert_eq!(cancelled.state(), JobState::Cancelled);
}

#[test]
fn a_job_never_prints_its_secret() {
    let store = Store {
        endpoint: "https://s3.example".to_string(),
        region: "eu".to_string(),
        bucket: "dr".to_string(),
        keys: Some(StoreKeys {
            access_key_id: "AKID".to_string(),
            secret_access_key: "hunter2".to_string(),
        }),
        ca: Some("-----BEGIN CERTIFICATE-----".to_string()),
    };
    let job = UploadRequest {
        store: Some(store),
        ..Default::default()
    };
    let printed = format!("{job:?}");
    assert!(printed.contains("AKID"), "{printed}");
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(
        printed.contains("secret_access_key: <redacted>"),
        "{printed}"
    );
    assert!(!printed.contains("BEGIN CERTIFICATE"), "{printed}");
}
