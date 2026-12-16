use crate::{
    dr_mover::{Chunk, DownloadRequest, Downloaded, Store, StoreKeys, UploadRequest, Uploaded},
    operations::dr_mover::{client::MoverClient, server::MoverServer, traits::MoverOperations},
};
use std::{sync::Arc, time::Duration};
use stor_port::transport_api::{ReplyError, ReplyErrorKind, ResourceKind};
use tokio::sync::{mpsc, Mutex};
use tonic::transport::Uri;

/// A mover whose upload echoes the job as a chunk, and whose download never finishes,
/// saying when it starts and when it is dropped.
struct Fake {
    events: Mutex<mpsc::UnboundedSender<&'static str>>,
}

/// Says the job was dropped, when it is.
struct Dropped(mpsc::UnboundedSender<&'static str>);
impl Drop for Dropped {
    fn drop(&mut self) {
        let _ = self.0.send("dropped");
    }
}

#[tonic::async_trait]
impl MoverOperations for Fake {
    async fn upload(&self, req: UploadRequest) -> Result<Uploaded, ReplyError> {
        if req.job.is_empty() {
            return Err(ReplyError::invalid_argument(
                ResourceKind::DrVolume,
                "job",
                "empty",
            ));
        }
        Ok(Uploaded {
            chunks: vec![Chunk {
                offset: 4096,
                checksum: req.job.into_bytes(),
            }],
            bytes_read: 1,
            bytes_uploaded: 2,
            bytes_deduplicated: 3,
        })
    }

    async fn download(&self, _req: DownloadRequest) -> Result<Downloaded, ReplyError> {
        let events = self.events.lock().await.clone();
        let _dropped = Dropped(events.clone());
        let _ = events.send("started");
        std::future::pending().await
    }
}

/// A mover served on a free local port, and a client for it.
async fn serve() -> (MoverClient, mpsc::UnboundedReceiver<&'static str>) {
    let (events, received) = mpsc::unbounded_channel();
    let fake = Fake {
        events: Mutex::new(events),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MoverServer::new(Arc::new(fake)).into_grpc_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let uri: Uri = format!("http://{addr}").parse().unwrap();
    (MoverClient::new(uri, None).unwrap(), received)
}

#[tokio::test]
async fn a_job_answers_what_it_did() {
    let (client, _) = serve().await;
    let job = UploadRequest {
        job: "job-1".to_string(),
        ..Default::default()
    };
    let uploaded = client.upload(job).await.unwrap();
    assert_eq!(
        uploaded.chunks,
        vec![Chunk {
            offset: 4096,
            checksum: b"job-1".to_vec()
        }]
    );
    assert_eq!(
        (
            uploaded.bytes_read,
            uploaded.bytes_uploaded,
            uploaded.bytes_deduplicated
        ),
        (1, 2, 3)
    );
}

#[tokio::test]
async fn a_failed_job_keeps_its_kind() {
    let (client, _) = serve().await;
    let error = client.upload(UploadRequest::default()).await.unwrap_err();
    assert_eq!(error.kind, ReplyErrorKind::InvalidArgument);
    assert_eq!(error.resource, ResourceKind::DrVolume);
}

#[tokio::test]
async fn dropping_the_call_cancels_the_job() {
    let (client, mut events) = serve().await;
    let call = tokio::spawn(async move { client.download(DownloadRequest::default()).await });
    let within = Duration::from_secs(5);
    let started = tokio::time::timeout(within, events.recv()).await.unwrap();
    assert_eq!(started, Some("started"));

    call.abort();
    let dropped = tokio::time::timeout(within, events.recv()).await;
    assert_eq!(dropped.unwrap(), Some("dropped"));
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
    assert!(!printed.contains("BEGIN CERTIFICATE"), "{printed}");
}

/// A mover served on a runtime of its own, which dropping kills as a process dying would:
/// every task with it, every connection closed under the calls on it.
fn serve_mortal() -> (
    MoverClient,
    mpsc::UnboundedReceiver<&'static str>,
    tokio::runtime::Runtime,
) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (events, received) = mpsc::unbounded_channel();
    let fake = Fake {
        events: Mutex::new(events),
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    runtime.spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        tonic::transport::Server::builder()
            .add_service(MoverServer::new(Arc::new(fake)).into_grpc_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
    });
    let uri: Uri = format!("http://{addr}").parse().unwrap();
    (MoverClient::new(uri, None).unwrap(), received, runtime)
}

#[tokio::test]
async fn a_mover_gone_mid_job_fails_it_as_unavailable() {
    let (client, mut events, mover) = serve_mortal();
    let call = tokio::spawn(async move { client.download(DownloadRequest::default()).await });
    let within = Duration::from_secs(5);
    let started = tokio::time::timeout(within, events.recv()).await.unwrap();
    assert_eq!(started, Some("started"));

    mover.shutdown_background();
    let error = tokio::time::timeout(within, call)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind, ReplyErrorKind::Unavailable, "{error:?}");
}

#[tokio::test]
async fn a_mover_not_there_fails_the_job_as_unavailable() {
    let (client, _, mover) = serve_mortal();
    mover.shutdown_background();
    let error = client.upload(UploadRequest::default()).await.unwrap_err();
    assert_eq!(error.kind, ReplyErrorKind::Unavailable, "{error:?}");
}
