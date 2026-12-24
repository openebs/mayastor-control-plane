//! The mover's jobs: started, followed and cancelled by what they move.

use futures::{stream, StreamExt};
use grpc::{
    dr_mover::{
        job, DownloadProgress, DownloadRequest, Job, JobId, JobState, UploadProgress, UploadRequest,
    },
    operations::dr_mover::traits::{JobWatch, MoverOperations},
};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime},
};
use stor_port::transport_api::{ReplyError, ReplyErrorKind, ResourceKind};
use tokio::{sync::watch, task::AbortHandle};

/// What a job does: the moving itself, which the jobs around it start, follow and stop.
#[tonic::async_trait]
pub(crate) trait Work: Send + Sync + 'static {
    /// Copy a snapshot into the store, saying how far it got through `progress`.
    async fn upload(&self, req: UploadRequest, progress: Progress) -> Result<(), ReplyError>;
    /// Write a point from the store into a replica, saying how far it got through `progress`.
    async fn download(&self, req: DownloadRequest, progress: Progress) -> Result<(), ReplyError>;
}

/// Where a job's work says how far it got, for whoever watches the job.
pub(crate) struct Progress(watch::Sender<Job>);

impl Progress {
    /// Update an upload's progress.
    #[cfg_attr(not(test), expect(dead_code, reason = "no job moves data yet"))]
    pub(crate) fn upload(&self, update: impl FnOnce(&mut UploadProgress)) {
        self.0.send_modify(|job| {
            if let Some(job::Kind::Upload(progress)) = &mut job.kind {
                update(progress);
            }
        });
    }
    /// Update a download's progress.
    #[cfg_attr(not(test), expect(dead_code, reason = "no job moves data yet"))]
    pub(crate) fn download(&self, update: impl FnOnce(&mut DownloadProgress)) {
        self.0.send_modify(|job| {
            if let Some(job::Kind::Download(progress)) = &mut job.kind {
                update(progress);
            }
        });
    }
}

/// What a job was started with.
#[derive(Clone)]
enum Request {
    Upload(UploadRequest),
    Download(DownloadRequest),
}

impl Request {
    /// Whether `self` asks for what `other` does, as far as the job's identity leaves open:
    /// the snapshot an upload reads, and the point a download starts from. The store's
    /// keys are not compared: they may rotate between two starts of one job.
    fn same(&self, other: &Request) -> bool {
        match (self, other) {
            (Request::Upload(this), Request::Upload(that)) => {
                this.snapshot == that.snapshot && this.whole_chain == that.whole_chain
            }
            (Request::Download(this), Request::Download(that)) => this.from_seq == that.from_seq,
            _ => false,
        }
    }
}

/// A job the mover holds.
struct Entry {
    request: Request,
    job: watch::Sender<Job>,
    task: AbortHandle,
    /// Which start of the job this is, so forgetting an ended start leaves a later one be.
    start: u64,
}

/// The mover's jobs, held in memory: a restart forgets them, and an ended job is forgotten
/// `retention` after it ended.
#[derive(Clone)]
pub(crate) struct Jobs {
    inner: Arc<Inner>,
}

struct Inner {
    work: Arc<dyn Work>,
    retention: Duration,
    jobs: std::sync::Mutex<HashMap<JobId, Entry>>,
    starts: std::sync::atomic::AtomicU64,
}

impl Jobs {
    /// Jobs doing `work`, each kept `retention` after it ends.
    pub(crate) fn new(work: Arc<dyn Work>, retention: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                work,
                retention,
                jobs: Default::default(),
                starts: Default::default(),
            }),
        }
    }

    fn jobs(&self) -> std::sync::MutexGuard<'_, HashMap<JobId, Entry>> {
        self.inner.jobs.lock().expect("not poisoned")
    }

    /// Start the job `id` for `request`, or answer the one already there.
    ///
    /// A job running or done is answered as it is, when asked for the same; one that failed
    /// or was cancelled is started again.
    fn start(&self, id: JobId, request: Request) -> Result<Job, ReplyError> {
        let mut jobs = self.jobs();
        if let Some(entry) = jobs.get(&id) {
            let job = entry.job.borrow().clone();
            match job.state() {
                JobState::Failed | JobState::Cancelled => {}
                _ if entry.request.same(&request) => return Ok(job),
                _ => {
                    return Err(ReplyError {
                        kind: ReplyErrorKind::AlreadyExists,
                        resource: ResourceKind::DrVolume,
                        source: "dr-mover".to_string(),
                        extra: format!("job {id} is already moving a different snapshot"),
                    })
                }
            }
        }

        let kind = match &request {
            Request::Upload(_) => job::Kind::Upload(UploadProgress::default()),
            Request::Download(_) => job::Kind::Download(DownloadProgress::default()),
        };
        let job = Job {
            id: Some(id.clone()),
            state: JobState::Running.into(),
            kind: Some(kind),
            started: Some(SystemTime::now().into()),
            ended: None,
            error: None,
        };
        let (sender, _) = watch::channel(job.clone());
        let start = self
            .inner
            .starts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let progress = Progress(sender.clone());
        let work = self.inner.work.clone();
        let this = self.clone();
        let ended = id.clone();
        let req = request.clone();
        let task = tokio::spawn(async move {
            let result = match req {
                Request::Upload(req) => work.upload(req, progress).await,
                Request::Download(req) => work.download(req, progress).await,
            };
            let state = match result {
                Ok(()) => (JobState::Succeeded, None),
                Err(error) => (JobState::Failed, Some(error)),
            };
            this.end(&ended, start, state);
        });

        tracing::info!(job = %id, "Started a job");
        jobs.insert(
            id,
            Entry {
                request,
                job: sender,
                task: task.abort_handle(),
                start,
            },
        );
        Ok(job)
    }

    /// End start `start` of the job `id` as `state`, unless it already ended, and forget it
    /// `retention` later.
    fn end(&self, id: &JobId, start: u64, (state, error): (JobState, Option<ReplyError>)) {
        let jobs = self.jobs();
        let Some(entry) = jobs.get(id).filter(|entry| entry.start == start) else {
            return;
        };
        let ended = entry.job.send_if_modified(|job| {
            if job.state() != JobState::Running {
                return false;
            }
            job.set_state(state);
            job.ended = Some(SystemTime::now().into());
            job.error = error.map(Into::into);
            true
        });
        if !ended {
            return;
        }
        tracing::info!(job = %id, ?state, "A job ended");

        let this = self.clone();
        let id = id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(this.inner.retention).await;
            let mut jobs = this.jobs();
            if jobs.get(&id).is_some_and(|entry| entry.start == start) {
                jobs.remove(&id);
            }
        });
    }

    /// No job `id`.
    fn not_found(id: &JobId) -> ReplyError {
        ReplyError {
            kind: ReplyErrorKind::NotFound,
            resource: ResourceKind::DrVolume,
            source: "dr-mover".to_string(),
            extra: format!("no job {id}: never started, or since forgotten"),
        }
    }
}

#[tonic::async_trait]
impl MoverOperations for Jobs {
    async fn start_upload(&self, req: UploadRequest) -> Result<Job, ReplyError> {
        self.start(JobId::upload(&req)?, Request::Upload(req))
    }

    async fn start_download(&self, req: DownloadRequest) -> Result<Job, ReplyError> {
        self.start(JobId::download(&req)?, Request::Download(req))
    }

    async fn watch_job(&self, id: JobId) -> Result<JobWatch, ReplyError> {
        let receiver = match self.jobs().get(&id) {
            Some(entry) => entry.job.subscribe(),
            None => return Err(Self::not_found(&id)),
        };
        // The job as it is, then again on every change, until one that has it ended.
        let watch = stream::unfold(
            (receiver, true, false),
            |(mut receiver, first, ended)| async move {
                if ended || (!first && receiver.changed().await.is_err()) {
                    return None;
                }
                let job = receiver.borrow_and_update().clone();
                let ended = job.state() != JobState::Running;
                Some((Ok(job), (receiver, false, ended)))
            },
        );
        Ok(watch.boxed())
    }

    async fn list_jobs(&self) -> Result<Vec<Job>, ReplyError> {
        let mut jobs = self
            .jobs()
            .values()
            .map(|entry| entry.job.borrow().clone())
            .collect::<Vec<_>>();
        jobs.sort_by_key(|job| job.id.as_ref().map(ToString::to_string));
        Ok(jobs)
    }

    async fn cancel_job(&self, id: JobId) -> Result<Job, ReplyError> {
        let (task, start) = match self.jobs().get(&id) {
            Some(entry) => (entry.task.clone(), entry.start),
            None => return Err(Self::not_found(&id)),
        };
        // Stopped where it is: what it wrote stays, for a later start to resume from.
        task.abort();
        self.end(&id, start, (JobState::Cancelled, None));
        match self.jobs().get(&id) {
            Some(entry) => Ok(entry.job.borrow().clone()),
            None => Err(Self::not_found(&id)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grpc::dr_mover::{job_id, Relationship};
    use tokio::sync::{mpsc, Mutex};

    /// Work that runs until told how to end, saying when it starts and when it is dropped.
    struct Told {
        events: mpsc::UnboundedSender<&'static str>,
        ends: Mutex<mpsc::UnboundedReceiver<Result<(), ReplyError>>>,
    }

    /// Says the work was dropped, when it is.
    struct Dropped(mpsc::UnboundedSender<&'static str>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            let _ = self.0.send("dropped");
        }
    }

    #[tonic::async_trait]
    impl Work for Told {
        async fn upload(&self, _req: UploadRequest, progress: Progress) -> Result<(), ReplyError> {
            let _dropped = Dropped(self.events.clone());
            let _ = self.events.send("started");
            progress.upload(|progress| progress.bytes_read += 1);
            let end = self.ends.lock().await.recv().await;
            end.unwrap_or(Ok(()))
        }
        async fn download(
            &self,
            _req: DownloadRequest,
            progress: Progress,
        ) -> Result<(), ReplyError> {
            progress.download(|progress| progress.chunks += 1);
            Ok(())
        }
    }

    /// Jobs whose work is told how to end through the sender.
    fn jobs(
        retention: Duration,
    ) -> (
        Jobs,
        mpsc::UnboundedSender<Result<(), ReplyError>>,
        mpsc::UnboundedReceiver<&'static str>,
    ) {
        let (events, received) = mpsc::unbounded_channel();
        let (end, ends) = mpsc::unbounded_channel();
        let work = Told {
            events,
            ends: Mutex::new(ends),
        };
        (Jobs::new(Arc::new(work), retention), end, received)
    }

    fn upload(seq: u64, snapshot: &str) -> UploadRequest {
        UploadRequest {
            relationship: Some(Relationship {
                prefix: None,
                dr: "dr-1".to_string(),
            }),
            seq,
            snapshot: snapshot.to_string(),
            ..Default::default()
        }
    }

    /// The job's end, as a watch of it sees it.
    async fn ended(jobs: &Jobs, id: &JobId) -> Job {
        let watch = jobs.watch_job(id.clone()).await.unwrap();
        let seen = tokio::time::timeout(Duration::from_secs(5), watch.collect::<Vec<_>>())
            .await
            .unwrap();
        seen.into_iter().last().unwrap().unwrap()
    }

    #[tokio::test]
    async fn a_job_is_what_it_moves() {
        let (jobs, end, mut events) = jobs(Duration::from_secs(60));
        let started = jobs.start_upload(upload(7, "snap-a")).await.unwrap();
        let id = started.id.clone().unwrap();
        assert_eq!(id.dr, "dr-1");
        assert_eq!(id.seq, 7);
        assert!(matches!(id.kind, Some(job_id::Kind::Upload(_))));
        assert_eq!(started.state(), JobState::Running);
        assert_eq!(events.recv().await, Some("started"));

        // Asked again, it is the same job, not a second one.
        let again = jobs.start_upload(upload(7, "snap-a")).await.unwrap();
        assert_eq!(again.started, started.started);
        assert_eq!(jobs.list_jobs().await.unwrap().len(), 1);

        // The same point from another snapshot is not this job.
        let error = jobs.start_upload(upload(7, "snap-b")).await.unwrap_err();
        assert_eq!(error.kind, ReplyErrorKind::AlreadyExists);

        end.send(Ok(())).unwrap();
        let done = ended(&jobs, &id).await;
        assert_eq!(done.state(), JobState::Succeeded);
        assert!(done.ended.is_some());
        let Some(job::Kind::Upload(progress)) = done.kind else {
            panic!("an upload's progress");
        };
        assert_eq!(progress.bytes_read, 1);

        // Done, it is still answered as done rather than started again.
        let again = jobs.start_upload(upload(7, "snap-a")).await.unwrap();
        assert_eq!(again.state(), JobState::Succeeded);
    }

    #[tokio::test]
    async fn a_failed_job_starts_again() {
        let (jobs, end, mut events) = jobs(Duration::from_secs(60));
        let id = jobs
            .start_upload(upload(1, "snap"))
            .await
            .unwrap()
            .id
            .unwrap();
        end.send(Err(ReplyError {
            kind: ReplyErrorKind::Unavailable,
            resource: ResourceKind::DrVolume,
            source: "the store".to_string(),
            extra: "did not answer".to_string(),
        }))
        .unwrap();
        let failed = ended(&jobs, &id).await;
        assert_eq!(failed.state(), JobState::Failed);
        let error = ReplyError::from(failed.error.unwrap());
        assert_eq!(error.kind, ReplyErrorKind::Unavailable);

        // Even from another snapshot: a failed job holds nothing anyone relies on.
        let again = jobs.start_upload(upload(1, "other")).await.unwrap();
        assert_eq!(again.state(), JobState::Running);
        assert_eq!(events.recv().await, Some("started"));
        assert_eq!(events.recv().await, Some("dropped"));
        assert_eq!(events.recv().await, Some("started"));
    }

    #[tokio::test]
    async fn a_cancelled_job_stops() {
        let (jobs, _end, mut events) = jobs(Duration::from_secs(60));
        let id = jobs
            .start_upload(upload(1, "snap"))
            .await
            .unwrap()
            .id
            .unwrap();
        assert_eq!(events.recv().await, Some("started"));

        let cancelled = jobs.cancel_job(id.clone()).await.unwrap();
        assert_eq!(cancelled.state(), JobState::Cancelled);
        assert_eq!(events.recv().await, Some("dropped"));
        assert_eq!(ended(&jobs, &id).await.state(), JobState::Cancelled);
    }

    #[tokio::test]
    async fn an_ended_job_is_forgotten() {
        let retention = Duration::from_millis(50);
        let (jobs, end, _events) = jobs(retention);
        let id = jobs
            .start_upload(upload(1, "snap"))
            .await
            .unwrap()
            .id
            .unwrap();
        end.send(Ok(())).unwrap();
        ended(&jobs, &id).await;
        tokio::time::sleep(retention * 4).await;

        let Err(error) = jobs.watch_job(id.clone()).await else {
            panic!("a forgotten job");
        };
        assert_eq!(error.kind, ReplyErrorKind::NotFound);
        assert!(jobs.list_jobs().await.unwrap().is_empty());
        let error = jobs.cancel_job(id).await.unwrap_err();
        assert_eq!(error.kind, ReplyErrorKind::NotFound);
    }

    /// Work that ends as soon as it starts, as the mover's does until it moves data.
    struct Instant;
    #[tonic::async_trait]
    impl Work for Instant {
        async fn upload(&self, _req: UploadRequest, _: Progress) -> Result<(), ReplyError> {
            Ok(())
        }
        async fn download(&self, _req: DownloadRequest, _: Progress) -> Result<(), ReplyError> {
            Ok(())
        }
    }

    /// Work ending on another thread before its start is recorded still ends the job: the
    /// end waits on the start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_job_that_ends_at_once_ends() {
        let jobs = Jobs::new(Arc::new(Instant), Duration::from_secs(60));
        for seq in 0..200 {
            let id = jobs
                .start_upload(upload(seq, "snap"))
                .await
                .unwrap()
                .id
                .unwrap();
            assert_eq!(ended(&jobs, &id).await.state(), JobState::Succeeded);
        }
    }

    #[tokio::test]
    async fn a_job_names_its_relationship() {
        let (jobs, _end, _events) = jobs(Duration::from_secs(60));
        let error = jobs
            .start_upload(UploadRequest::default())
            .await
            .unwrap_err();
        assert_eq!(error.kind, ReplyErrorKind::InvalidArgument);
        let download = DownloadRequest {
            relationship: upload(1, "snap").relationship,
            ..Default::default()
        };
        let error = jobs.start_download(download).await.unwrap_err();
        assert_eq!(error.kind, ReplyErrorKind::InvalidArgument);
        assert!(jobs.list_jobs().await.unwrap().is_empty());
    }
}
