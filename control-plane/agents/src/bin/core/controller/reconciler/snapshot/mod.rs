use crate::controller::{
    reconciler::snapshot::garbage_collector::GarbageCollector,
    task_poller::{PollContext, PollPeriods, PollResult, PollTimer, TaskPoller},
};

mod garbage_collector;

/// VolumeSnapshot Reconciler.
#[derive(Debug)]
pub(crate) struct VolumeSnapshotReconciler {
    counter: PollTimer,
    poll_targets: Vec<Box<dyn TaskPoller>>,
}
impl VolumeSnapshotReconciler {
    /// Return new `Self` with the provided period. and garbage collection periods.
    pub(crate) fn from(period: PollPeriods, gc_periods: PollPeriods) -> Self {
        VolumeSnapshotReconciler {
            counter: PollTimer::from(period),
            poll_targets: vec![Box::new(GarbageCollector::new(gc_periods))],
        }
    }
    /// Return new `Self` with the default period. and the given garbage collection periods.
    pub(crate) fn new(gc_periods: PollPeriods) -> Self {
        Self::from(1, gc_periods)
    }
}

#[async_trait::async_trait]
impl TaskPoller for VolumeSnapshotReconciler {
    async fn poll(&mut self, context: &PollContext) -> PollResult {
        let mut results = vec![];
        for target in &mut self.poll_targets {
            results.push(target.try_poll(context).await);
        }
        Self::squash_results(results)
    }

    async fn poll_timer(&mut self, _context: &PollContext) -> bool {
        self.counter.poll()
    }
}
