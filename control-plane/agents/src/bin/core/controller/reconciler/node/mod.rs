mod nexus;
mod purge;
mod snapshot;

use crate::controller::{
    reconciler::node::{
        nexus::NodeNexusReconciler, purge::NodePurgeReconciler,
        snapshot::NodeSnapshotGarbageCollector,
    },
    task_poller::{PollContext, PollPeriods, PollResult, PollTimer, TaskPoller},
};

/// Node reconciler loop which moves nexuses from draining nodes
/// and resumes interrupted node purge operations.
#[derive(Debug)]
pub(crate) struct NodeReconciler {
    counter: PollTimer,
    poll_targets: Vec<Box<dyn TaskPoller>>,
}
impl NodeReconciler {
    /// Return new `Self` with the provided period. and garbage collection periods.
    pub(crate) fn from(period: PollPeriods, gc_periods: PollPeriods) -> Self {
        NodeReconciler {
            counter: PollTimer::from(period),
            poll_targets: vec![
                Box::new(NodeNexusReconciler::new()),
                Box::new(NodeSnapshotGarbageCollector::new(gc_periods)),
                Box::new(NodePurgeReconciler::new()),
            ],
        }
    }
    /// Return new `Self` with the default period. and the given garbage collection periods.
    pub(crate) fn new(gc_periods: PollPeriods) -> Self {
        Self::from(1, gc_periods)
    }
}

#[async_trait::async_trait]
impl TaskPoller for NodeReconciler {
    async fn poll(&mut self, context: &PollContext) -> PollResult {
        let mut results = Vec::with_capacity(self.poll_targets.len());
        for target in &mut self.poll_targets {
            results.push(target.try_poll(context).await);
        }
        Self::squash_results(results)
    }

    async fn poll_timer(&mut self, _context: &PollContext) -> bool {
        self.counter.poll()
    }
}
