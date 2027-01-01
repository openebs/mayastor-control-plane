use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    sync::{Arc, LazyLock, Mutex, MutexGuard, Once},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

static SLOTS: LazyLock<Slots> = LazyLock::new(|| {
    let threads = test_threads(std::env::args(), std::env::var("RUST_TEST_THREADS").ok());
    // It's limited by how many clusters can have their own cores.
    let count = threads.min(deployer_lib::max_slots());
    if count < threads {
        eprintln!("There are only enough cores for {count} clusters at the same time");
    }
    Slots::new(count, usable_hugepages_mib(free_hugepages_mib()))
});

/// How many clusters may run at the same time: one for each test thread, if we were explicitly
/// given how many, by the same means as the test harness. Otherwise it's just the one, as the
/// harness' default is meant for tests which are a lot lighter than ours.
fn test_threads(mut args: impl Iterator<Item = String>, env: Option<String>) -> u32 {
    const ARG: &str = "--test-threads";
    let arg = args.find_map(|arg| match arg.strip_prefix(ARG)? {
        "" => Some(None),
        value => value.strip_prefix('=').map(|value| Some(value.to_string())),
    });
    let threads = match arg {
        // the value is the next argument
        Some(None) => args.next(),
        Some(value) => value,
        None => env,
    };
    threads.and_then(|t| t.parse().ok()).unwrap_or(1).max(1)
}

/// The free hugepages, in MiB.
fn free_hugepages_mib() -> u32 {
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let value = |key: &str| {
        let line = meminfo.lines().find_map(|line| line.strip_prefix(key));
        line.and_then(|line| line.split_whitespace().next()?.parse::<u64>().ok())
            .unwrap_or_default()
    };
    (value("HugePages_Free:") * value("Hugepagesize:") / 1024) as u32
}

/// What an io-engine uses, before any pools are created.
const IO_ENGINE_MIB: u32 = 960;

/// How much of the free hugepages may be used by all clusters.
/// Tests may restart any io-engine, which then needs this much to be free in order to start,
/// even if it doesn't use it all. It has given back its own by then, so that much is not lost.
fn usable_hugepages_mib(free: u32) -> u32 {
    const START_MIB: u32 = 2048;
    free.saturating_sub(START_MIB - IO_ENGINE_MIB)
}

/// The hugepages needed by a cluster with the given number of io-engines, and whose malloc
/// pools add up to the given size, as these are also made of hugepages.
/// If it's not known which pools it will have, then set some aside.
pub(crate) fn cluster_hugepages_mib(io_engines: u32, malloc_pools_mib: Option<u32>) -> u32 {
    /// For each io-engine, enough for the malloc pools which tests usually create.
    const POOLS_MIB: u32 = 200;
    io_engines * IO_ENGINE_MIB + malloc_pools_mib.unwrap_or(io_engines * POOLS_MIB)
}

/// The slots where clusters can run, at most one on each.
#[derive(Clone)]
struct Slots {
    count: usize,
    max_hugepages: u32,
    state: Arc<Mutex<State>>,
    /// Notified when a cluster which is waiting might be able to run.
    changed: Arc<Notify>,
}

struct State {
    /// The free slots.
    free: BTreeSet<u32>,
    /// The hugepages which are not set aside for the running clusters, in MiB.
    hugepages: u32,
    /// Whether there's an exclusive cluster running.
    exclusive: bool,
    /// The clusters waiting for a slot, in order of arrival.
    waiting: BTreeMap<u64, Request>,
    next_id: u64,
}

/// Why a cluster is waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum WaitingFor {
    /// All the slots are taken.
    Slot,
    /// It needs the first slot, which is taken.
    FirstSlot,
    /// There aren't enough hugepages left.
    Hugepages,
    /// It's exclusive, so for all others to finish.
    Others,
    /// Another which is exclusive is running.
    Exclusive,
}

/// Where a cluster can run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Needs {
    /// Alongside others, on any of the slots.
    AnySlot,
    /// Alongside others, but only on the first slot, which is the one with the published ports.
    FirstSlot,
    /// Not alongside others.
    Exclusive,
}

/// What a cluster needs in order to run.
#[derive(Clone, Copy)]
struct Request {
    needs: Needs,
    /// The hugepages, in MiB.
    hugepages: u32,
}

impl State {
    /// The next cluster to run, if any of those waiting can run already.
    /// That's the largest which fits, rather than the first one, so the slots aren't left idle
    /// behind one which has to wait. If the first slot is free then it's for those which need it,
    /// or the others could keep it taken. The exclusive ones need everything else to stop, so
    /// leave them for when there's nothing else to run.
    fn next(&self, slots: usize) -> Option<u64> {
        if self.exclusive {
            return None;
        }
        let shared = self
            .waiting
            .iter()
            .filter(|(_, r)| r.needs != Needs::Exclusive);
        if shared.clone().next().is_none() {
            let idle = self.free.len() == slots;
            return self.waiting.keys().next().copied().filter(|_| idle);
        }
        if self.free.is_empty() {
            return None;
        }
        let first_is_free = self.free.contains(&0);
        shared
            .filter(|(_, r)| first_is_free || r.needs != Needs::FirstSlot)
            .filter(|(_, r)| r.hugepages <= self.hugepages)
            .max_by_key(|(id, r)| {
                let first = r.needs == Needs::FirstSlot;
                (first, r.hugepages, std::cmp::Reverse(**id))
            })
            .map(|(id, _)| *id)
    }
}

impl std::fmt::Display for WaitingFor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            WaitingFor::Slot => "for a free slot",
            WaitingFor::FirstSlot => "for the first slot",
            WaitingFor::Hugepages => "for hugepages",
            WaitingFor::Others => "to run alone",
            WaitingFor::Exclusive => "for a test running alone",
        })
    }
}

impl State {
    /// What the given request is waiting for.
    fn waiting_for(&self, request: &Request) -> WaitingFor {
        if self.exclusive {
            WaitingFor::Exclusive
        } else if request.needs == Needs::Exclusive {
            WaitingFor::Others
        } else if self.free.is_empty() {
            WaitingFor::Slot
        } else if request.needs == Needs::FirstSlot && !self.free.contains(&0) {
            WaitingFor::FirstSlot
        } else {
            WaitingFor::Hugepages
        }
    }
}

impl Slots {
    fn new(count: u32, max_hugepages: u32) -> Self {
        Self {
            count: count as usize,
            max_hugepages,
            state: Arc::new(Mutex::new(State {
                free: (0..count).collect(),
                hugepages: max_hugepages,
                exclusive: false,
                waiting: BTreeMap::new(),
                next_id: 0,
            })),
            changed: Arc::new(Notify::new()),
        }
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
    async fn acquire(&self, needs: Needs, hugepages: u32) -> ClusterSlot {
        // One which needs too much still gets to run, once there are no others.
        let hugepages = hugepages.min(self.max_hugepages);
        let request = Request { needs, hugepages };
        let waiter = Waiter::new(self, request);
        // How long it waited for each reason.
        let mut waited = BTreeMap::<WaitingFor, Duration>::new();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Get notified of what changes from here on, even before we await.
            changed.as_mut().enable();
            let waiting_for = {
                let mut state = self.state();
                if state.next(self.count) == Some(waiter.id) {
                    state.hugepages -= hugepages;
                    state.exclusive = needs == Needs::Exclusive;
                    let index = state.free.pop_first().expect("a free slot");
                    return ClusterSlot {
                        index,
                        hugepages,
                        slots: self.clone(),
                        // the test harness names each test thread after the test
                        test: std::thread::current().name().unwrap_or("?").to_string(),
                        waited,
                        since: Instant::now(),
                    };
                }
                state.waiting_for(&request)
            };
            let since = Instant::now();
            changed.await;
            *waited.entry(waiting_for).or_default() += since.elapsed();
        }
    }
}

/// A cluster waiting for a slot, until it's dropped.
struct Waiter<'a> {
    id: u64,
    slots: &'a Slots,
}
impl<'a> Waiter<'a> {
    fn new(slots: &'a Slots, request: Request) -> Self {
        let mut state = slots.state();
        let id = state.next_id;
        state.next_id += 1;
        state.waiting.insert(id, request);
        Self { id, slots }
    }
}
impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.slots.state().waiting.remove(&self.id);
        // Whether we got a slot or gave up on it, it may now be the turn of another.
        self.slots.changed.notify_waiters();
    }
}

/// A slot where a cluster runs, which is given back on drop.
pub(crate) struct ClusterSlot {
    index: u32,
    hugepages: u32,
    slots: Slots,
    /// The test which asked for it, as it may be given back from another thread.
    test: String,
    waited: BTreeMap<WaitingFor, Duration>,
    since: Instant,
}
impl ClusterSlot {
    /// Wait for a slot where the cluster can run, and for enough hugepages, in MiB.
    pub(crate) async fn acquire(needs: Needs, hugepages: u32) -> Self {
        static REPORT_HOOK: Once = Once::new();
        REPORT_HOOK.call_once(|| {
            shutdown_hooks::add_shutdown_hook(print_report);
        });
        SLOTS.acquire(needs, hugepages).await
    }
    /// Add ourselves to the report of the test.
    fn report(&self) {
        let mut report = REPORT.lock().unwrap();
        let times = report.entry(self.test.clone()).or_default();
        times.ran += self.since.elapsed();
        for (reason, waited) in &self.waited {
            *times.waited.entry(*reason).or_default() += *waited;
        }
    }
    /// The index of the slot, unless it's the only one: then there are no other clusters to
    /// be told apart from, so the cluster can keep the plain container names, ex: core.
    pub(crate) fn index(&self) -> Option<u32> {
        (self.slots.count > 1).then_some(self.index)
    }
}
impl Drop for ClusterSlot {
    fn drop(&mut self) {
        self.report();
        {
            let mut state = self.slots.state();
            state.free.insert(self.index);
            state.hugepages += self.hugepages;
            // An exclusive cluster is the only one running, so if there was one it was us.
            state.exclusive = false;
            if self.slots.count > 1 && state.free.len() == self.slots.count {
                // No cluster can start until we let go of the lock, so nothing needs the network.
                // This has no effect if there are containers left by a failed test.
                let _ = std::process::Command::new("docker")
                    .args(["network", "rm", deployer_lib::SLOTS_NETWORK])
                    .output();
            }
        }
        self.slots.changed.notify_waiters();
    }
}

/// The times of each test which had a cluster.
static REPORT: Mutex<BTreeMap<String, TestTimes>> = Mutex::new(BTreeMap::new());

#[derive(Default)]
struct TestTimes {
    /// How long it waited for its cluster to be able to run.
    waited: BTreeMap<WaitingFor, Duration>,
    /// How long it had the cluster for, including starting and removing it.
    ran: Duration,
}

/// Print how long each test waited for its cluster and then ran for, starting with the longest.
/// This is written directly, as the test harness would hide it.
/// It's also added to the file set by `CLUSTER_TEST_TIMES`, if any, for all the test binaries to
/// be reported together.
extern "C" fn print_report() {
    let report = format_report(&REPORT.lock().unwrap());
    let _ = std::io::stderr().write_all(report.as_bytes());

    let Some(path) = std::env::var_os("CLUSTER_TEST_TIMES").filter(|path| !path.is_empty()) else {
        return;
    };
    // Test binaries are named $name-$hash.
    let bin = std::env::current_exe().unwrap_or_default();
    let bin = bin.file_stem().unwrap_or_default().to_string_lossy();
    let bin = bin.rsplit_once('-').map_or(&*bin, |(name, _)| name);
    let result = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .and_then(|mut file| file.write_all(format!("\n== {bin}{report}").as_bytes()));
    if let Err(error) = result {
        let _ = writeln!(std::io::stderr(), "Failed to write to {path:?}: {error}");
    }
}

fn format_report(report: &BTreeMap<String, TestTimes>) -> String {
    let secs = |d: Duration| format!("{:.1}s", d.as_secs_f64());
    let mut tests = report.iter().collect::<Vec<_>>();
    tests.sort_by_key(|(_, times)| std::cmp::Reverse(times.ran));

    let mut out = format!("\n{:>8} {:>8}  cluster test times\n", "ran", "waited");
    let mut total = TestTimes::default();
    for (test, times) in tests {
        let waited = times.waited.values().sum::<Duration>();
        // what's too short to matter is not worth a reason
        let reasons = times
            .waited
            .iter()
            .filter(|(_, waited)| waited.as_millis() >= 100)
            .map(|(reason, waited)| format!("{reason}: {}", secs(*waited)))
            .collect::<Vec<_>>();
        let reasons = match reasons.is_empty() {
            true => String::new(),
            false => format!(" ({})", reasons.join(", ")),
        };
        let (ran, waited) = (secs(times.ran), secs(waited));
        out += &format!("{ran:>8} {waited:>8}  {test}{reasons}\n");

        total.ran += times.ran;
        for (reason, waited) in &times.waited {
            *total.waited.entry(*reason).or_default() += *waited;
        }
    }
    let waited = secs(total.waited.values().sum());
    out += &format!("{:>8} {waited:>8}  total\n", secs(total.ran));
    out
}

#[cfg(test)]
mod tests {
    use super::{Needs::*, *};
    use std::future::Future;

    /// Whether the future has to wait.
    async fn waits<T>(future: impl Future<Output = T>) -> bool {
        tokio::time::timeout(Duration::ZERO, future).await.is_err()
    }

    #[test]
    fn threads() {
        let threads = |args: &str, env: Option<&str>| {
            test_threads(args.split(' ').map(Into::into), env.map(Into::into))
        };
        assert_eq!(threads("bin deployer::", None), 1);
        assert_eq!(threads("bin deployer::", Some("3")), 3);
        assert_eq!(threads("bin --test-threads=2", None), 2);
        assert_eq!(threads("bin --test-threads 2 deployer::", None), 2);
        assert_eq!(threads("bin --test-threads=2", Some("3")), 2);
    }

    #[tokio::test]
    async fn slots() {
        let slots = Slots::new(2, 6);
        let first = slots.acquire(AnySlot, 1).await;
        let second = slots.acquire(AnySlot, 1).await;
        assert_eq!((first.index(), second.index()), (Some(0), Some(1)));
        assert!(waits(slots.acquire(AnySlot, 1)).await);

        // the one given back is the one reused
        drop(first);
        let first = slots.acquire(AnySlot, 1).await;
        assert_eq!(first.index(), Some(0));

        // exclusive needs both
        drop(first);
        assert!(waits(slots.acquire(Exclusive, 1)).await);
        drop(second);
        let exclusive = slots.acquire(Exclusive, 1).await;
        assert_eq!(exclusive.index(), Some(0));
        assert!(waits(slots.acquire(AnySlot, 1)).await);
        drop(exclusive);
        assert_eq!(slots.acquire(AnySlot, 1).await.index(), Some(0));
    }

    #[tokio::test]
    async fn single_slot() {
        let slots = Slots::new(1, 6);
        let only = slots.acquire(AnySlot, 1).await;
        assert_eq!(only.index(), None);
        assert!(waits(slots.acquire(Exclusive, 1)).await);
        drop(only);
        assert_eq!(slots.acquire(Exclusive, 1).await.index(), None);
    }

    #[tokio::test]
    async fn hugepages() {
        assert_eq!(cluster_hugepages_mib(0, None), 0);
        assert_eq!(cluster_hugepages_mib(2, None), 2320);
        assert_eq!(cluster_hugepages_mib(2, Some(0)), 1920);
        assert_eq!(cluster_hugepages_mib(2, Some(600)), 2520);

        assert_eq!(usable_hugepages_mib(0), 0);
        let slots = Slots::new(2, usable_hugepages_mib(8 * 1024));
        let three = cluster_hugepages_mib(3, None);
        let four = cluster_hugepages_mib(4, None);

        let first = slots.acquire(AnySlot, three).await;
        assert!(waits(slots.acquire(AnySlot, four)).await);
        let second = slots.acquire(AnySlot, three).await;
        drop((first, second));

        // 7 io-engines do fit if there are no malloc pools
        let first = slots
            .acquire(AnySlot, cluster_hugepages_mib(4, Some(0)))
            .await;
        let second = slots
            .acquire(AnySlot, cluster_hugepages_mib(3, Some(0)))
            .await;
        drop((first, second));

        // more than there's room for, so it runs alone
        let many = slots.acquire(AnySlot, cluster_hugepages_mib(8, None)).await;
        assert!(waits(slots.acquire(AnySlot, 1)).await);
        drop(many);
        slots.acquire(AnySlot, 1).await;
    }

    #[tokio::test]
    async fn order() {
        let slots = Slots::new(2, 100);
        let acquire = |needs, hugepages| {
            let slots = slots.clone();
            let task = tokio::spawn(async move { slots.acquire(needs, hugepages).await });
            task
        };
        let running = slots.acquire(AnySlot, 60).await;
        let exclusive = acquire(Exclusive, 10);
        let large = acquire(AnySlot, 50);
        let small = acquire(AnySlot, 10);

        // the small one fits, so it doesn't wait behind the others
        let small = small.await.unwrap();
        assert!(!large.is_finished());
        drop(running);
        let large = large.await.unwrap();

        // the exclusive one only goes when there's nothing else
        let last = acquire(AnySlot, 100);
        drop(small);
        tokio::task::yield_now().await;
        assert!(!last.is_finished() && !exclusive.is_finished());
        drop(large);
        let last = last.await.unwrap();
        assert!(!exclusive.is_finished());
        drop(last);
        exclusive.await.unwrap();

        // one which gives up doesn't get in the way of the others
        let running = slots.acquire(AnySlot, 100).await;
        assert!(waits(slots.acquire(AnySlot, 100)).await);
        drop(running);
        slots.acquire(Exclusive, 1).await;
    }

    #[test]
    fn report() {
        let times = |ran, waited: &[(WaitingFor, u64)]| TestTimes {
            ran: Duration::from_millis(ran),
            waited: waited
                .iter()
                .map(|(reason, ms)| (*reason, Duration::from_millis(*ms)))
                .collect(),
        };
        let report = BTreeMap::from([
            ("a".to_string(), times(2000, &[(WaitingFor::Slot, 20)])),
            (
                "b".to_string(),
                times(
                    12340,
                    &[(WaitingFor::Hugepages, 4200), (WaitingFor::Others, 1000)],
                ),
            ),
        ]);
        let expected = [
            "",
            "     ran   waited  cluster test times",
            "   12.3s     5.2s  b (for hugepages: 4.2s, to run alone: 1.0s)",
            "    2.0s     0.0s  a",
            "   14.3s     5.2s  total",
            "",
        ];
        assert_eq!(format_report(&report), expected.join("\n"));
    }

    #[tokio::test]
    async fn first_slot() {
        let slots = Slots::new(2, 100);
        let first = slots.acquire(AnySlot, 10).await;
        let second = slots.acquire(FirstSlot, 10);
        tokio::pin!(second);
        assert!(waits(second.as_mut()).await);

        // others can still use the second slot
        let any = slots.acquire(AnySlot, 10).await;
        assert_eq!((first.index(), any.index()), (Some(0), Some(1)));
        // but don't get the first one ahead of those which need it
        let larger = slots.acquire(AnySlot, 50);
        tokio::pin!(larger);
        assert!(waits(larger.as_mut()).await);
        drop(first);
        assert!(waits(larger.as_mut()).await);
        assert_eq!(second.await.index(), Some(0));
    }
}
