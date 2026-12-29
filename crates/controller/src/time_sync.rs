//! `--enable-time-sync`: gives the time to every node with the TimeSynchronization
//! cluster, and the time zone with its daylight saving changes to those that keep a
//! local time. When and what follows matterjs-server's `TimeSyncManager`:
//!
//! - a first round once the nodes had time to connect after the start, then one every
//!   24 hours, or just after the next change of the host's offset if that is sooner;
//! - a node that connects later, at most once per 24 hours;
//! - a node that reports `timeFailure`, i.e. that it has no usable time.
//!
//! Unlike there, nothing is sent while the host's own clock is not synchronized: a
//! wrong time is worse than none, because devices check certificates with it.

pub mod zone;

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::real::MatterController;
use crate::stack_api::{NodeConnState, Stack, StackError, StackEvent};
use zone::ZonePlan;

const CLUSTER: u32 = 0x38;
const TIME_FAILURE_EVENT: u32 = 3;
const GRANULARITY: &str = "0/56/1";
const TIME_ZONE: &str = "0/56/5";
const TIME_ZONE_LIST_MAX_SIZE: &str = "0/56/10";
const DST_OFFSET_LIST_MAX_SIZE: &str = "0/56/11";
/// Both lists hold two entries when a device does not say.
const DEFAULT_LIST_MAX_SIZE: u64 = 2;

const GRANULARITY_MILLISECONDS: u8 = 3;
const TIME_SOURCE_ADMIN: u8 = 2;
/// 2000-01-01, where Matter starts counting.
const MATTER_EPOCH: i64 = 946_684_800;

const STARTUP_DELAY: Duration = Duration::from_secs(180);
const STARTUP_DELAY_PER_NODE: Duration = Duration::from_secs(10);
const ROUND_INTERVAL: Duration = Duration::from_secs(24 * 3600);
/// A round for an offset change runs just after it, so that it sees the new state.
const AFTER_CHANGE: Duration = Duration::from_secs(60);
const BETWEEN_NODES: Duration = Duration::from_secs(2);
const CONNECT_COOLDOWN: Duration = Duration::from_secs(24 * 3600);
const TIME_FAILURE_COOLDOWN: Duration = Duration::from_secs(60);
/// Keeps a round and a new connection from both sending to one node.
const RECENTLY: Duration = Duration::from_secs(60);
/// How soon to look again when the host's clock was not synchronized.
const CLOCK_RETRY: Duration = Duration::from_secs(300);

/// What time sync needs to know from the stack's events.
enum Observed {
    Connected(u64),
    Disconnected(u64),
    /// `None`: the node has no TimeSynchronization cluster.
    Attributes(u64, Option<Capabilities>),
    TimeFailure(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Capabilities {
    /// How many entries its TimeZone and DSTOffset lists hold; `None` without the
    /// TimeZone feature.
    zone_lists: Option<(u64, u64)>,
    /// A battery device that may answer only after hours.
    long_idle: bool,
}

impl Capabilities {
    fn of(attributes: &BTreeMap<String, Value>) -> Option<Self> {
        attributes.get(GRANULARITY)?;
        let size = |path: &str| attributes.get(path).and_then(Value::as_u64).unwrap_or(DEFAULT_LIST_MAX_SIZE);
        let bits = |path: &str| attributes.get(path).and_then(Value::as_u64).unwrap_or(0);
        Some(Self {
            zone_lists: attributes.contains_key(TIME_ZONE)
                .then(|| (size(TIME_ZONE_LIST_MAX_SIZE), size(DST_OFFSET_LIST_MAX_SIZE))),
            // IcdManagement: OperatingMode is LIT, with the LongIdleTimeSupport feature,
            // on a node with Matter 1.4 or later.
            long_idle: bits("0/70/8") == 1 && bits("0/70/65532") & 0x4 != 0 && bits("0/40/21") >= 0x0104_0000,
        })
    }
}

/// Hands the stack's events to [`run`]. Does nothing when time sync is off.
pub struct Observer(Option<mpsc::UnboundedSender<Observed>>);

pub struct Observations(mpsc::UnboundedReceiver<Observed>);

pub fn channel(enabled: bool) -> (Observer, Option<Observations>) {
    if !enabled {
        return (Observer(None), None);
    }
    let (tx, rx) = mpsc::unbounded_channel();
    (Observer(Some(tx)), Some(Observations(rx)))
}

impl Observer {
    pub fn observe(&self, event: &StackEvent) {
        let Some(tx) = &self.0 else { return };
        let observed = match event {
            StackEvent::NodeState { node_id, state: NodeConnState::Connected { .. } } => Observed::Connected(*node_id),
            StackEvent::NodeState { node_id, state: NodeConnState::Reconnecting } => Observed::Disconnected(*node_id),
            StackEvent::PrimingSnapshot { node_id, attributes } =>
                Observed::Attributes(*node_id, Capabilities::of(attributes)),
            StackEvent::NodeEvent { node_id, event }
                if event.cluster_id == CLUSTER && event.event_id == TIME_FAILURE_EVENT => Observed::TimeFailure(*node_id),
            _ => return,
        };
        let _ = tx.send(observed);
    }
}

/// Whether the kernel considers the host's clock synchronized.
fn host_clock_is_synchronized() -> bool {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `timex` is plain data for which all zeroes is valid, and with
        // `modes` 0 the call only reads the clock's state into it.
        let (result, status) = unsafe {
            let mut state: libc::timex = std::mem::zeroed();
            (libc::adjtimex(&mut state), state.status)
        };
        result >= 0 && status & libc::STA_UNSYNC == 0
    }
    // No such question to ask elsewhere: the operator turned this on.
    #[cfg(not(target_os = "linux"))]
    true
}

#[derive(Default)]
struct Node {
    connected: bool,
    capabilities: Option<Capabilities>,
    syncing: bool,
    last: Option<Instant>,
    last_on_connect: Option<Instant>,
    last_on_failure: Option<Instant>,
}

fn within(last: Option<Instant>, duration: Duration) -> bool {
    last.is_some_and(|last| last.elapsed() < duration)
}

struct TimeSync {
    ctrl: Arc<MatterController>,
    clock_is_synchronized: fn() -> bool,
    nodes: BTreeMap<u64, Node>,
    /// The nodes the running round still has to do. `None` between rounds.
    round: Option<VecDeque<u64>>,
    /// The next round, or the next node of the running one.
    next: Option<Instant>,
    /// Set by the first round: from then on, connecting nodes are synchronized at once.
    started: bool,
    clock_warned: bool,
    syncs: JoinSet<(u64, Result<(), StackError>)>,
    /// The sync the running round waits for.
    waiting_for: Option<u64>,
}

/// Runs until the stack's events end.
pub async fn run(ctrl: Arc<MatterController>, observations: Observations) {
    run_with(ctrl, observations, host_clock_is_synchronized).await
}

async fn run_with(ctrl: Arc<MatterController>, mut observations: Observations, clock_is_synchronized: fn() -> bool) {
    let mut sync = TimeSync {
        ctrl, clock_is_synchronized,
        nodes: BTreeMap::new(), round: None, next: None, started: false,
        clock_warned: false, syncs: JoinSet::new(), waiting_for: None,
    };
    loop {
        tokio::select! {
            observed = observations.0.recv() => match observed {
                Some(observed) => sync.observed(observed),
                None => return,
            },
            Some(done) = sync.syncs.join_next(), if !sync.syncs.is_empty() => {
                if let Ok((node_id, result)) = done {
                    sync.finished(node_id, result);
                }
            }
            _ = tokio::time::sleep_until(sync.next.unwrap_or_else(Instant::now)), if sync.next.is_some() => {
                sync.next = None;
                sync.step();
            }
        }
    }
}

impl TimeSync {
    fn observed(&mut self, observed: Observed) {
        match observed {
            Observed::Connected(node_id) => self.nodes.entry(node_id).or_default().connected = true,
            Observed::Disconnected(node_id) => self.nodes.entry(node_id).or_default().connected = false,
            Observed::Attributes(node_id, capabilities) => {
                let node = self.nodes.entry(node_id).or_default();
                let new = node.capabilities.is_none() && capabilities.is_some();
                node.capabilities = capabilities;
                if capabilities.is_none() { return; }
                if new {
                    tracing::info!("Registered node {node_id} for time synchronization");
                }
                if self.started {
                    self.sync_on_connect(node_id);
                }
                if self.next.is_none() && self.round.is_none() {
                    let nodes = self.ctrl.registry.len() as u32;
                    let delay = STARTUP_DELAY + STARTUP_DELAY_PER_NODE * nodes;
                    tracing::info!("Time synchronization of all nodes in {}s", delay.as_secs());
                    self.next = Some(Instant::now() + delay);
                }
            }
            Observed::TimeFailure(node_id) => {
                tracing::debug!("Node {node_id} reports that it has no usable time");
                self.sync_on_failure(node_id);
            }
        }
    }

    /// The node, if it is one to send a time to now.
    fn eligible(&mut self, node_id: u64) -> Option<&mut Node> {
        if !self.ctrl.registry.contains(node_id) {
            self.nodes.remove(&node_id);
            return None;
        }
        self.nodes.get_mut(&node_id).filter(|n| n.connected && n.capabilities.is_some() && !n.syncing)
    }

    fn sync_on_connect(&mut self, node_id: u64) {
        let Some(node) = self.eligible(node_id) else { return };
        if within(node.last, RECENTLY) || within(node.last_on_connect, CONNECT_COOLDOWN) { return; }
        if !self.clock_ok() { return; }
        self.nodes.entry(node_id).or_default().last_on_connect = Some(Instant::now());
        self.sync(node_id);
    }

    /// Not held off by a recent sync: the node says that it did not help. During the
    /// start the first round answers all of them, since a power cut makes many at once.
    fn sync_on_failure(&mut self, node_id: u64) {
        let started = self.started;
        let Some(node) = self.eligible(node_id) else { return };
        if !started || within(node.last_on_failure, TIME_FAILURE_COOLDOWN) { return; }
        if !self.clock_ok() { return; }
        self.nodes.entry(node_id).or_default().last_on_failure = Some(Instant::now());
        self.sync(node_id);
    }

    /// Without a synchronized clock, the next round is a new try, soon.
    fn clock_ok(&mut self) -> bool {
        if (self.clock_is_synchronized)() {
            if std::mem::take(&mut self.clock_warned) {
                tracing::info!("The clock of this host is synchronized now, time synchronization continues");
            }
            return true;
        }
        if !std::mem::replace(&mut self.clock_warned, true) {
            tracing::warn!(
                "The clock of this host is not synchronized (NTP), so no time is sent to the nodes. \
                 Checking again every {} minutes", CLOCK_RETRY.as_secs() / 60);
        }
        if self.round.is_none() {
            let retry = Instant::now() + CLOCK_RETRY;
            self.next = Some(self.next.map_or(retry, |next| next.min(retry)));
        }
        false
    }

    fn sync(&mut self, node_id: u64) {
        let Some(node) = self.nodes.get_mut(&node_id) else { return };
        let Some(capabilities) = node.capabilities else { return };
        node.syncing = true;
        node.last = Some(Instant::now());
        let stack = self.ctrl.stack.clone();
        self.syncs.spawn(async move { (node_id, send_time(&*stack, node_id, capabilities).await) });
    }

    fn finished(&mut self, node_id: u64, result: Result<(), StackError>) {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.syncing = false;
        }
        match result {
            Ok(()) => tracing::info!("Synced time on node {node_id}"),
            // TimeNotAccepted: the node has a better source, as it may.
            Err(e) if e.message.ends_with("cluster status 0x02") =>
                tracing::info!("Node {node_id} declined the provided time"),
            Err(e) => tracing::warn!("Failed to sync time on node {node_id}: {}", e.message),
        }
        if self.waiting_for == Some(node_id) {
            self.waiting_for = None;
            self.next = Some(Instant::now() + BETWEEN_NODES);
        }
    }

    /// Starts a round, or does the next node of the running one.
    fn step(&mut self) {
        if self.round.is_none() {
            if !self.clock_ok() { return; }
            self.started = true;
            self.round = Some(self.nodes.keys().copied().collect());
        }
        while let Some(node_id) = self.round.as_mut().and_then(VecDeque::pop_front) {
            let due = self.due(node_id);
            if due.is_some_and(|c| !c.long_idle) {
                self.sync(node_id);
                self.waiting_for = Some(node_id);
                return;
            }
        }
        // Last and all at once, because each may keep its sync waiting for long.
        for node_id in self.nodes.keys().copied().collect::<Vec<_>>() {
            if self.due(node_id).is_some_and(|c| c.long_idle) {
                self.sync(node_id);
            }
        }
        self.round = None;
        // Without nodes there is nothing to wake up for; the next one starts anew.
        if self.nodes.values().any(|n| n.capabilities.is_some()) {
            let delay = next_round(zone::host_zone(), unix_now().as_secs() as i64);
            tracing::debug!("Next time synchronization in {}s", delay.as_secs());
            self.next = Some(Instant::now() + delay);
        }
    }

    fn due(&mut self, node_id: u64) -> Option<Capabilities> {
        self.eligible(node_id).filter(|n| !within(n.last, RECENTLY)).and_then(|n| n.capabilities)
    }
}

fn unix_now() -> Duration {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()
}

fn next_round(zone: chrono_tz::Tz, now: i64) -> Duration {
    zone::plan(zone, now, 2, 2).next_change(now)
        .map(|change| Duration::from_secs((change - now) as u64) + AFTER_CHANGE)
        .map_or(ROUND_INTERVAL, |delay| delay.min(ROUND_INTERVAL))
}

/// Matter time in microseconds. Entries without a start get the epoch itself.
fn matter_us(unix: Option<i64>) -> i64 {
    unix.map_or(0, |at| (at - MATTER_EPOCH).max(0) * 1_000_000)
}

fn utc_time(now: Duration) -> Value {
    let utc = (now.as_millis() as i64 - MATTER_EPOCH * 1000) * 1000;
    json!({"utcTime": utc, "granularity": GRANULARITY_MILLISECONDS, "timeSource": TIME_SOURCE_ADMIN})
}

fn time_zone(plan: &ZonePlan, name: &str) -> Value {
    let zones: Vec<Value> = plan.standard.iter()
        .map(|s| json!({"offset": s.offset, "validAt": matter_us(s.valid_from), "name": name}))
        .collect();
    json!({"timeZone": zones})
}

fn dst_offset(plan: &ZonePlan) -> Value {
    let mut offsets: Vec<Value> = plan.dst.iter()
        .map(|w| json!({
            "offset": w.offset,
            "validStarting": matter_us(w.valid_starting),
            "validUntil": w.valid_until.map(|until| matter_us(Some(until))),
        }))
        .collect();
    if offsets.is_empty() {
        // An empty list would mean "not known" and leave the node without a local time.
        offsets.push(json!({"offset": 0, "validStarting": 0, "validUntil": null}));
    }
    json!({"dstOffset": offsets})
}

/// Sends the time, and the time zone to a node that keeps one. A failure of the
/// latter is logged only: the node did get its time.
async fn send_time(stack: &dyn Stack, node_id: u64, capabilities: Capabilities) -> Result<(), StackError> {
    let now = unix_now();
    stack.invoke(node_id, 0, CLUSTER, "SetUTCTime".into(), utc_time(now), None).await?;
    if let Some(sizes) = capabilities.zone_lists {
        if let Err(e) = send_zone(stack, node_id, zone::host_zone(), now.as_secs() as i64, sizes).await {
            tracing::warn!("Failed to send the time zone to node {node_id}: {}", e.message);
        }
    }
    Ok(())
}

async fn send_zone(
    stack: &dyn Stack, node_id: u64, zone: chrono_tz::Tz, now: i64, (max_standard, max_dst): (u64, u64),
) -> Result<(), StackError> {
    let plan = zone::plan(zone, now, max_standard, max_dst);
    let response =
        stack.invoke(node_id, 0, CLUSTER, "SetTimeZone".into(), time_zone(&plan, zone.name()), None).await?;
    // Not needed by a node that knows the rules of the zone from its name.
    if response["DSTOffsetRequired"] == true {
        stack.invoke(node_id, 0, CLUSTER, "SetDSTOffset".into(), dst_offset(&plan), None).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::real::test_rig::{node_record, rig_with_nodes, Rig};
    use crate::stack_api::fake::FakeStack;
    use crate::stack_api::NodeEventData;

    fn attributes(extra: &[(&str, Value)]) -> BTreeMap<String, Value> {
        let mut attributes = BTreeMap::from([(GRANULARITY.to_owned(), json!(0))]);
        attributes.extend(extra.iter().map(|(path, value)| ((*path).to_owned(), value.clone())));
        attributes
    }

    fn connect(observer: &Observer, node_id: u64, attributes: BTreeMap<String, Value>) {
        observer.observe(&StackEvent::NodeState { node_id, state: NodeConnState::Connected { max_interval_secs: 60 } });
        observer.observe(&StackEvent::PrimingSnapshot { node_id, attributes });
    }

    fn time_failure(observer: &Observer, node_id: u64) {
        observer.observe(&StackEvent::NodeEvent { node_id, event: NodeEventData {
            endpoint_id: 0, cluster_id: CLUSTER, event_id: TIME_FAILURE_EVENT, event_number: 1,
            priority: 1, timestamp: 0, timestamp_type: 0, data: Value::Null,
        }});
    }

    /// Runs with paused time, on nodes 1 to `nodes`.
    fn start(nodes: u64, clock: fn() -> bool) -> (Rig, Observer) {
        let rig = rig_with_nodes((1..=nodes).map(node_record).collect());
        let (observer, observations) = channel(true);
        tokio::spawn(run_with(rig.ctrl.clone(), observations.unwrap(), clock));
        (rig, observer)
    }

    /// The nodes that got a time so far, in order.
    fn synced(stack: &FakeStack) -> Vec<u64> {
        stack.calls().iter()
            .filter(|c| c.contains("SetUTCTime"))
            .map(|c| c.strip_prefix("invoke node=").unwrap().split(' ').next().unwrap().parse().unwrap())
            .collect()
    }

    async fn pass(secs: u64) { tokio::time::sleep(Duration::from_secs(secs)).await }

    #[tokio::test(start_paused = true)]
    async fn the_first_round_waits_for_the_start_and_skips_nodes_without_the_cluster() {
        let (rig, observer) = start(3, || true);
        connect(&observer, 1, attributes(&[]));
        connect(&observer, 2, BTreeMap::from([("0/40/0".into(), json!(17))]));
        connect(&observer, 3, attributes(&[]));
        time_failure(&observer, 1);
        pass(209).await;
        assert!(synced(&rig.stack).is_empty(), "180s and 10s for each of the 3 nodes");
        pass(5).await;
        assert_eq!(synced(&rig.stack), [1, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_round_repeats_within_a_day_for_connected_nodes_only() {
        let (rig, observer) = start(2, || true);
        connect(&observer, 1, attributes(&[]));
        connect(&observer, 2, attributes(&[]));
        pass(300).await;
        observer.observe(&StackEvent::NodeState { node_id: 2, state: NodeConnState::Reconnecting });
        pass(24 * 3600).await;
        let synced = synced(&rig.stack);
        // One more round, or two on the day before the offset of this host changes.
        assert_eq!(synced[..3], [1, 2, 1]);
        assert!(!synced[3..].contains(&2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_that_connects_later_is_synchronized_once_a_day() {
        let (rig, observer) = start(2, || true);
        connect(&observer, 1, attributes(&[]));
        pass(300).await;
        for _ in 0..3 {
            connect(&observer, 2, attributes(&[]));
            pass(120).await;
        }
        assert_eq!(synced(&rig.stack), [1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_time_failure_is_answered_but_not_every_time() {
        let (rig, observer) = start(1, || true);
        connect(&observer, 1, attributes(&[]));
        pass(195).await;
        time_failure(&observer, 1);
        pass(1).await;
        time_failure(&observer, 1);
        pass(1).await;
        assert_eq!(synced(&rig.stack), [1, 1]);
        pass(61).await;
        time_failure(&observer, 1);
        pass(1).await;
        assert_eq!(synced(&rig.stack), [1, 1, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_sent_until_the_host_clock_is_synchronized() {
        static CLOCK: AtomicBool = AtomicBool::new(false);
        let (rig, observer) = start(1, || CLOCK.load(Ordering::SeqCst));
        connect(&observer, 1, attributes(&[]));
        pass(1000).await;
        time_failure(&observer, 1);
        pass(1).await;
        assert!(synced(&rig.stack).is_empty());
        CLOCK.store(true, Ordering::SeqCst);
        pass(301).await;
        assert_eq!(synced(&rig.stack), [1]);
    }

    #[tokio::test(start_paused = true)]
    async fn long_idle_nodes_come_last_and_a_removed_node_gets_nothing() {
        let (rig, observer) = start(3, || true);
        let sleepy = [("0/70/8", json!(1)), ("0/70/65532", json!(7)), ("0/40/21", json!(0x0104_0000))];
        connect(&observer, 1, attributes(&sleepy));
        connect(&observer, 2, attributes(&[]));
        connect(&observer, 3, attributes(&[]));
        rig.ctrl.registry.remove(3);
        pass(300).await;
        assert_eq!(synced(&rig.stack), [2, 1]);
    }

    #[test]
    fn off_means_no_channel() {
        let (observer, observations) = channel(false);
        assert!(observations.is_none());
        connect(&observer, 1, attributes(&[]));
    }

    #[test]
    fn the_payloads_are_in_matter_time() {
        // 2026-01-15T00:00:00.123Z
        let now = 1_768_435_200;
        assert_eq!(utc_time(Duration::from_millis(now as u64 * 1000 + 123)),
            json!({"utcTime": 821_750_400_123_000u64, "granularity": 3, "timeSource": 2}));

        let plan = zone::plan(chrono_tz::Europe::Amsterdam, now, 2, 1);
        assert_eq!(time_zone(&plan, "Europe/Amsterdam"),
            json!({"timeZone": [{"offset": 3600, "validAt": 0, "name": "Europe/Amsterdam"}]}));
        assert_eq!(dst_offset(&plan), json!({"dstOffset": [
            {"offset": 3600, "validStarting": 828_061_200_000_000u64, "validUntil": 846_205_200_000_000u64}]}));

        let none = zone::plan(chrono_tz::America::Phoenix, now, 2, 2);
        assert_eq!(dst_offset(&none), json!({"dstOffset": [{"offset": 0, "validStarting": 0, "validUntil": null}]}));
    }

    #[tokio::test]
    async fn the_daylight_saving_list_is_sent_only_when_asked_for() {
        for (required, calls) in [(true, 2), (false, 1)] {
            let stack = FakeStack::new();
            *stack.invoke_response.lock().unwrap() = Some(Ok(json!({"DSTOffsetRequired": required})));
            send_zone(&stack, 1, chrono_tz::Europe::Amsterdam, 1_768_435_200, (2, 2)).await.unwrap();
            assert_eq!(stack.calls().iter().filter(|c| c.starts_with("invoke ")).count(), calls);
        }
    }

    #[tokio::test]
    async fn only_a_node_with_a_time_zone_gets_one() {
        for (extra, calls) in [(vec![], 1), (vec![(TIME_ZONE, json!([]))], 2)] {
            let stack = FakeStack::new();
            let capabilities = Capabilities::of(&attributes(&extra)).unwrap();
            send_time(&stack, 1, capabilities).await.unwrap();
            assert_eq!(stack.calls().iter().filter(|c| c.starts_with("invoke ")).count(), calls);
        }
    }
}
