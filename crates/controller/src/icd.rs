//! Battery devices that sleep: intermittently connected devices, "ICD" in the
//! specification (§ 9.15 and § 9.16).
//!
//! A LIT device (long idle time) turns its radio off for up to hours. It can only be
//! talked to while it is awake, which is for a moment after it sent something. Once
//! it has no subscription left to report to, all it sends is a Check-In: an
//! unencrypted-session message whose payload only the holder of a shared key can
//! read. We hand it that key when we register with it.
//!
//! This table knows for every node whether and how it sleeps (from its attributes),
//! whether we are registered with it (`icd/<node id>.json`), and until when it is
//! awake (from what we heard of it). Both sides of the server use it through
//! [`crate::storage::Storage::icd`]: the stack thread feeds it Check-Ins and activity
//! and waits on it, the commands read it and change the registration.
//!
//! The estimates of when a device is awake follow matter.js (`IcdPeerSchedule`,
//! `IcdPeerWakefulness`), as clients see them in `get_icd_state`.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matter_rs_wire::node::IcdState;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::{broadcast, watch};
use tokio::time::Instant;

use crate::lock::lock;
use crate::storage::{b64, write_json_atomic};

/// `IcdManagement`, always on the root endpoint.
pub const CLUSTER: u32 = 70;

pub const KEY_LEN: usize = 16;

/// `BasicInformation.SpecificationVersion` from which on a device that claims to be
/// LIT is believed to be: 1.4.0, as in matter.js.
const MIN_LIT_SPECIFICATION_VERSION: u64 = 0x0104_0000;

/// How late a Check-In may be. It is a single unacknowledged message, so this covers
/// the clock of the device and nothing more.
const CHECK_IN_MARGIN: Duration = Duration::from_secs(10);

/// Counter values that a key may be used for, counted from the registration
/// (§ 4.22.3.4.1). Out of reach for a device that counts its Check-Ins one by one.
const KEY_LIFETIME: u32 = 1 << 31;

/// What a node says about how it sleeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Traits {
    /// It has the IcdManagement cluster.
    supported: bool,
    /// It can send Check-Ins.
    check_in: bool,
    lit_capable: bool,
    /// It changes between SIT and LIT while it runs.
    dynamic: bool,
    operating_lit: bool,
    /// The longest it sleeps.
    idle: Duration,
    /// How long it stays awake after a Check-In...
    active: Duration,
    /// ...and after any other message.
    threshold: Duration,
}

impl Traits {
    fn of(attributes: &Map<String, Value>) -> Self {
        let get = |id: u32| attributes.get(&format!("0/{CLUSTER}/{id}")).and_then(Value::as_u64);
        let features = get(65532).unwrap_or(0);
        let version = attributes.get("0/40/21").and_then(Value::as_u64).unwrap_or(0);
        let prefix = format!("0/{CLUSTER}/");
        Self {
            supported: attributes.keys().any(|path| path.starts_with(&prefix)),
            check_in: features & 1 != 0,
            lit_capable: features & 4 != 0 && version >= MIN_LIT_SPECIFICATION_VERSION,
            dynamic: features & 8 != 0,
            operating_lit: get(8) == Some(1),
            // The defaults of matter.js, for a device that leaves one out.
            idle: Duration::from_secs(get(0).unwrap_or(30)),
            active: Duration::from_millis(get(1).unwrap_or(0)),
            threshold: Duration::from_millis(get(2).unwrap_or(5000)),
        }
    }
}

/// What we agreed on with a device. The counter tells a new Check-In from a replayed
/// one, so it is stored before a Check-In is acted on.
#[derive(Clone, Serialize, Deserialize)]
struct Registration {
    #[serde(with = "b64")] key: Vec<u8>,
    /// The counter of the device when it got the key.
    counter_start: u32,
    /// How far past that the newest accepted Check-In was.
    last_offset: u32,
}

/// Hand-written like `ServerIdentity`'s: a derived one would print the key.
impl std::fmt::Debug for Registration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Registration([redacted])")
    }
}

struct Peer {
    traits: Traits,
    registration: Option<Registration>,
    subscribed: bool,
    /// The end of the time the device is awake, as far as we know. `None` until it is
    /// heard of.
    active_until: Option<Instant>,
    /// Counts the accepted Check-Ins. Also touched, without counting, whenever
    /// something else changes that may end a wait for the device.
    check_ins: watch::Sender<u64>,
    /// Held while we register or unregister.
    operation: Arc<tokio::sync::Mutex<()>>,
}

impl Peer {
    /// Whether the device has to be waited for at all. One that we are not registered
    /// with never tells that it is awake, so it is treated like any other node.
    fn sleeps(&self) -> bool {
        self.registration.is_some() && self.traits.lit_capable && self.traits.operating_lit
    }

    fn awake(&self) -> bool {
        !self.sleeps() || self.active_until.is_some_and(|until| until > Instant::now())
    }

    /// When the next Check-In is due, while we wait for one: a device with a
    /// subscription sends reports instead.
    fn due(&self) -> Option<Instant> {
        if !self.sleeps() || self.subscribed { return None; }
        let due = self.active_until? + self.traits.idle + CHECK_IN_MARGIN;
        (due > Instant::now()).then_some(due)
    }

    fn extend_active(&mut self, by: Duration) {
        let was_awake = self.awake();
        let until = Instant::now() + by;
        self.active_until = Some(self.active_until.map_or(until, |u| u.max(until)));
        if !was_awake { self.touch(); }
    }

    fn touch(&self) { self.check_ins.send_modify(|_| {}); }
}

/// Why a Check-In was not accepted.
#[derive(Debug, PartialEq, Eq)]
pub enum CheckInRefused {
    /// No key of ours opens it.
    Unknown,
    /// It comes from this node, but is not newer than the last one.
    Replayed(u64),
}

pub struct Icd {
    dir: PathBuf,
    peers: Mutex<HashMap<u64, Peer>>,
    /// Nodes that just told us their operating mode. See [`Icd::primed_nodes`].
    primed: broadcast::Sender<u64>,
}

impl Icd {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self { dir, peers: Mutex::new(HashMap::new()), primed: broadcast::channel(256).0 }
    }

    fn with_peer<R>(&self, node_id: u64, f: impl FnOnce(&mut Peer) -> R) -> R {
        let mut peers = lock(&self.peers);
        f(peers.entry(node_id).or_insert_with(|| Peer {
            traits: Traits::of(&Map::new()),
            registration: self.load(node_id),
            subscribed: false,
            active_until: None,
            check_ins: watch::Sender::new(0),
            operation: Arc::default(),
        }))
    }

    // ------------------------------------------------------------ registration file

    fn path(&self, node_id: u64) -> PathBuf { self.dir.join(format!("{node_id}.json")) }

    /// An unreadable file counts as no registration: we then register again, which
    /// replaces the key on the device too.
    fn load(&self, node_id: u64) -> Option<Registration> {
        let path = self.path(node_id);
        let data = match std::fs::read(&path) {
            Ok(data) => data,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return None,
            Err(e) => {
                tracing::warn!("cannot read the ICD registration {path:?}: {e}");
                return None;
            }
        };
        match serde_json::from_slice::<Registration>(&data) {
            Ok(r) if r.key.len() == KEY_LEN => Some(r),
            // Without the parse error, which can quote the file.
            _ => {
                tracing::warn!("the ICD registration {path:?} is damaged, ignoring it");
                None
            }
        }
    }

    /// Store `registration` and make it the current one. It counts from now on even if
    /// it could not be stored: it is what the device goes by.
    fn save(&self, node_id: u64, peer: &mut Peer, registration: Registration) {
        let stored = std::fs::create_dir_all(&self.dir)
            .and_then(|()| write_json_atomic(&self.path(node_id), &registration, true));
        if let Err(e) = stored {
            tracing::error!("failed to store the ICD registration of node {node_id}: {e}");
        }
        peer.registration = Some(registration);
    }

    fn delete(&self, node_id: u64) {
        match std::fs::remove_file(self.path(node_id)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound =>
                tracing::error!("failed to delete the ICD registration of node {node_id}: {e}"),
            _ => {}
        }
    }

    // ------------------------------------------------------------ what a node tells

    /// Take over what the attributes of a node say. Called with every load and save of
    /// its record, so this is as fresh as the attribute cache.
    pub(crate) fn set_attributes(&self, node_id: u64, attributes: &Map<String, Value>) {
        let traits = Traits::of(attributes);
        let changed_mode = self.with_peer(node_id, |p| {
            if p.traits == traits { return false; }
            let changed_mode = p.traits.operating_lit != traits.operating_lit && p.subscribed;
            p.traits = traits;
            // It reported the change, so it is awake.
            if changed_mode { p.extend_active(traits.threshold); }
            p.touch();
            changed_mode
        });
        if changed_mode { self.primed(node_id); }
    }

    /// A subscription delivered the whole state of a node.
    pub(crate) fn primed(&self, node_id: u64) { let _ = self.primed.send(node_id); }

    /// The nodes that just told us their operating mode over a subscription: the
    /// moment to register with one that is LIT.
    pub(crate) fn primed_nodes(&self) -> broadcast::Receiver<u64> { self.primed.subscribe() }

    /// The interval to ask for in a subscription, when `default` is what other nodes
    /// get: a device that sleeps longer than that must not be woken for a heartbeat.
    pub fn max_interval(&self, node_id: u64, default: u16) -> u16 {
        self.with_peer(node_id, |p| {
            if !p.traits.supported { return default; }
            u16::try_from(p.traits.idle.as_secs()).unwrap_or(u16::MAX).max(default)
        })
    }

    /// Something other than a Check-In arrived from the node.
    pub fn active(&self, node_id: u64) {
        self.with_peer(node_id, |p| p.extend_active(p.traits.threshold));
    }

    /// There is a subscription to the node until the guard is dropped.
    pub fn hold_subscription(self: &Arc<Self>, node_id: u64) -> SubscriptionHeld {
        self.with_peer(node_id, |p| {
            p.subscribed = true;
            p.extend_active(p.traits.threshold);
        });
        SubscriptionHeld { icd: self.clone(), node_id }
    }

    /// Take in a Check-In. `open` decrypts it with a key, and returns the counter and
    /// the active mode threshold (ms) if that is the right one.
    pub fn check_in(
        &self, mut open: impl FnMut(&[u8]) -> Option<(u32, Option<u16>)>,
    ) -> Result<u64, CheckInRefused> {
        let mut peers = lock(&self.peers);
        for (&node_id, peer) in peers.iter_mut() {
            let Some(registration) = &peer.registration else { continue };
            let Some((counter, threshold)) = open(&registration.key) else { continue };

            // Wrapping, as the counter does.
            let offset = counter.wrapping_sub(registration.counter_start);
            if offset <= registration.last_offset { return Err(CheckInRefused::Replayed(node_id)); }
            let registration = Registration { last_offset: offset, ..registration.clone() };
            self.save(node_id, peer, registration);

            // The longer of the two and not the sum, like the CHIP SDK.
            let threshold = threshold.map_or(peer.traits.threshold, |ms| Duration::from_millis(ms.into()));
            peer.extend_active(threshold.max(peer.traits.active));
            peer.check_ins.send_modify(|n| *n += 1);
            return Ok(node_id);
        }
        Err(CheckInRefused::Unknown)
    }

    // ------------------------------------------------------------ waiting

    pub fn awake(&self, node_id: u64) -> bool { self.with_peer(node_id, |p| p.awake()) }

    /// Wait until the node can be talked to. Does not end by itself for a device that
    /// never wakes up; see [`Icd::wakes_within`].
    pub async fn until_awake(&self, node_id: u64) {
        let mut changes = self.changes(node_id);
        while !self.awake(node_id) { changes.changed().await; }
    }

    /// How long a sleeping node may take to wake up.
    pub fn wakes_within(&self, node_id: u64) -> Duration {
        self.with_peer(node_id, |p| {
            let idle = p.traits.idle + CHECK_IN_MARGIN;
            p.due().map_or(idle, |due| due.saturating_duration_since(Instant::now()).max(idle))
        })
    }

    /// Resolves with the first Check-In of the node after this call.
    pub fn next_check_in(&self, node_id: u64) -> impl Future<Output = ()> {
        let mut changes = self.changes(node_id);
        let seen = *changes.0.borrow_and_update();
        async move {
            while *changes.0.borrow() == seen { changes.changed().await; }
        }
    }

    /// Everything that may be a reason to try the node again, from now on.
    pub fn changes(&self, node_id: u64) -> Changes {
        Changes(self.with_peer(node_id, |p| p.check_ins.subscribe()))
    }

    /// How long a node that lost its subscription still has to check in. `None` when
    /// that time is over, or when there is no Check-In to wait for.
    pub fn check_in_due(&self, node_id: u64) -> Option<Duration> {
        self.with_peer(node_id, |p| Some(p.due()?.saturating_duration_since(Instant::now())))
    }

    // ------------------------------------------------------------ registration

    pub fn registered(&self, node_id: u64) -> bool {
        self.with_peer(node_id, |p| p.registration.is_some())
    }
    pub(crate) fn supported(&self, node_id: u64) -> bool { self.with_peer(node_id, |p| p.traits.supported) }
    pub(crate) fn sends_check_ins(&self, node_id: u64) -> bool { self.with_peer(node_id, |p| p.traits.check_in) }
    pub(crate) fn subscribed(&self, node_id: u64) -> bool { self.with_peer(node_id, |p| p.subscribed) }
    pub(crate) fn operation(&self, node_id: u64) -> Arc<tokio::sync::Mutex<()>> {
        self.with_peer(node_id, |p| p.operation.clone())
    }

    /// Whether to register with the node without being asked to.
    pub(crate) fn wanted(&self, node_id: u64) -> Wanted {
        self.with_peer(node_id, |p| match &p.registration {
            Some(r) if r.last_offset >= KEY_LIFETIME => Wanted::Yes,
            Some(_) => Wanted::No,
            None if !p.traits.lit_capable => Wanted::No,
            None if p.traits.operating_lit => Wanted::Yes,
            None if p.traits.dynamic => Wanted::IfOthersAre,
            None => Wanted::No,
        })
    }

    /// The device accepted `key`, and its counter was at `counter` then.
    pub(crate) fn register(&self, node_id: u64, key: [u8; KEY_LEN], counter: u32) {
        self.with_peer(node_id, |p| {
            // Removed while we were registering. Everything about it is gone, and has
            // to stay that way.
            if !p.traits.supported { return; }
            self.save(node_id, p, Registration { key: key.into(), counter_start: counter, last_offset: 0 });
            p.extend_active(p.traits.threshold);
            p.touch();
        });
    }

    /// The key that proves to the device that a registration is ours to change.
    pub(crate) fn key(&self, node_id: u64) -> Option<Vec<u8>> {
        self.with_peer(node_id, |p| p.registration.as_ref().map(|r| r.key.clone()))
    }

    /// Drop our side of the registration, and return its key.
    pub(crate) fn forget(&self, node_id: u64) -> Option<Vec<u8>> {
        self.with_peer(node_id, |p| {
            let registration = p.registration.take()?;
            self.delete(node_id);
            p.touch();
            Some(registration.key)
        })
    }

    /// The node is gone, and one that gets its id later is another node.
    pub(crate) fn remove(&self, node_id: u64) {
        let mut peers = lock(&self.peers);
        peers.remove(&node_id);
        self.delete(node_id);
    }

    /// The answer to `get_icd_state`.
    pub fn state(&self, node_id: u64) -> IcdState {
        self.with_peer(node_id, |p| {
            if !p.traits.supported { return IcdState::not_registered(); }
            let due = p.due();
            IcdState {
                supported: true,
                lit_supported: p.traits.lit_capable,
                registered: p.registration.is_some(),
                operating_mode: Some(if p.traits.operating_lit { "LIT" } else { "SIT" }.into()),
                awake: Some(p.awake()),
                available: Some(p.registration.is_some() && (!p.sleeps() || p.subscribed || due.is_some())),
                next_expected_checkin: due.map(|due| {
                    let at = std::time::SystemTime::now() + due.saturating_duration_since(Instant::now());
                    at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64
                }),
            }
        })
    }
}

/// See [`Icd::wanted`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Wanted {
    Yes,
    No,
    /// Only if other controllers are registered with it: the device may then turn LIT
    /// at any moment.
    IfOthersAre,
}

/// See [`Icd::changes`].
pub struct Changes(watch::Receiver<u64>);

impl Changes {
    /// Waits forever once the node is removed: whoever waits is about to be cancelled,
    /// and must not spin until then.
    pub async fn changed(&mut self) {
        if self.0.changed().await.is_err() { std::future::pending().await }
    }
}

/// See [`Icd::hold_subscription`].
pub struct SubscriptionHeld { icd: Arc<Icd>, node_id: u64 }

impl Drop for SubscriptionHeld {
    fn drop(&mut self) { self.icd.with_peer(self.node_id, |p| p.subscribed = false); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const KEY: [u8; KEY_LEN] = *b"0123456789abcdef";

    fn attributes(features: u64, mode: u64, idle_secs: u64) -> Map<String, Value> {
        json!({
            "0/40/21": 0x0104_0000, "0/70/0": idle_secs, "0/70/1": 8000, "0/70/2": 5000,
            "0/70/8": mode, "0/70/65532": features,
        }).as_object().unwrap().clone()
    }

    fn lit(idle_secs: u64) -> Map<String, Value> { attributes(5, 1, idle_secs) }

    fn table(dir: &tempfile::TempDir) -> Arc<Icd> { Arc::new(Icd::new(dir.path().join("icd"))) }

    /// A LIT device that is registered, with its counter at 100.
    fn registered(dir: &tempfile::TempDir) -> Arc<Icd> {
        let icd = table(dir);
        icd.set_attributes(5, &lit(3600));
        icd.register(5, KEY, 100);
        icd
    }

    /// Stands in for the decryption, which is the business of the stack.
    fn check_in(icd: &Icd, key: [u8; KEY_LEN], counter: u32) -> Result<u64, CheckInRefused> {
        icd.check_in(|k| (k == key).then_some((counter, None)))
    }

    #[test]
    fn a_replayed_check_in_is_refused_also_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        assert_eq!(check_in(&icd, KEY, 100), Err(CheckInRefused::Replayed(5)), "from before the key");
        assert_eq!(check_in(&icd, KEY, 101), Ok(5));
        assert_eq!(check_in(&icd, KEY, 101), Err(CheckInRefused::Replayed(5)));
        assert_eq!(check_in(&icd, KEY, 110), Ok(5), "messages get lost");
        assert_eq!(check_in(&icd, KEY, 105), Err(CheckInRefused::Replayed(5)));
        assert_eq!(check_in(&icd, [0; KEY_LEN], 111), Err(CheckInRefused::Unknown));

        let icd = table(&dir);
        icd.set_attributes(5, &lit(3600));
        assert_eq!(check_in(&icd, KEY, 110), Err(CheckInRefused::Replayed(5)));
        assert_eq!(check_in(&icd, KEY, 111), Ok(5));
    }

    #[test]
    fn the_counter_wraps_around() {
        let dir = tempfile::tempdir().unwrap();
        let icd = table(&dir);
        icd.set_attributes(5, &lit(3600));
        icd.register(5, KEY, u32::MAX - 1);
        assert_eq!(check_in(&icd, KEY, u32::MAX), Ok(5));
        assert_eq!(check_in(&icd, KEY, 3), Ok(5));
        assert_eq!(check_in(&icd, KEY, u32::MAX), Err(CheckInRefused::Replayed(5)));
    }

    #[test]
    fn a_key_that_ran_out_is_to_be_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        assert_eq!(check_in(&icd, KEY, 100 + KEY_LIFETIME - 1), Ok(5));
        assert_eq!(icd.wanted(5), Wanted::No);
        assert_eq!(check_in(&icd, KEY, 100 + KEY_LIFETIME), Ok(5));
        assert_eq!(icd.wanted(5), Wanted::Yes);
    }

    #[cfg(unix)]
    #[test]
    fn the_key_is_for_the_owner_only_and_not_for_logs() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        let mode = || std::fs::metadata(dir.path().join("icd/5.json")).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(), 0o600);
        check_in(&icd, KEY, 101).unwrap();
        assert_eq!(mode(), 0o600);
        let registration = icd.with_peer(5, |p| p.registration.clone());
        assert_eq!(format!("{registration:?}"), "Some(Registration([redacted]))");
    }

    #[test]
    fn a_damaged_file_is_no_registration() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("icd")).unwrap();
        for data in ["", "{}", r#"{"key":"AAAA","counter_start":1,"last_offset":0}"#] {
            std::fs::write(dir.path().join("icd/5.json"), data).unwrap();
            let icd = table(&dir);
            icd.set_attributes(5, &lit(3600));
            assert!(!icd.registered(5), "{data}");
            icd.register(5, KEY, 1);
            assert!(icd.registered(5));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lit_device_is_awake_after_it_was_heard_and_due_after_its_idle_time() {
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        // It answered the registration: awake for the threshold.
        assert!(icd.awake(5));
        tokio::time::advance(Duration::from_secs(5)).await;
        let s = icd.state(5);
        assert_eq!((s.awake, s.available), (Some(false), Some(true)));
        assert_eq!(icd.check_in_due(5), Some(Duration::from_secs(3610)));
        let in_ms = s.next_expected_checkin.unwrap() - chrono::Utc::now().timestamp_millis();
        assert!((3_600_000..=3_610_000).contains(&in_ms), "{in_ms}");

        tokio::time::advance(Duration::from_secs(3610)).await;
        let s = icd.state(5);
        assert_eq!((s.awake, s.available, s.next_expected_checkin), (Some(false), Some(false), None));

        // Active mode duration here, being the longer of the two.
        check_in(&icd, KEY, 101).unwrap();
        tokio::time::advance(Duration::from_secs(7)).await;
        assert!(icd.awake(5));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!icd.awake(5));
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_takes_the_place_of_the_check_ins() {
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        let held = icd.hold_subscription(5);
        tokio::time::advance(Duration::from_secs(100_000)).await;
        let s = icd.state(5);
        assert_eq!((s.awake, s.available, s.next_expected_checkin), (Some(false), Some(true), None));
        icd.active(5);
        drop(held);
        assert_eq!(icd.check_in_due(5), Some(Duration::from_secs(5 + 3610)));
    }

    #[test]
    fn only_a_registered_lit_device_is_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let icd = table(&dir);
        // Registered with, but not LIT; LIT, but older than 1.4; LIT, but not registered with.
        let mut old = lit(3600);
        old.insert("0/40/21".into(), json!(0x0103_0000));
        for (node_id, attributes, register) in [(1, attributes(5, 0, 3600), true), (2, old, true), (3, lit(3600), false)] {
            icd.set_attributes(node_id, &attributes);
            if register { icd.register(node_id, KEY, 1); }
            assert!(icd.awake(node_id), "{node_id}");
            assert_eq!(icd.state(node_id).available, Some(register), "{node_id}");
            assert_eq!(icd.check_in_due(node_id), None, "{node_id}");
        }
        assert!(icd.awake(99), "a node that is not known to sleep");

        // Not heard of since we started.
        drop(registered(&dir));
        let icd = table(&dir);
        icd.set_attributes(5, &lit(3600));
        assert!(!icd.awake(5));
        assert_eq!(icd.state(5).available, Some(false));
    }

    #[tokio::test(start_paused = true)]
    async fn waits_end_with_a_check_in_or_with_the_registration() {
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        tokio::time::advance(Duration::from_secs(60)).await;
        for end in [
            (|icd: &Icd| { check_in(icd, KEY, 101).unwrap(); }) as fn(&Icd),
            |icd| icd.active(5),
            |icd| { icd.forget(5); },
        ] {
            let icd2 = icd.clone();
            let mut waiting = tokio::spawn(async move { icd2.until_awake(5).await });
            assert!(tokio::time::timeout(Duration::from_secs(60), &mut waiting).await.is_err());
            end(&icd);
            tokio::time::timeout(Duration::from_secs(1), waiting).await.expect("still waiting").unwrap();
            tokio::time::advance(Duration::from_secs(60)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_next_check_in_is_neither_an_old_one_nor_a_report() {
        let dir = tempfile::tempdir().unwrap();
        let icd = registered(&dir);
        check_in(&icd, KEY, 101).unwrap();
        tokio::time::advance(Duration::from_secs(60)).await;
        let mut next = std::pin::pin!(icd.next_check_in(5));
        icd.active(5);
        assert!(tokio::time::timeout(Duration::from_secs(1), &mut next).await.is_err());
        check_in(&icd, KEY, 102).unwrap();
        tokio::time::timeout(Duration::from_secs(1), next).await.unwrap();
    }

    #[test]
    fn a_subscription_is_as_slow_as_the_device_sleeps() {
        let dir = tempfile::tempdir().unwrap();
        let icd = table(&dir);
        icd.set_attributes(1, &Map::new());
        icd.set_attributes(2, &attributes(1, 0, 15));
        icd.set_attributes(3, &attributes(1, 0, 3600));
        icd.set_attributes(4, &lit(100_000));
        assert_eq!([1, 2, 3, 4, 9].map(|n| icd.max_interval(n, 60)), [60, 60, 3600, 65535, 60]);
    }

    /// The device tells over the subscription that it turned LIT.
    #[tokio::test(start_paused = true)]
    async fn a_change_of_mode_is_a_reason_to_register() {
        let dir = tempfile::tempdir().unwrap();
        let icd = table(&dir);
        let mut primed = icd.primed_nodes();
        icd.set_attributes(5, &attributes(13, 0, 3600));
        let _held = icd.hold_subscription(5);
        assert!(primed.try_recv().is_err());
        icd.set_attributes(5, &attributes(13, 1, 3600));
        assert_eq!(primed.try_recv().unwrap(), 5);
        assert_eq!(icd.wanted(5), Wanted::Yes);
        icd.set_attributes(5, &attributes(13, 1, 3600));
        assert!(primed.try_recv().is_err(), "no change");
    }
}
