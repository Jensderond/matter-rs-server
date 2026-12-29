//! The Thread border routers seen on the LAN, as `get_thread_border_routers` lists
//! them.
//!
//! This is the bookkeeping only. The mDNS browser in `crates/stack` reports what it
//! resolved ([`BorderRouters::resolved`]) and what went away. A border router
//! announces itself under up to two services: `_meshcop._udp` says who it is, and
//! `_trel._udp` (Thread over the LAN) only adds a port. Both carry its extended
//! address, which is what ties them together.
//!
//! The merge rules and limits follow `BorderRouterRegistry` of
//! `@matter/thread-br-client` (Apache-2.0, Matter.js Authors).

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::sync::watch;

use crate::lock::lock;

/// More border routers than any home has. Anything on the LAN can announce one.
const MAX_ENTRIES: usize = 256;

/// How long a border router stays listed after it was last heard of.
const STALE_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    Meshcop,
    Trel,
}

/// One border router, in the shape matterjs-server puts on the wire.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BorderRouterEntry {
    pub ext_address_hex: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extended_pan_id_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vendor_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    pub addresses: Vec<IpAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meshcop_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trel_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sw_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub border_agent_id_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_bitmap_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_timestamp_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_id_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_name: Option<String>,
    /// Sorted, so meshcop comes first. Empty for one that is gone but still listed.
    pub sources: Vec<Source>,
    /// Epoch milliseconds.
    pub last_seen: u64,
}

/// A resolved DNS-SD instance.
#[derive(Debug, Clone, PartialEq)]
pub struct Service {
    /// The first label of its name.
    pub instance: String,
    /// The TXT entries, in order.
    pub txt: Vec<(String, Vec<u8>)>,
    /// SRV target (without a trailing dot) and port.
    pub srv: Option<(String, u16)>,
    pub addresses: Vec<IpAddr>,
}

impl Service {
    /// The first entry with this key counts (RFC 6763 §6.4), whatever its case.
    fn raw(&self, key: &str) -> Option<&[u8]> {
        self.txt.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)).map(|(_, v)| v.as_slice())
    }

    fn text(&self, key: &str) -> Option<String> {
        self.raw(key).map(|v| String::from_utf8_lossy(v).into_owned())
    }

    /// A binary entry, refused when it does not have the length Thread prescribes.
    fn hex(&self, key: &str, len: usize) -> Option<String> {
        self.raw(key).filter(|v| v.len() == len).map(hex)
    }

    /// The extended address of the border router. A TREL instance is named after it,
    /// for the ones that leave it out of their TXT record.
    pub fn ext_address(&self, source: Source) -> Option<String> {
        self.hex("xa", 8).or_else(|| {
            let named_after_it = source == Source::Trel && is_ext_pan_id(&self.instance);
            named_after_it.then(|| self.instance.to_uppercase())
        })
    }
}

/// Uppercase hex, the way all Thread identifiers are written on the wire.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// 16 hex characters: an extended PAN id, or an extended address.
pub fn is_ext_pan_id(s: &str) -> bool {
    s.len() == 16 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn is_link_local(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_link_local(),
        // `is_unicast_link_local` needs a newer Rust than some distributions have.
        IpAddr::V6(ip) => (ip.segments()[0] & 0xffc0) == 0xfe80,
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// Keyed by extended address. Stays empty when nothing feeds it, which is what
/// `--disable-thread-diagnostics` comes down to.
pub struct BorderRouters {
    inner: Mutex<BTreeMap<String, BorderRouterEntry>>,
    changed: watch::Sender<()>,
}

impl Default for BorderRouters {
    fn default() -> Self {
        Self { inner: Mutex::default(), changed: watch::Sender::new(()) }
    }
}

impl BorderRouters {
    pub fn list(&self) -> Vec<BorderRouterEntry> {
        self.list_at(now_ms())
    }

    fn list_at(&self, now: u64) -> Vec<BorderRouterEntry> {
        let mut entries = lock(&self.inner);
        let cutoff = now.saturating_sub(STALE_RETENTION.as_millis() as u64);
        let before = entries.len();
        entries.retain(|_, e| !e.sources.is_empty() || e.last_seen >= cutoff);
        if entries.len() != before { self.changed.send_replace(()); }
        entries.values().cloned().collect()
    }

    /// Resolves whenever an entry was added, changed or dropped.
    pub fn subscribe(&self) -> watch::Receiver<()> { self.changed.subscribe() }

    /// Merges a resolved instance into the entry of its border router.
    pub fn resolved(&self, source: Source, service: &Service) {
        self.resolved_at(source, service, now_ms());
    }

    fn resolved_at(&self, source: Source, service: &Service, now: u64) {
        let Some(ext_address) = service.ext_address(source) else {
            tracing::debug!("{source:?} instance {:?} has no usable extended address, skipping", service.instance);
            return;
        };
        let mut entries = lock(&self.inner);
        if !entries.contains_key(&ext_address) && entries.len() >= MAX_ENTRIES {
            // The ones that are gone already go first.
            let oldest = entries.values()
                .min_by_key(|e| (!e.sources.is_empty(), e.last_seen))
                .map(|e| e.ext_address_hex.clone());
            if let Some(oldest) = oldest {
                tracing::debug!("more than {MAX_ENTRIES} border routers announced, dropping {oldest}");
                entries.remove(&oldest);
            }
        }
        let entry = entries.entry(ext_address.clone()).or_insert_with(|| {
            tracing::info!("found Thread border router {ext_address} ({})", service.instance);
            BorderRouterEntry { ext_address_hex: ext_address, ..Default::default() }
        });

        // What an update leaves out keeps its last known value.
        fn set<T>(field: &mut Option<T>, value: Option<T>) {
            if value.is_some() { *field = value; }
        }
        let (host, port) = service.srv.clone().unzip();
        if source == Source::Meshcop || !entry.sources.contains(&Source::Meshcop) {
            set(&mut entry.extended_pan_id_hex, service.hex("xp", 8));
            set(&mut entry.hostname, host);
            if !service.addresses.is_empty() {
                entry.addresses = sorted(&service.addresses);
            }
        }
        match source {
            Source::Trel => set(&mut entry.trel_port, port),
            Source::Meshcop => {
                set(&mut entry.meshcop_port, port);
                set(&mut entry.network_name, service.text("nn"));
                set(&mut entry.vendor_name, service.text("vn"));
                set(&mut entry.model_name, service.text("mn"));
                set(&mut entry.thread_version, service.text("tv"));
                set(&mut entry.sw_version, service.text("sv"));
                set(&mut entry.record_version, service.text("rv"));
                // OpenThread calls it `ai`, some Apple devices `dd`; its length varies.
                let agent_id = |key| service.raw(key).filter(|v| !v.is_empty()).map(hex);
                set(&mut entry.border_agent_id_hex, agent_id("ai").or_else(|| agent_id("dd")));
                set(&mut entry.state_bitmap_hex, service.hex("sb", 4));
                set(&mut entry.active_timestamp_hex, service.hex("at", 8));
                set(&mut entry.partition_id_hex, service.hex("pt", 4));
                set(&mut entry.domain_name, service.text("dn"));
            }
        }
        if !entry.sources.contains(&source) {
            entry.sources.push(source);
            entry.sources.sort();
        }
        entry.last_seen = now;
        self.changed.send_replace(());
    }

    /// An instance is no longer announced. Its border router stays listed for a day.
    pub fn gone(&self, source: Source, ext_address: &str) {
        if let Some(entry) = lock(&self.inner).get_mut(ext_address) {
            entry.sources.retain(|s| *s != source);
        }
    }
}

/// Without duplicates, and most likely to be reachable first: IPv4, then IPv6 from
/// global to link-local.
fn sorted(addresses: &[IpAddr]) -> Vec<IpAddr> {
    let rank = |ip: &IpAddr| match ip {
        IpAddr::V4(_) => 0,
        IpAddr::V6(v6) => match v6.segments()[0] {
            s if s & 0xe000 == 0x2000 => 1,
            s if s & 0xfe00 == 0xfc00 => 2,
            _ if is_link_local(ip) => 3,
            _ => 4,
        },
    };
    let mut out = addresses.to_vec();
    out.sort_by_cached_key(|ip| (rank(ip), ip.to_string()));
    out.dedup();
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub fn meshcop(ext_address: [u8; 8]) -> Service {
        Service {
            instance: "OpenThread BR".into(),
            txt: vec![
                ("rv".into(), b"1".to_vec()),
                ("nn".into(), b"OpenThread".to_vec()),
                ("xp".into(), vec![0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88]),
                ("vn".into(), b"Acme".to_vec()),
                ("mn".into(), b"BR-1".to_vec()),
                ("tv".into(), b"1.3.0".to_vec()),
                ("xa".into(), ext_address.to_vec()),
                ("sb".into(), vec![0, 0, 1, 0xb1]),
            ],
            srv: Some(("br.local".into(), 49154)),
            addresses: vec!["fe80::1".parse().unwrap(), "192.0.2.7".parse().unwrap()],
        }
    }

    const XA: [u8; 8] = [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0, 1];
    const XA_HEX: &str = "AABBCCDDEEFF0001";

    #[test]
    fn lists_a_border_router_in_the_wire_shape() {
        let r = BorderRouters::default();
        r.resolved_at(Source::Meshcop, &meshcop(XA), 1000);
        assert_eq!(serde_json::to_value(r.list_at(1000)).unwrap(), json!([{
            "extAddressHex": XA_HEX, "extendedPanIdHex": "1122334455667788",
            "networkName": "OpenThread", "vendorName": "Acme", "modelName": "BR-1",
            "hostname": "br.local", "addresses": ["192.0.2.7", "fe80::1"], "meshcopPort": 49154,
            "threadVersion": "1.3.0", "recordVersion": "1", "stateBitmapHex": "000001B1",
            "sources": ["meshcop"], "lastSeen": 1000,
        }]));
    }

    #[test]
    fn trel_adds_its_port_and_never_overrules_meshcop() {
        let trel = Service {
            instance: XA_HEX.to_lowercase(), // no `xa` in the TXT record
            txt: vec![("xp".into(), vec![9; 8])],
            srv: Some(("other.local".into(), 12390)),
            addresses: vec!["192.0.2.99".parse().unwrap()],
        };
        let r = BorderRouters::default();
        r.resolved(Source::Trel, &trel);
        let alone = &r.list()[0];
        assert_eq!((alone.hostname.as_deref(), alone.sources.as_slice()), (Some("other.local"), &[Source::Trel][..]));

        r.resolved(Source::Meshcop, &meshcop(XA));
        r.resolved(Source::Trel, &trel);
        let both = r.list();
        assert_eq!(both.len(), 1);
        assert_eq!(both[0].hostname.as_deref(), Some("br.local"));
        assert_eq!(both[0].extended_pan_id_hex.as_deref(), Some("1122334455667788"));
        assert_eq!((both[0].trel_port, both[0].meshcop_port), (Some(12390), Some(49154)));
        assert_eq!(both[0].sources, [Source::Meshcop, Source::Trel]);
    }

    #[test]
    fn malformed_values_are_left_out() {
        let r = BorderRouters::default();
        let mut s = meshcop(XA);
        s.txt.retain(|(k, _)| k != "xa");
        r.resolved(Source::Meshcop, &s); // nothing to identify it by
        assert!(r.list().is_empty());

        s.txt.push(("xa".into(), XA.to_vec()));
        s.txt.iter_mut().filter(|(k, _)| k == "xp" || k == "sb").for_each(|(_, v)| v.truncate(3));
        r.resolved(Source::Meshcop, &s);
        let e = &r.list()[0];
        assert_eq!((&e.extended_pan_id_hex, &e.state_bitmap_hex), (&None, &None));
    }

    #[test]
    fn an_update_without_addresses_keeps_the_known_ones() {
        let r = BorderRouters::default();
        r.resolved(Source::Meshcop, &meshcop(XA));
        r.resolved(Source::Meshcop, &Service { addresses: vec![], srv: None, ..meshcop(XA) });
        let e = &r.list()[0];
        assert_eq!((e.addresses.len(), e.hostname.as_deref()), (2, Some("br.local")));
    }

    #[test]
    fn a_border_router_that_left_stays_listed_for_a_day() {
        let day = STALE_RETENTION.as_millis() as u64;
        let r = BorderRouters::default();
        r.resolved_at(Source::Meshcop, &meshcop(XA), 5);
        assert_eq!(r.list_at(day * 3).len(), 1, "still announced");
        r.gone(Source::Meshcop, XA_HEX);
        assert_eq!(r.list_at(day + 5).len(), 1);
        let mut changed = r.subscribe();
        assert!(r.list_at(day + 6).is_empty());
        assert!(changed.has_changed().unwrap());
        changed.mark_unchanged();
    }

    #[test]
    fn the_number_of_entries_is_limited() {
        let r = BorderRouters::default();
        for i in 0..=MAX_ENTRIES as u64 {
            r.resolved_at(Source::Meshcop, &meshcop(i.to_be_bytes()), 1000 + i);
        }
        let list = r.list_at(2000);
        assert_eq!(list.len(), MAX_ENTRIES);
        assert!(!list.iter().any(|e| e.ext_address_hex == hex(&0u64.to_be_bytes())), "the oldest one goes");
    }

    #[test]
    fn addresses_are_ordered_by_reach() {
        let parse = |s: &str| s.parse::<IpAddr>().unwrap();
        let mixed = ["ff02::1", "fe80::2", "fd00::1", "2001:db8::1", "192.0.2.9", "10.0.0.1", "fd00::1"].map(parse);
        assert_eq!(sorted(&mixed), ["10.0.0.1", "192.0.2.9", "2001:db8::1", "fd00::1", "fe80::2", "ff02::1"].map(parse));
    }
}
