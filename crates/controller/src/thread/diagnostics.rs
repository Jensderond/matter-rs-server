//! `get_thread_diagnostics`: collects the diagnostics of a Thread network from one of
//! its border routers, and keeps them for an hour.
//!
//! Collecting takes from seconds to minutes, so a request is answered with what there is
//! after five seconds. The rest follows as `thread_diagnostics_updated`. A network is
//! only collected once at a time; who asks in the meantime joins in.
//!
//! The behavior follows `ThreadDiagnosticsService.ts` of matterjs-server (Apache-2.0,
//! Open Home Foundation), with one difference: it looks for the REST API on all border
//! routers of a network rather than on the first one. Many homes have an Apple or Google
//! one next to that of Home Assistant, and only the latter has it.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matter_rs_wire::envelope::EventMessage;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

use super::rest::{self, Rest, RestError};
use crate::border_routers::{is_link_local, now_ms, BorderRouterEntry, BorderRouters};
use crate::lock::lock;

pub const UPDATED_EVENT: &str = "thread_diagnostics_updated";
pub const DEFAULT_REST_PORT: u16 = 8081;

const TTL: Duration = Duration::from_secs(60 * 60);
const FIRST_BATCH: Duration = Duration::from_secs(5);
/// For a border router that keeps answering without ever getting done.
const MAX_DURATION: Duration = Duration::from_secs(10 * 60);
/// Per network. A border router has a handful.
const MAX_PROBES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum BatchSource {
    OtbrRest,
    None,
}

/// Why a batch is not the whole picture.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartialReason {
    /// Still going on. The other reasons are final.
    RestNoResponsesYet,
    BorderRouterUnreachable,
    /// There is no REST API, and for the alternative we would need credentials.
    NoCredentials,
    RestUnreachable,
    RestProtocol,
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Batch {
    pub ext_pan_id_hex: String,
    pub network_name: String,
    /// Epoch milliseconds.
    pub collected_at: u64,
    pub source: BatchSource,
    pub nodes: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_reason: Option<PartialReason>,
}

impl Batch {
    /// Milliseconds until this is too old. `None` for a failure, which says nothing that
    /// could get outdated: the next request tries again.
    fn expires_in(&self) -> Option<u64> {
        match self.partial_reason {
            None | Some(PartialReason::RestNoResponsesYet) => {
                Some((TTL.as_millis() as u64).saturating_sub(now_ms().saturating_sub(self.collected_at)))
            }
            Some(_) => None,
        }
    }

    pub fn to_wire(&self) -> Value {
        let mut wire = serde_json::to_value(self).expect("Batch serializes");
        if let Some(ms) = self.expires_in() { wire["expiresInMs"] = ms.into(); }
        wire
    }
}

/// Holds the first batch once it is there, and closes when the collecting is done.
type Collecting = watch::Receiver<Option<Batch>>;

#[derive(Default)]
struct Network {
    latest: Option<Batch>,
    rest: Option<Rest>,
    /// Addresses that were tried for a REST API.
    probed: HashSet<IpAddr>,
    collecting: Option<Collecting>,
    /// Held from looking for a source until the collecting has started.
    starting: Arc<tokio::sync::Mutex<()>>,
}

pub struct ThreadDiagnostics {
    border_routers: Arc<BorderRouters>,
    events: broadcast::Sender<EventMessage>,
    rest_port: u16,
    first_batch: Duration,
    /// Tells an address of a border router from one that cannot be.
    is_dialable: fn(&IpAddr) -> bool,
    client: reqwest::Client,
    /// By extended PAN id, in uppercase hex.
    networks: Mutex<BTreeMap<String, Network>>,
}

impl ThreadDiagnostics {
    /// Also starts looking for the REST API on every border router that shows up.
    pub fn start(
        border_routers: Arc<BorderRouters>, events: broadcast::Sender<EventMessage>, rest_port: u16,
    ) -> Arc<Self> {
        Self::start_with(border_routers, events, rest_port, FIRST_BATCH, is_dialable)
    }

    fn start_with(
        border_routers: Arc<BorderRouters>, events: broadcast::Sender<EventMessage>, rest_port: u16,
        first_batch: Duration, is_dialable: fn(&IpAddr) -> bool,
    ) -> Arc<Self> {
        let this = Arc::new(Self {
            border_routers, events, rest_port, first_batch, is_dialable, client: rest::client(),
            networks: Mutex::default(),
        });
        tokio::spawn(this.clone().follow_border_routers(this.border_routers.subscribe()));
        this
    }

    async fn follow_border_routers(self: Arc<Self>, mut changed: watch::Receiver<()>) {
        while changed.changed().await.is_ok() {
            let present = self.known_networks();
            // A network that comes back may have other border routers.
            for (_, network) in lock(&self.networks).iter_mut().filter(|(xp, _)| !present.contains(*xp)) {
                network.rest = None;
                network.probed.clear();
            }
            for xp in present {
                let this = self.clone();
                tokio::spawn(async move {
                    let _starting = this.network(&xp, |n| n.starting.clone()).lock_owned().await;
                    this.find_rest(&xp, &this.border_routers_of(&xp), false).await;
                });
            }
        }
    }

    fn network<R>(&self, xp: &str, f: impl FnOnce(&mut Network) -> R) -> R {
        f(lock(&self.networks).entry(xp.to_string()).or_default())
    }

    fn known_networks(&self) -> HashSet<String> {
        self.border_routers.list().into_iter().filter_map(|br| br.extended_pan_id_hex).collect()
    }

    /// The most capable first: the primary backbone router of the network, then others.
    fn border_routers_of(&self, xp: &str) -> Vec<BorderRouterEntry> {
        let mut found: Vec<_> = self.border_routers.list().into_iter()
            .filter(|br| br.extended_pan_id_hex.as_deref() == Some(xp)).collect();
        found.sort_by_cached_key(|br| {
            let state = br.state_bitmap_hex.as_deref().and_then(|s| u32::from_str_radix(s, 16).ok()).unwrap_or(0);
            let (active, primary) = (state & (1 << 7) != 0, state & (1 << 8) != 0);
            (Reverse((active, active && primary, br.addresses.iter().any(is_link_local))), br.ext_address_hex.clone())
        });
        found
    }

    /// Everything there is that is not outdated.
    pub fn cached(&self) -> Vec<Batch> {
        lock(&self.networks).values().filter_map(|n| n.latest.clone())
            .filter(|batch| batch.expires_in() != Some(0)).collect()
    }

    /// Starts collecting for every network a border router was found of.
    pub fn refresh_all(self: &Arc<Self>, force: bool) {
        for xp in self.known_networks() {
            let this = self.clone();
            tokio::spawn(async move { this.get(&xp, force).await });
        }
    }

    /// The diagnostics of a network: from the cache unless `force`, otherwise whatever
    /// the border router comes up with first.
    pub async fn get(self: &Arc<Self>, ext_pan_id: &str, force: bool) -> Batch {
        let xp = ext_pan_id.to_uppercase();
        if !force {
            if let Some(batch) = self.at_hand(&xp).await { return batch; }
        }
        let starting = self.network(&xp, |n| n.starting.clone()).lock_owned().await;
        if !force {
            // Someone else may have started it while we were waiting for our turn.
            if let Some(batch) = self.at_hand(&xp).await { return batch; }
        }

        let border_routers = self.border_routers_of(&xp);
        let name = border_routers.iter().find_map(|br| br.network_name.clone())
            .or_else(|| self.network(&xp, |n| Some(n.latest.as_ref()?.network_name.clone())))
            .unwrap_or_default();
        let failure = |reason| Batch {
            ext_pan_id_hex: xp.clone(), network_name: name.clone(), collected_at: now_ms(),
            source: BatchSource::None, nodes: vec![], partial_reason: Some(reason),
        };
        if border_routers.is_empty() {
            return self.publish(failure(PartialReason::BorderRouterUnreachable));
        }
        let Some(rest) = self.find_rest(&xp, &border_routers, force).await else {
            let reachable = border_routers.iter().flat_map(|br| &br.addresses).any(self.is_dialable);
            return self.publish(failure(match reachable {
                true => PartialReason::NoCredentials,
                false => PartialReason::BorderRouterUnreachable,
            }));
        };

        // The border router keeps the results of one round only, so another one has to
        // wait for the round that is going on, also when it is forced.
        if let Some(mut running) = self.network(&xp, |n| n.collecting.clone()) {
            while running.changed().await.is_ok() {}
        }
        let (first, collecting) = watch::channel(None);
        self.network(&xp, |n| n.collecting = Some(collecting.clone()));
        tokio::spawn(self.clone().collect(xp.clone(), name.clone(), rest, first));
        drop(starting);
        first_batch(collecting).await.unwrap_or_else(|| failure(PartialReason::Timeout))
    }

    /// A complete batch that is recent enough, or the first one of what is going on.
    async fn at_hand(&self, xp: &str) -> Option<Batch> {
        let (latest, collecting) = self.network(xp, |n| (n.latest.clone(), n.collecting.clone()));
        if let Some(batch) = latest.filter(|b| b.partial_reason.is_none() && b.expires_in() != Some(0)) {
            return Some(batch);
        }
        first_batch(collecting?).await
    }

    async fn collect(self: Arc<Self>, xp: String, name: String, rest: Rest, first: watch::Sender<Option<Batch>>) {
        let batch = |nodes, partial_reason| Batch {
            ext_pan_id_hex: xp.clone(), network_name: name.clone(), collected_at: now_ms(),
            source: BatchSource::OtbrRest, nodes, partial_reason,
        };
        let mut round = std::pin::pin!(tokio::time::timeout(MAX_DURATION, rest.collect()));
        let outcome = tokio::select! {
            outcome = &mut round => outcome,
            _ = tokio::time::sleep(self.first_batch) => {
                first.send_replace(Some(self.publish(batch(vec![], Some(PartialReason::RestNoResponsesYet)))));
                round.await
            }
        };
        let last = match outcome {
            Ok(Ok(nodes)) => {
                tracing::info!("collected Thread diagnostics of {} devices on {xp} from {}", nodes.len(), rest.address());
                batch(nodes, None)
            }
            Ok(Err(e)) => {
                tracing::warn!("collecting Thread diagnostics of {xp} failed: {e:?}");
                batch(vec![], Some(match e {
                    RestError::Unreachable(_) => PartialReason::RestUnreachable,
                    RestError::Protocol(_) => PartialReason::RestProtocol,
                }))
            }
            Err(_) => {
                tracing::warn!("collecting Thread diagnostics of {xp} took too long");
                batch(vec![], Some(PartialReason::Timeout))
            }
        };
        self.network(&xp, |n| {
            n.collecting = None;
            if last.partial_reason == Some(PartialReason::RestUnreachable) {
                // Look again next time: it may have another address by now.
                n.rest = None;
                n.probed.clear();
            }
        });
        let last = self.publish(last);
        first.send_if_modified(|first| first.is_none() && first.replace(last).is_none());
    }

    /// The REST API of this network, looked for on all its border routers at once. An
    /// address is tried only once, unless `force`: most border routers do not have it.
    async fn find_rest(&self, xp: &str, border_routers: &[BorderRouterEntry], force: bool) -> Option<Rest> {
        let known = self.network(xp, |n| n.rest.clone());
        if known.is_some() { return known; }

        let mut addresses: Vec<IpAddr> = border_routers.iter().flat_map(|br| &br.addresses)
            .filter(|ip| (self.is_dialable)(ip)).take(MAX_PROBES).copied().collect();
        self.network(xp, |n| {
            if force { n.probed.clear(); }
            addresses.retain(|ip| n.probed.insert(*ip));
        });
        let mut probes = JoinSet::new();
        for ip in addresses {
            let (client, xp, address) = (self.client.clone(), xp.to_string(), SocketAddr::new(ip, self.rest_port));
            probes.spawn(async move { Rest::probe(&client, address, &xp).await });
        }
        while let Some(outcome) = probes.join_next().await {
            match outcome {
                Ok(Ok(rest)) => {
                    tracing::info!("using the REST API at {} for Thread network {xp}", rest.address());
                    self.network(xp, |n| n.rest = Some(rest.clone()));
                    return Some(rest); // the other probes end with the set
                }
                Ok(Err(e)) => tracing::debug!("no REST API: {e:?}"),
                Err(e) => tracing::warn!("probe failed: {e}"),
            }
        }
        None
    }

    fn publish(&self, batch: Batch) -> Batch {
        self.network(&batch.ext_pan_id_hex, |n| n.latest = Some(batch.clone()));
        let _ = self.events.send(EventMessage { event: UPDATED_EVENT.into(), data: batch.to_wire() });
        batch
    }
}

async fn first_batch(mut collecting: Collecting) -> Option<Batch> {
    collecting.wait_for(Option::is_some).await.ok().and_then(|batch| batch.clone())
}

/// A link-local address means nothing without its interface, which mDNS does not tell.
/// The others are no address of a border router at all.
fn is_dialable(ip: &IpAddr) -> bool {
    !(is_link_local(ip) || ip.is_loopback() || ip.is_unspecified() || ip.is_multicast())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::border_routers::{Service, Source};
    use axum::extract::{Path, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde_json::json;

    const XP: &str = "1122334455667788";

    /// Plays the REST API of a border router, and writes down what it was asked.
    #[derive(Clone, Default)]
    struct StandIn {
        requests: Arc<Mutex<Vec<String>>>,
        /// How long a search for devices takes.
        search: Duration,
        searched_since: Arc<Mutex<Option<std::time::Instant>>>,
    }

    impl StandIn {
        fn log(&self, line: impl Into<String>) { lock(&self.requests).push(line.into()); }
        fn count(&self, line: &str) -> usize { lock(&self.requests).iter().filter(|l| *l == line).count() }
    }

    fn node() -> Json<Value> { Json(json!({"networkName": "Home", "extPanId": XP, "rloc16": 0})) }

    /// The API since 2024: tasks. The second device never answers.
    fn new_version(standin: StandIn) -> Router {
        async fn create(State(s): State<StandIn>, headers: HeaderMap, body: String) -> Response {
            let body: Value = serde_json::from_str(&body).unwrap();
            if headers["content-type"] != "application/vnd.api+json" { return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response(); }
            let task = &body["data"][0];
            let attributes = &task["attributes"];
            let id = match task["type"].as_str().unwrap() {
                "updateDeviceCollectionTask" => {
                    if ["maxAge", "maxRetries", "deviceCount", "timeout"].iter().any(|k| attributes[k].is_null()) {
                        return StatusCode::UNPROCESSABLE_ENTITY.into_response();
                    }
                    *lock(&s.searched_since) = Some(std::time::Instant::now());
                    "search".to_string()
                }
                "getNetworkDiagnosticTask" => format!("query-{}", attributes["destination"].as_str().unwrap()),
                other => panic!("{other}"),
            };
            s.log(id.clone());
            Json(json!({"data": [{"id": id, "type": task["type"]}]})).into_response()
        }
        async fn status(State(s): State<StandIn>, Path(id): Path<String>) -> Json<Value> {
            let status = match id.as_str() {
                "search" if lock(&s.searched_since).unwrap().elapsed() < s.search => "active",
                "query-00000000000000B2" => "stopped",
                _ => "completed",
            };
            Json(json!({"data": {"id": id, "attributes": {"status": status}}}))
        }
        Router::new()
            .route("/node", get(|State(s): State<StandIn>| async move { s.log("node"); node() }))
            .route("/api/actions", post(create))
            .route("/api/actions/{id}", get(status))
            .route("/api/devices", get(|| async {
                Json(json!([{"extAddress": "00000000000000A1"}, {"extAddress": "00000000000000B2"}, {"extAddress": "../x"}]))
            }))
            .route("/api/diagnostics", get(|| async {
                Json(json!([
                    {"extAddress": "00000000000000A1", "rloc16": "0x0400", "vendorName": "Acme"},
                    {"extAddress": "00000000000000A1", "rloc16": "0x0400", "vendorName": "Duplicate"},
                ]))
            }).delete(|State(s): State<StandIn>| async move { s.log("clear") }))
            .with_state(standin)
    }

    /// Before 2024.
    fn old_version(diagnostics: &'static str) -> Router {
        Router::new()
            .route("/node", get(|| async { Json(json!({"NetworkName": "Home", "ExtPanId": XP})) }))
            .route("/diagnostics", get(move || async move { diagnostics }))
    }

    async fn serve(router: Router) -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        port
    }

    struct Rig {
        diagnostics: Arc<ThreadDiagnostics>,
        found: Arc<BorderRouters>,
        events: broadcast::Receiver<EventMessage>,
    }

    impl Rig {
        async fn new(port: u16) -> Self { Self::with(port, |ip| !is_link_local(ip)) }

        fn with(port: u16, is_dialable: fn(&IpAddr) -> bool) -> Self {
            let found = Arc::new(BorderRouters::default());
            let (tx, events) = broadcast::channel(64);
            let first_batch = Duration::from_millis(200);
            Self { diagnostics: ThreadDiagnostics::start_with(found.clone(), tx, port, first_batch, is_dialable), found, events }
        }

        /// A border router shows up at this address.
        fn announce(&self, id: u8, address: &str) {
            self.found.resolved(Source::Meshcop, &Service {
                instance: "BR".into(),
                txt: vec![("xa".into(), vec![id; 8]), ("nn".into(), b"Home".to_vec()),
                    ("xp".into(), u64::from_str_radix(XP, 16).unwrap().to_be_bytes().to_vec())],
                srv: Some(("br.local".into(), 1)),
                addresses: vec![address.parse().unwrap()],
            });
        }

        async fn event(&mut self) -> Value {
            let event = tokio::time::timeout(Duration::from_secs(10), self.events.recv()).await.unwrap().unwrap();
            assert_eq!(event.event, UPDATED_EVENT);
            event.data
        }
    }

    #[tokio::test]
    async fn collects_from_a_new_version_and_caches_it() {
        let standin = StandIn::default();
        let mut r = Rig::new(serve(new_version(standin.clone())).await).await;
        r.announce(1, "127.0.0.1");
        // Slower than the first batch: the second device is asked three times.
        let batch = r.diagnostics.get(XP, false).await;
        assert_eq!((batch.source, batch.partial_reason), (BatchSource::OtbrRest, None));
        let wire = r.event().await;
        assert_eq!(wire["nodes"], json!([{"extMacAddress": "00000000000000A1", "rloc16": 1024, "vendorName": "Acme"}]));
        assert_eq!((&wire["extPanIdHex"], &wire["networkName"], &wire["source"]), (&json!(XP), &json!("Home"), &json!("otbr-rest")));
        assert!(wire["expiresInMs"].as_u64().unwrap() > 3_500_000);
        assert_eq!(wire.get("partialReason"), None);
        assert_eq!(standin.count("query-00000000000000B2"), 3);
        assert_eq!(standin.count("query-00000000000000A1"), 1);

        assert_eq!(r.diagnostics.get(XP, false).await, batch);
        assert_eq!(standin.count("search"), 1);
        r.diagnostics.get(XP, true).await;
        assert_eq!((standin.count("search"), standin.count("clear")), (2, 2));
        assert_eq!(r.diagnostics.cached().len(), 1);
    }

    #[tokio::test]
    async fn a_slow_round_is_shared_and_answered_in_parts() {
        let standin = StandIn { search: Duration::from_millis(700), ..Default::default() };
        let mut r = Rig::new(serve(new_version(standin.clone())).await).await;
        r.announce(1, "127.0.0.1");
        let (one, two) = tokio::join!(r.diagnostics.get(XP, false), r.diagnostics.get(XP, false));
        assert_eq!((one.partial_reason, &one), (Some(PartialReason::RestNoResponsesYet), &two));
        let first = r.event().await;
        assert_eq!((&first["partialReason"], &first["nodes"]), (&json!("rest_no_responses_yet"), &json!([])));
        assert!(first["expiresInMs"].is_u64());

        // Forced, it waits for the round that is going on instead of disturbing it.
        r.diagnostics.get(XP, true).await;
        assert_eq!(r.event().await["nodes"].as_array().unwrap().len(), 1);
        assert_eq!(standin.count("search"), 2);
        assert_eq!(r.event().await["partialReason"], "rest_no_responses_yet");
        assert_eq!(r.event().await.get("partialReason"), None);
    }

    #[tokio::test]
    async fn collects_from_an_old_version() {
        let port = serve(old_version(r#"[{"ExtAddress": "00000000000000A1", "Rloc16": 1024}, 3]"#)).await;
        let r = Rig::new(port).await;
        r.announce(1, "127.0.0.1");
        let batch = r.diagnostics.get(XP, false).await;
        assert_eq!(batch.nodes, [json!({"extMacAddress": "00000000000000A1", "rloc16": 1024})]);
    }

    #[tokio::test]
    async fn any_border_router_of_the_network_will_do() {
        let r = Rig::new(serve(old_version("[]")).await).await;
        r.announce(1, "127.0.0.2"); // nothing listens there
        r.announce(2, "127.0.0.1");
        assert_eq!(r.diagnostics.get(XP, false).await.partial_reason, None);
    }

    #[tokio::test]
    async fn without_a_source_it_says_why() {
        let mut r = Rig::new(1).await;
        let reason = |v: &Value| (v["source"].clone(), v["partialReason"].clone(), v.get("expiresInMs").cloned());
        let expected = |reason: &str| (json!("none"), json!(reason), None);
        r.diagnostics.get(XP, false).await;
        assert_eq!(reason(&r.event().await), expected("border_router_unreachable"));
        r.announce(1, "fe80::1");
        r.diagnostics.get(XP, false).await;
        assert_eq!(reason(&r.event().await), expected("border_router_unreachable"));
        r.announce(1, "127.0.0.1");
        r.diagnostics.get(XP, false).await;
        let event = r.event().await;
        assert_eq!(reason(&event), expected("no_credentials"));
        assert_eq!(event["networkName"], "Home");
        assert_eq!(r.diagnostics.cached().len(), 1, "a failure is listed too");
    }

    #[tokio::test]
    async fn answers_that_make_no_sense_are_a_protocol_error() {
        for body in ["<html>", "{}", "3"] {
            let r = Rig::new(serve(old_version(body)).await).await;
            r.announce(1, "127.0.0.1");
            let batch = r.diagnostics.get(XP, false).await;
            assert_eq!((batch.source, batch.partial_reason), (BatchSource::OtbrRest, Some(PartialReason::RestProtocol)));
        }
        let too_big: &'static str = Box::leak(format!("[{}1]", "1,".repeat(5 << 20)).into_boxed_str());
        let r = Rig::new(serve(old_version(too_big)).await).await;
        r.announce(1, "127.0.0.1");
        assert_eq!(r.diagnostics.get(XP, false).await.partial_reason, Some(PartialReason::RestProtocol));
    }

    /// Nothing but a border router of this network gets more than a look at `/node`.
    #[tokio::test]
    async fn only_a_border_router_of_the_network_is_used() {
        let hits = StandIn::default();
        let other_network = Router::new()
            .route("/node", get(|| async { Json(json!({"networkName": "Next door", "extPanId": "0000000000000001"})) }));
        let elsewhere = serve(old_version("[]")).await;
        let redirect = Router::new().route("/node", get(move || async move {
            (StatusCode::FOUND, [("location", format!("http://127.0.0.1:{elsewhere}/node"))])
        }));
        let not_one = Router::new().route("/node", get(|| async { "hello" }));
        for router in [other_network, redirect, not_one] {
            let h = hits.clone();
            let router = router.fallback(move || async move { h.log("hit"); StatusCode::NOT_FOUND });
            let r = Rig::new(serve(router).await).await;
            r.announce(1, "127.0.0.1");
            assert_eq!(r.diagnostics.get(XP, false).await.partial_reason, Some(PartialReason::NoCredentials));
        }
        assert_eq!(hits.count("hit"), 0);
    }

    #[tokio::test]
    async fn a_local_address_is_never_tried() {
        let standin = StandIn::default();
        let r = Rig::with(serve(new_version(standin.clone())).await, is_dialable);
        for (id, address) in ["127.0.0.1", "0.0.0.0", "224.0.0.251"].iter().enumerate() {
            r.announce(id as u8 + 1, address);
        }
        assert_eq!(r.diagnostics.get(XP, true).await.partial_reason, Some(PartialReason::BorderRouterUnreachable));
        assert_eq!(standin.count("node"), 0);
        assert!(is_dialable(&"192.0.2.1".parse().unwrap()) && is_dialable(&"fd00::1".parse().unwrap()));
    }

    #[tokio::test]
    async fn an_api_is_looked_for_when_a_border_router_shows_up() {
        let standin = StandIn::default();
        let r = Rig::new(serve(new_version(standin.clone())).await).await;
        r.announce(1, "127.0.0.1");
        let probed = async { while standin.count("node") == 0 { tokio::time::sleep(Duration::from_millis(10)).await; } };
        tokio::time::timeout(Duration::from_secs(10), probed).await.unwrap();
        r.diagnostics.get(XP, false).await;
        assert_eq!(standin.count("node"), 1, "once is enough");
    }
}
