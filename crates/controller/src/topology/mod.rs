//! The network map behind `get_network_topology`, and `network_topology_updated`
//! when it changes.
//!
//! The map is derived from the attribute cache ([`graph`]), so asking for it costs the
//! network nothing. Only a refresh reads from the nodes.

pub mod graph;

use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use matter_rs_wire::envelope::EventMessage;
use serde_json::{json, Value};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::border_routers::{now_ms, BorderRouters};
use crate::lock::lock;
use crate::registry::Registry;
use crate::stack_api::{AttributePathSpec, Stack};
use crate::storage::Storage;
use crate::test_nodes::TestNodes;
use graph::{Graph, NetworkType, Topology};

pub const UPDATED_EVENT: &str = "network_topology_updated";

/// Changes come in bursts; the map is rebuilt once they pause for this long.
const DEBOUNCE: Duration = Duration::from_secs(2);
const PERIODIC: Duration = Duration::from_secs(60);

const REFRESH_TIMEOUT: Duration = Duration::from_secs(30);
/// Nodes read at the same time. They share one slow radio channel.
const REFRESH_CONCURRENCY: usize = 4;

/// The first round waits until the nodes had time to connect after a start.
const POLL_DELAY: Duration = Duration::from_secs(6 * 60);
const POLL_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

const THREAD_PATHS: &[&str] = &["0/53/7", "0/53/8", "0/51/0", "0/53/64", "0/53/1", "0/53/2", "0/53/4"];
const WIFI_PATHS: &[&str] = &["0/54/0", "0/54/3", "0/54/4", "0/49/1"];
/// The neighbor and route tables, and the address a node has in those of others.
const THREAD_TABLES: &[&str] = &["0/53/7", "0/53/8", "0/51/0"];

/// NetworkCommissioning, GeneralDiagnostics, and the Thread and Wi-Fi diagnostics.
const CLUSTERS: &[&str] = &["49", "51", "53", "54"];

pub struct NetworkTopology {
    registry: Arc<Registry>,
    test_nodes: Arc<TestNodes>,
    stack: Arc<dyn Stack>,
    storage: Arc<Storage>,
    events: broadcast::Sender<EventMessage>,
    border_routers: Arc<BorderRouters>,
    /// The map as clients last heard of it.
    announced: Mutex<Option<Graph>>,
    /// The refresh that is going on, if any.
    refreshing: Mutex<Option<watch::Receiver<Option<Topology>>>>,
    watching: Once,
}

impl NetworkTopology {
    pub fn new(
        registry: Arc<Registry>,
        test_nodes: Arc<TestNodes>,
        stack: Arc<dyn Stack>,
        storage: Arc<Storage>,
        events: broadcast::Sender<EventMessage>,
        border_routers: Arc<BorderRouters>,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry, test_nodes, stack, storage, events, border_routers,
            announced: Mutex::new(None), refreshing: Mutex::new(None), watching: Once::new(),
        })
    }

    /// Starts watching for changes, if that was not done yet: nobody pays for the map
    /// until it was asked for. The first event follows shortly after, with the map as it
    /// is.
    pub fn watch(self: &Arc<Self>) {
        self.watching.call_once(|| { tokio::spawn(self.clone().run()); });
    }

    async fn run(self: Arc<Self>) {
        let mut events = self.events.subscribe();
        let mut border_routers = self.border_routers.subscribe();
        let mut periodic = tokio::time::interval_at(Instant::now() + PERIODIC, PERIODIC);
        let mut rebuild_at = Some(Instant::now() + DEBOUNCE);
        loop {
            let debounce = async {
                match rebuild_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            let relevant = tokio::select! {
                event = events.recv() => match event {
                    Ok(event) => can_change_the_map(&event),
                    Err(broadcast::error::RecvError::Lagged(_)) => true,
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                _ = border_routers.changed() => true,
                _ = periodic.tick() => {
                    self.announce(&self.build());
                    false
                }
                _ = debounce => {
                    rebuild_at = None;
                    self.announce(&self.build());
                    false
                }
            };
            if relevant { rebuild_at = Some(Instant::now() + DEBOUNCE); }
        }
    }

    pub fn build(&self) -> Topology {
        let mut nodes = self.registry.all_node_data(false);
        nodes.extend(self.test_nodes.for_the_map());
        let graph = graph::build(&nodes, &self.border_routers.list());
        Topology { collected_at: now_ms(), graph }
    }

    fn announce(&self, topology: &Topology) {
        let mut announced = lock(&self.announced);
        if announced.as_ref() == Some(&topology.graph) { return; }
        *announced = Some(topology.graph.clone());
        let _ = self.events.send(EventMessage {
            event: UPDATED_EVENT.into(),
            data: serde_json::to_value(topology).expect("Topology serializes"),
        });
    }

    /// Reads the tables from every node that is online, then builds the map. A node
    /// that does not answer keeps what is known about it. Whoever asks while this is
    /// going on gets the same result: it costs every node radio traffic.
    pub async fn refresh(self: &Arc<Self>) -> Topology {
        let mut result = {
            let mut refreshing = lock(&self.refreshing);
            match &*refreshing {
                // An error means that the task that ran it is done.
                Some(running) if running.has_changed().is_ok() => running.clone(),
                _ => {
                    let (done, result) = watch::channel(None);
                    let this = self.clone();
                    tokio::spawn(async move {
                        this.read_nodes().await;
                        let topology = this.build();
                        this.announce(&topology);
                        let _ = done.send(Some(topology));
                    });
                    *refreshing = Some(result.clone());
                    result
                }
            }
        };
        let result = result.wait_for(Option::is_some).await.ok().and_then(|t| t.clone());
        result.unwrap_or_else(|| self.build())
    }

    async fn read_nodes(self: &Arc<Self>) {
        let nodes = self.registry.all_node_data(true);
        let mut queue = nodes.iter().filter_map(|n| match graph::network_type(&n.attributes) {
            NetworkType::Thread => Some((n.node_id, THREAD_PATHS)),
            NetworkType::Wifi => Some((n.node_id, WIFI_PATHS)),
            NetworkType::Ethernet | NetworkType::Unknown => None,
        });
        let mut running = JoinSet::new();
        let read_all = async {
            loop {
                while running.len() < REFRESH_CONCURRENCY {
                    let Some((node_id, paths)) = queue.next() else { break };
                    let this = self.clone();
                    running.spawn(async move { this.read(node_id, paths).await });
                }
                if running.join_next().await.is_none() { break; }
            }
        };
        if tokio::time::timeout(REFRESH_TIMEOUT, read_all).await.is_err() {
            tracing::debug!("not every node answered in time for the network map");
        }
        // What is still running may finish, and shows up in the next map.
        running.detach_all();
    }

    /// Reads attributes of the root endpoint into the cache, and tells the clients
    /// what changed, the way a report of the node itself would.
    async fn read(&self, node_id: u64, paths: &[&str]) {
        let specs = paths.iter().filter_map(|p| path_spec(p)).collect();
        // Fabric filtered, like the subscription that fills the cache.
        let values = match self.stack.read_attributes(node_id, specs, true).await {
            Ok(values) => values,
            Err(e) => {
                tracing::debug!("reading the network diagnostics of node {node_id} failed: {}", e.message);
                return;
            }
        };
        let changed = self.registry.with_entry(node_id, |entry| {
            let attributes = &mut entry.record.attributes;
            let changed: Vec<(String, Value)> = values.into_iter()
                .filter(|(path, value)| attributes.get(path) != Some(value)).collect();
            attributes.extend(changed.iter().cloned());
            changed
        }).unwrap_or_default();
        if changed.is_empty() { return; }
        for (path, value) in changed {
            let _ = self.events.send(EventMessage {
                event: "attribute_updated".into(),
                data: json!([node_id, path, value]),
            });
        }
        if let Some(record) = self.registry.snapshot_record(node_id) {
            if let Err(e) = self.storage.save_node(&record) {
                tracing::error!("failed to persist node {node_id}: {e}");
            }
        }
    }

    /// Reads the Thread tables once a day. Nodes do not report every change in them.
    pub fn poll_thread_tables(self: &Arc<Self>) {
        let this = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(POLL_DELAY).await;
            loop {
                for node in this.registry.all_node_data(true) {
                    if graph::network_type(&node.attributes) != NetworkType::Thread { continue; }
                    let paths: Vec<&str> = THREAD_TABLES.iter().copied()
                        .filter(|p| node.attributes.contains_key(*p)).collect();
                    if !paths.is_empty() { this.read(node.node_id, &paths).await; }
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        });
    }
}

/// "endpoint/cluster/attribute", from the constants above.
fn path_spec(path: &str) -> Option<AttributePathSpec> {
    let mut parts = path.split('/');
    Some(AttributePathSpec {
        endpoint: Some(parts.next()?.parse().ok()?),
        cluster: Some(parts.next()?.parse().ok()?),
        attribute: Some(parts.next()?.parse().ok()?),
    })
}

fn can_change_the_map(event: &EventMessage) -> bool {
    match event.event.as_str() {
        "node_added" | "node_updated" | "node_removed" => true,
        "attribute_updated" => event.data.get(1).and_then(Value::as_str)
            .and_then(|path| path.split('/').nth(1))
            .is_some_and(|cluster| CLUSTERS.contains(&cluster)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use crate::api::Controller;
    use crate::real::test_rig::*;
    use crate::stack_api::{NodeConnState, StackEvent};
    use matter_rs_wire::envelope::EventMessage;
    use serde_json::{json, Value};
    use tokio::sync::broadcast::Receiver;

    fn wifi_rig() -> Rig {
        let mut node = node_record(5);
        node.attributes = json!({"0/49/65532": 1, "0/54/0": "ESIzRFVm", "0/54/4": -50, "1/6/0": false})
            .as_object().unwrap().clone();
        rig_with_nodes(vec![node])
    }

    /// The next map, or `None` when there is none for a while. The clock is paused, so
    /// this takes no time.
    async fn next_map(events: &mut Receiver<EventMessage>) -> Option<Value> {
        let next = async {
            loop {
                let event = events.recv().await.unwrap();
                if event.event == super::UPDATED_EVENT { return event.data; }
            }
        };
        tokio::time::timeout(super::PERIODIC * 3, next).await.ok()
    }

    fn report(r: &Rig, path: &str, value: Value) {
        r._stack_tx.send(StackEvent::AttributesChanged { node_id: 5, changes: vec![(path.into(), value)] }).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_announced_before_the_first_request() {
        let r = wifi_rig();
        let mut events = r.ctrl.subscribe_events();
        report(&r, "0/54/4", json!(-90));
        assert_eq!(next_map(&mut events).await, None);
        let map = call(&r, "get_network_topology", json!({})).await.unwrap();
        assert!(map["collected_at"].as_u64().unwrap() > 1_700_000_000_000);
        assert_eq!(map["connections"][0]["strength"], "weak");
        let announced = next_map(&mut events).await.unwrap();
        assert_eq!((&announced["nodes"], &announced["connections"]), (&map["nodes"], &map["connections"]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_map_is_announced_when_it_changed_and_only_then() {
        let r = wifi_rig();
        call(&r, "get_network_topology", json!({})).await.unwrap();
        let mut events = r.ctrl.subscribe_events();
        assert!(next_map(&mut events).await.is_some());
        assert_eq!(next_map(&mut events).await, None);

        report(&r, "1/6/0", json!(true));
        assert_eq!(next_map(&mut events).await, None);
        // A burst gives one map.
        report(&r, "0/54/4", json!(-75));
        report(&r, "0/54/4", json!(-95));
        assert_eq!(next_map(&mut events).await.unwrap()["connections"][0]["strength"], "weak");
        assert_eq!(next_map(&mut events).await, None);

        r._stack_tx.send(StackEvent::NodeState { node_id: 5, state: NodeConnState::Connected { max_interval_secs: 60 } }).unwrap();
        assert_eq!(next_map(&mut events).await.unwrap()["nodes"][0]["available"], true);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refresh_reads_the_nodes_that_are_online() {
        let r = wifi_rig();
        call(&r, "get_network_topology", json!({"refresh": true})).await.unwrap();
        assert!(!r.stack.calls().iter().any(|c| c.starts_with("read")), "the node is offline");

        r.ctrl.registry.set_available(5, true);
        *r.stack.read_response.lock().unwrap() =
            Some(Ok(vec![("0/54/4".into(), json!(-90)), ("0/54/0".into(), json!("ESIzRFVm"))]));
        let mut events = r.ctrl.subscribe_events();
        let (args, again) = (json!({"refresh": true}), json!({"refresh": true}));
        let (one, two) = tokio::join!(call(&r, "get_network_topology", args), call(&r, "get_network_topology", again));
        let one = one.unwrap();
        assert_eq!(one["connections"][0]["source_to_target"]["rssi"], -90);
        assert_eq!(one, two.unwrap());
        assert_eq!(r.stack.calls().iter().filter(|c| *c == "read node=5 paths=4 ff=true").count(), 1);

        // Only what changed, and before the map it leads to.
        let first = events.recv().await.unwrap();
        assert_eq!((first.event.as_str(), first.data), ("attribute_updated", json!([5, "0/54/4", -90])));
        assert_eq!(events.recv().await.unwrap().event, super::UPDATED_EVENT);
        assert_eq!(r.ctrl.storage.load_nodes()[0].attributes["0/54/4"], -90);

        // A node that does not answer keeps its place on the map.
        let map = call(&r, "get_network_topology", json!({"refresh": true})).await.unwrap();
        assert_eq!(map["connections"][0]["source_to_target"]["rssi"], -90);
    }

    #[tokio::test(start_paused = true)]
    async fn thread_tables_are_read_once_a_day() {
        let mut node = node_record(5);
        node.attributes = json!({"0/49/65532": 2, "0/53/7": [], "0/51/0": []}).as_object().unwrap().clone();
        let r = rig_with_nodes(vec![node, node_record(6)]);
        r.ctrl.registry.set_available(5, true);
        r.ctrl.registry.set_available(6, true);
        r.ctrl.network.topology.poll_thread_tables();
        let reads = || r.stack.calls().iter().filter(|c| c.starts_with("read")).cloned().collect::<Vec<_>>();
        tokio::time::sleep(super::POLL_DELAY / 2).await;
        assert!(reads().is_empty());
        tokio::time::sleep(super::POLL_DELAY).await;
        assert_eq!(reads(), ["read node=5 paths=2 ff=true"]);
        tokio::time::sleep(super::POLL_INTERVAL).await;
        assert_eq!(reads().len(), 2);
    }
}
