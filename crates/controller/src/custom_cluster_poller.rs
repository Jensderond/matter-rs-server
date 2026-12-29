//! Reads the energy values of the first Eve plugs, which have them in Eve's own
//! cluster and never report them through the subscription.
//!
//! A read costs Thread traffic, and battery on a device that has one, so only nodes
//! that need it are read: made by Eve, with those attributes, and without the standard
//! ElectricalPowerMeasurement cluster, which newer firmware has and which does report.
//! The rules and the timing are those of matterjs-server's `CustomClusterPoller`.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::Duration;

use matter_rs_wire::envelope::EventMessage;
use serde_json::{json, Map, Value};
use tokio::sync::broadcast;

use crate::endpoints::endpoint_of;
use crate::real::MatterController;
use crate::registry::Registry;
use crate::stack_api::{AttributePathSpec, Stack};

const EVE_VENDOR_ID: u64 = 0x130A;
const EVE_CLUSTER: u32 = 0x130A_FC01;
/// watt, wattAccumulated, voltage, current
const EVE_ENERGY_ATTRIBUTES: [u32; 4] = [0x130A_000A, 0x130A_000B, 0x130A_0008, 0x130A_0009];
const ELECTRICAL_POWER_MEASUREMENT: u32 = 0x0090;

/// Between two nodes, so that a round is not one burst on the Thread network.
const NODE_DELAY: Duration = Duration::from_secs(2);

/// The attributes of a node to poll; empty for nearly every node.
fn polled_attributes(attributes: &Map<String, Value>) -> Vec<AttributePathSpec> {
    // Bridges imitate the Eve cluster for the Eve app, and those do report.
    if attributes.get("0/40/2").and_then(Value::as_u64) != Some(EVE_VENDOR_ID) { return vec![]; }
    let measurement = ELECTRICAL_POWER_MEASUREMENT.to_string();
    if attributes.keys().any(|path| path.split('/').nth(1) == Some(&measurement)) { return vec![]; }
    attributes.keys()
        .filter_map(|path| {
            let attribute = EVE_ENERGY_ATTRIBUTES.into_iter()
                .find(|a| path.ends_with(&format!("/{EVE_CLUSTER}/{a}")))?;
            Some(AttributePathSpec {
                endpoint: Some(endpoint_of(path)?), cluster: Some(EVE_CLUSTER), attribute: Some(attribute),
            })
        })
        .collect()
}

struct Poller {
    stack: Arc<dyn Stack>,
    registry: Arc<Registry>,
    events: broadcast::Sender<EventMessage>,
    interval: Duration,
}

impl MatterController {
    /// Runs for the rest of the process, asleep while no node needs it.
    pub fn spawn_custom_cluster_poller(&self, interval: Duration) -> tokio::task::JoinHandle<()> {
        let poller = Poller {
            stack: self.stack.clone(), registry: self.registry.clone(), events: self.events.clone(), interval,
        };
        tokio::spawn(poller.run())
    }
}

impl Poller {
    async fn run(self) {
        loop {
            self.node_that_needs_it().await;
            tokio::time::sleep(initial_delay()).await;
            while !self.nodes().is_empty() {
                self.poll_all().await;
                tokio::time::sleep(self.interval).await;
            }
        }
    }

    /// Nodes that need polling, connected or not.
    fn nodes(&self) -> Vec<u64> {
        self.registry.node_ids().into_iter().filter(|id| !self.attributes_of(*id).is_empty()).collect()
    }

    fn attributes_of(&self, node_id: u64) -> Vec<AttributePathSpec> {
        self.registry.with_entry(node_id, |e| polled_attributes(&e.record.attributes)).unwrap_or_default()
    }

    async fn node_that_needs_it(&self) {
        // Subscribed before the check, so a node arriving in between is not missed.
        let mut events = self.events.subscribe();
        while self.nodes().is_empty() {
            // Only these bring a node whose attributes were not there before. A lagging
            // receiver may have lost one, so that counts as well.
            while matches!(events.recv().await, Ok(ev) if !matches!(&*ev.event, "node_added" | "node_updated")) {}
        }
    }

    async fn poll_all(&self) {
        let mut polled = 0;
        for node_id in self.nodes() {
            if polled > 0 { tokio::time::sleep(NODE_DELAY).await; }
            // Not `available`, which outlives the connection: reading a node that just
            // went away only waits for a timeout.
            if self.registry.with_entry(node_id, |e| e.connected) != Some(true) { continue; }
            polled += 1;
            // Eve wants the read fabric-filtered.
            match self.stack.read_attributes(node_id, self.attributes_of(node_id), true).await {
                Ok(values) => self.apply(node_id, values),
                Err(e) => tracing::warn!("Failed to poll custom attributes of node {node_id}: {}", e.message),
            }
        }
        if polled > 0 { tracing::debug!("Polled {polled} node(s) for energy data"); }
    }

    /// Update the cache and report what changed.
    ///
    /// Not written to disk: the first report of the next subscription brings these
    /// values again, so a write per interval would only wear the storage.
    fn apply(&self, node_id: u64, values: Vec<(String, Value)>) {
        self.registry.with_entry(node_id, |e| {
            for (path, value) in values {
                if e.record.attributes.get(&path) == Some(&value) { continue; }
                e.record.attributes.insert(path.clone(), value.clone());
                let _ = self.events.send(EventMessage {
                    event: "attribute_updated".into(), data: json!([node_id, path, value]),
                });
            }
        });
    }
}

/// 30 to 60 s, so that servers which start together do not poll together.
fn initial_delay() -> Duration {
    // `RandomState` is seeded randomly, which is random enough and needs no dependency.
    Duration::from_millis(30_000 + RandomState::new().build_hasher().finish() % 30_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::real::test_rig::*;
    use crate::stack_api::{NodeConnState, StackError, StackErrorKind, StackEvent};

    const WATT: &str = "1/319486977/319422474";

    fn eve() -> Value {
        json!({"0/40/2": 4874, WATT: 1.5, "1/319486977/319422475": 10.0, "1/319486977/319422464": "", "1/6/0": true})
    }

    fn paths(attributes: Value) -> Vec<(u16, u32)> {
        polled_attributes(attributes.as_object().unwrap()).iter()
            .map(|p| (p.endpoint.unwrap(), p.attribute.unwrap())).collect()
    }

    #[test]
    fn only_old_eve_plugs_are_polled() {
        assert_eq!(paths(eve()), [(1, 0x130A_000A), (1, 0x130A_000B)]);
        let with = |path: &str, value: Value| { let mut a = eve(); a[path] = value; paths(a) };
        assert!(with("0/40/2", json!(65521)).is_empty(), "another vendor");
        assert!(with("2/144/8", json!(0)).is_empty(), "reports through the standard cluster");
        assert!(paths(json!({"0/40/2": 4874, "1/319486977/319422470": 3})).is_empty(), "a contact sensor");
        assert!(paths(json!({})).is_empty());
    }

    fn eve_rig() -> Rig {
        let mut node = node_record(5);
        node.attributes = eve().as_object().unwrap().clone();
        rig_with_nodes(vec![node, node_record(6)])
    }

    async fn connect(r: &Rig, node_id: u64) {
        r._stack_tx.send(StackEvent::NodeState { node_id, state: NodeConnState::Connected { max_interval_secs: 60 } }).unwrap();
        while r.ctrl.registry.with_entry(node_id, |e| e.connected) != Some(true) { tokio::task::yield_now().await; }
    }

    fn reads(r: &Rig) -> usize { r.stack.calls().iter().filter(|c| c.starts_with("read ")).count() }

    #[tokio::test(start_paused = true)]
    async fn polls_at_the_interval_and_reports_changes_only() {
        let r = eve_rig();
        connect(&r, 5).await;
        connect(&r, 6).await;
        let mut events = r.ctrl.events.subscribe();
        r.ctrl.spawn_custom_cluster_poller(Duration::from_secs(300));

        tokio::time::sleep(Duration::from_secs(29)).await;
        assert_eq!(reads(&r), 0);
        *r.stack.read_response.lock().unwrap() =
            Some(Ok(vec![(WATT.into(), json!(2.5)), ("1/319486977/319422475".into(), json!(10.0))]));
        tokio::time::sleep(Duration::from_secs(32)).await;
        assert_eq!(events.try_recv().unwrap().data, json!([5, WATT, 2.5]));
        assert!(events.try_recv().is_err(), "the unchanged value must stay silent");
        assert_eq!(r.ctrl.registry.node_data(5).unwrap().attributes[WATT], 2.5);

        // A failed read is not the end of it, and the other node is never read.
        *r.stack.read_response.lock().unwrap() = Some(Err(StackError::new(StackErrorKind::Timeout, "no answer")));
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(reads(&r), 3);
        assert!(r.stack.calls().iter().filter(|c| c.starts_with("read ")).all(|c| c == "read node=5 paths=2 ff=true"));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unconnected_node_is_left_alone() {
        let r = eve_rig();
        r.ctrl.spawn_custom_cluster_poller(Duration::from_secs(60));
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(reads(&r), 0);
        connect(&r, 5).await;
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(reads(&r), 1);
        // Still available, during the grace period, but no longer connected.
        r._stack_tx.send(StackEvent::NodeState { node_id: 5, state: NodeConnState::Reconnecting }).unwrap();
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert!(r.ctrl.registry.node_data(5).unwrap().available);
        assert_eq!(reads(&r), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_added_later_is_picked_up_after_the_initial_delay() {
        let r = rig_with_nodes(vec![node_record(5)]);
        r.ctrl.spawn_custom_cluster_poller(Duration::from_secs(86_400));
        connect(&r, 5).await;
        tokio::time::sleep(Duration::from_secs(300)).await;
        r._stack_tx.send(StackEvent::PrimingSnapshot {
            node_id: 5, attributes: serde_json::from_value(eve()).unwrap(),
        }).unwrap();
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(reads(&r), 1);
    }
}
