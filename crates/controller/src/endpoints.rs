//! Endpoints that come and go on a node, which is what a bridge does when a
//! device is added to it or removed from it.
//!
//! A device that drops an endpoint reports a shorter root `PartsList` and nothing
//! else: there is no report for an attribute that is no longer there. So the list
//! is what says that an endpoint is gone. One that is added arrives with
//! attributes of its own, and is announced once those are here.

use std::collections::BTreeSet;

use matter_rs_wire::envelope::EventMessage;
use serde_json::{json, Map, Value};
use tokio::sync::broadcast;

use crate::registry::Registry;

type Attributes = Map<String, Value>;

/// `Descriptor.PartsList` of the root endpoint: every other endpoint of the node.
const ROOT_PARTS_LIST: &str = "0/29/3";

/// What an update did to the endpoints of a node.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct EndpointChanges {
    pub added: BTreeSet<u16>,
    pub removed: BTreeSet<u16>,
}

impl EndpointChanges {
    pub fn is_empty(&self) -> bool { self.added.is_empty() && self.removed.is_empty() }

    fn between(before: &BTreeSet<u16>, after: &BTreeSet<u16>) -> Self {
        Self {
            added: after.difference(before).copied().collect(),
            removed: before.difference(after).copied().collect(),
        }
    }
}

/// The endpoint of an "endpoint/cluster/attribute" path.
pub fn endpoint_of(path: &str) -> Option<u16> { path.split('/').next()?.parse().ok() }

fn endpoints(attributes: &Attributes) -> BTreeSet<u16> {
    attributes.keys().filter_map(|path| endpoint_of(path)).collect()
}

fn root_parts(attributes: &Attributes) -> Option<BTreeSet<u16>> {
    let parts = attributes.get(ROOT_PARTS_LIST)?.as_array()?;
    parts.iter().map(|p| p.as_u64().and_then(|p| u16::try_from(p).ok())).collect()
}

/// Replace everything known about a node with a full read of it.
pub fn replace(attributes: &mut Attributes, snapshot: Attributes) -> EndpointChanges {
    let before = endpoints(attributes);
    *attributes = snapshot;
    // The first read of a node is not news about its endpoints.
    if before.is_empty() { return EndpointChanges::default(); }
    EndpointChanges::between(&before, &endpoints(attributes))
}

/// Merge the changes of a report, and drop the endpoints it takes off the root
/// `PartsList`.
///
/// Only what was on the list before and is not now counts as removed. An endpoint
/// that was never listed is a device with an incomplete list, not a removal.
pub fn merge(attributes: &mut Attributes, changes: &[(String, Value)]) -> EndpointChanges {
    let before = endpoints(attributes);
    let listed_before = root_parts(attributes);
    for (path, value) in changes {
        attributes.insert(path.clone(), value.clone());
    }
    if let (Some(was), Some(is)) = (listed_before, root_parts(attributes)) {
        let gone: BTreeSet<u16> = was.difference(&is).copied().filter(|e| *e != 0).collect();
        if !gone.is_empty() {
            attributes.retain(|path, _| endpoint_of(path).is_none_or(|e| !gone.contains(&e)));
        }
    }
    if before.is_empty() { return EndpointChanges::default(); }
    EndpointChanges::between(&before, &endpoints(attributes))
}

/// Announce an update of a whole node, in the order clients depend on:
/// `endpoint_removed` while they still know the endpoint, then the node without it
/// and with the new ones, then `endpoint_added` for what they can now look up.
pub fn emit_node_updated(
    registry: &Registry,
    events: &broadcast::Sender<EventMessage>,
    node_id: u64,
    changes: &EndpointChanges,
) {
    let endpoint_event = |event: &str, endpoint_id: u16| {
        tracing::info!("Node {node_id}: {event} {endpoint_id}");
        let _ = events.send(EventMessage {
            event: event.into(),
            data: json!({"node_id": node_id, "endpoint_id": endpoint_id}),
        });
    };
    for e in &changes.removed { endpoint_event("endpoint_removed", *e); }
    // `None` when the node was removed in the meantime: nothing left to report.
    let Some(node) = registry.node_data(node_id) else { return };
    let _ = events.send(EventMessage {
        event: "node_updated".into(),
        data: serde_json::to_value(&node).expect("MatterNodeData serializes"),
    });
    for e in &changes.added { endpoint_event("endpoint_added", *e); }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(v: Value) -> Attributes { v.as_object().unwrap().clone() }
    fn set(e: &[u16]) -> BTreeSet<u16> { e.iter().copied().collect() }

    fn bridge() -> Attributes {
        attrs(json!({"0/29/3": [1, 2, 20], "1/29/3": [2, 20], "2/6/0": true, "2/29/3": [], "20/6/0": false}))
    }

    #[test]
    fn a_shorter_parts_list_removes_the_endpoint_and_only_that() {
        let mut a = bridge();
        let c = merge(&mut a, &[("0/29/3".into(), json!([1, 20])), ("1/29/3".into(), json!([20]))]);
        assert_eq!(c, EndpointChanges { added: set(&[]), removed: set(&[2]) });
        // 20 starts with the same digit: endpoints are compared, not prefixes.
        assert_eq!(a, attrs(json!({"0/29/3": [1, 20], "1/29/3": [20], "20/6/0": false})));
    }

    #[test]
    fn a_new_endpoint_counts_once_its_attributes_are_here() {
        let mut a = bridge();
        let listed = merge(&mut a, &[("0/29/3".into(), json!([1, 2, 3, 20]))]);
        assert!(listed.is_empty());
        let reported = merge(&mut a, &[("3/6/0".into(), json!(true))]);
        assert_eq!(reported, EndpointChanges { added: set(&[3]), removed: set(&[]) });
        assert!(merge(&mut a, &[("3/6/0".into(), json!(false))]).is_empty());
    }

    #[test]
    fn an_endpoint_can_be_replaced_in_one_report() {
        let mut a = bridge();
        let c = merge(&mut a, &[("0/29/3".into(), json!([1, 3, 20])), ("3/6/0".into(), json!(true))]);
        assert_eq!(c, EndpointChanges { added: set(&[3]), removed: set(&[2]) });
    }

    #[test]
    fn other_changes_and_unusable_lists_remove_nothing() {
        for value in [json!(null), json!([1, "x"]), json!(5)] {
            let mut a = bridge();
            assert!(merge(&mut a, &[("0/29/3".into(), value)]).is_empty());
            assert!(a.contains_key("2/6/0"));
        }
        let mut a = bridge();
        // The list of another endpoint is not the list of the node.
        assert!(merge(&mut a, &[("1/29/3".into(), json!([]))]).is_empty());
        // Never listed, so not removed by a list that omits it either.
        let mut a = attrs(json!({"0/29/3": [1], "1/6/0": true, "9/6/0": true}));
        assert!(merge(&mut a, &[("0/29/3".into(), json!([1]))]).is_empty());
    }

    #[test]
    fn a_full_read_compares_endpoints_except_the_first_time() {
        let mut a = Attributes::new();
        assert!(replace(&mut a, bridge()).is_empty());
        let c = replace(&mut a, attrs(json!({"0/29/3": [1, 3], "1/29/3": [3], "3/6/0": true})));
        assert_eq!(c, EndpointChanges { added: set(&[3]), removed: set(&[2, 20]) });
    }
}
