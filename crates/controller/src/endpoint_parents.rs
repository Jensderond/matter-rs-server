//! `endpoint_parents` of a node: which endpoint each of its endpoints is part of.
//!
//! Only a device with a tree in it makes this more than "everything is below 0": a
//! bridge with its bridged devices, or an appliance composed of several parts.
//!
//! A `Descriptor.PartsList` comes in two kinds (Matter Core § 9.2.3). Most device
//! types list their own children. The root node, an aggregator and a bridged node
//! list every descendant, so there the innermost list that names an endpoint is the
//! one of its parent. An endpoint gets no entry while the attributes cannot tell,
//! as in matterjs-server, whose answers this has to equal.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use crate::endpoints::endpoint_of;

const ROOT: u16 = 0;

/// Device types whose `PartsList` names every descendant: aggregator, bridged node
/// and root node.
const FULL_FAMILY: [u64; 3] = [14, 19, 22];

/// The parent of every endpoint in `attributes` but the root, where it is known.
pub fn endpoint_parents(attributes: &Map<String, Value>) -> BTreeMap<u16, u16> {
    let endpoints: BTreeSet<u16> = attributes.keys().filter_map(|path| endpoint_of(path)).collect();
    let tree = Tree {
        parts: endpoints.iter().filter_map(|&e| Some((e, parts_list(attributes, e)?))).collect(),
        full_family: endpoints.iter().filter_map(|&e| Some((e, is_full_family(attributes, e)?))).collect(),
    };
    let present = tree.present();

    // From the root down, so that an endpoint is only placed below one that is placed
    // itself: two lists that name each other lead nowhere.
    let mut parents = BTreeMap::new();
    loop {
        let placed_before = parents.len();
        for &endpoint in endpoints.iter().filter(|e| **e != ROOT && present.contains(e)) {
            if parents.contains_key(&endpoint) { continue; }
            if let Some(parent) = tree.parent_of(endpoint, &present) {
                if parent == ROOT || parents.contains_key(&parent) { parents.insert(endpoint, parent); }
            }
        }
        if parents.len() == placed_before { return parents; }
    }
}

struct Tree {
    /// `PartsList` per endpoint that reported one.
    parts: BTreeMap<u16, BTreeSet<u16>>,
    /// Whether that list names every descendant, per endpoint of a known device type.
    full_family: BTreeMap<u16, bool>,
}

impl Tree {
    /// The endpoints the node has: those the root names, and, as some devices leave
    /// endpoints out there, those that one of them names in turn.
    fn present(&self) -> BTreeSet<u16> {
        let Some(root) = self.parts.get(&ROOT) else {
            return self.parts.keys().chain(self.full_family.keys()).copied().collect();
        };
        let mut present = root.clone();
        let mut pending: Vec<u16> = present.iter().copied().collect();
        while let Some(endpoint) = pending.pop() {
            for &part in self.parts.get(&endpoint).into_iter().flatten() {
                if self.reported(part) && present.insert(part) { pending.push(part); }
            }
        }
        present.insert(ROOT);
        present
    }

    /// Whether `endpoint` reported a descriptor list. Until it does, a list that names
    /// it may name an endpoint that does not exist.
    fn reported(&self, endpoint: u16) -> bool {
        self.parts.contains_key(&endpoint) || self.full_family.contains_key(&endpoint)
    }

    fn parent_of(&self, endpoint: u16, present: &BTreeSet<u16>) -> Option<u16> {
        let (mut children, mut families) = (Vec::new(), Vec::new());
        for (&claimant, _) in self.parts.iter().filter(|(e, parts)| present.contains(e) && parts.contains(&endpoint)) {
            if *self.full_family.get(&claimant)? { families.push(claimant) } else { children.push(claimant) }
        }
        let all: Vec<u16> = children.iter().chain(&families).copied().collect();
        if !children.is_empty() { return self.innermost(&children, &all); }
        let parent = self.innermost(&families, &all)?;
        // Whether a list further in names the endpoint as well is only known once every
        // endpoint named next to it has reported its own.
        let settled = self.parts[&parent].iter().all(|part| !present.contains(part) || self.parts.contains_key(part));
        settled.then_some(parent)
    }

    /// The one that names the fewest of the others; an endpoint named by several
    /// children lists, which the specification rules out, goes to the shortest list.
    fn innermost(&self, candidates: &[u16], claimants: &[u16]) -> Option<u16> {
        candidates.iter().copied().min_by_key(|candidate| {
            let parts = &self.parts[candidate];
            (claimants.iter().filter(|c| *c != candidate && parts.contains(c)).count(), parts.len(), *candidate)
        })
    }
}

/// `Descriptor.PartsList` of `endpoint`.
fn parts_list(attributes: &Map<String, Value>, endpoint: u16) -> Option<BTreeSet<u16>> {
    let list = attributes.get(&format!("{endpoint}/29/3"))?.as_array()?;
    Some(list.iter().filter_map(|part| u16::try_from(part.as_u64()?).ok()).collect())
}

/// Whether the `PartsList` of `endpoint` names every descendant; `None` when the
/// endpoint reports no device type to tell from.
fn is_full_family(attributes: &Map<String, Value>, endpoint: u16) -> Option<bool> {
    if endpoint == ROOT { return Some(true); }
    let types = attributes.get(&format!("{endpoint}/29/0"))?.as_array()?;
    let types: Vec<u64> = types.iter().filter_map(|t| t.get("0")?.as_u64()).collect();
    (!types.is_empty()).then(|| types.iter().any(|t| FULL_FAMILY.contains(t)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Attributes of a node from `(endpoint, device types, parts)`.
    fn node(endpoints: &[(u16, &[u16], &[u16])]) -> Map<String, Value> {
        endpoints.iter().flat_map(|(endpoint, types, parts)| {
            let types: Vec<Value> = types.iter().map(|t| json!({"0": t, "1": 1})).collect();
            [(format!("{endpoint}/29/0"), json!(types)), (format!("{endpoint}/29/3"), json!(parts))]
        }).collect()
    }

    fn parents(endpoints: &[(u16, &[u16], &[u16])]) -> Vec<(u16, u16)> {
        endpoint_parents(&node(endpoints)).into_iter().collect()
    }

    #[test]
    fn the_endpoints_of_a_plain_device_are_below_the_root() {
        assert_eq!(parents(&[(0, &[22], &[1, 2]), (1, &[256], &[]), (2, &[256], &[])]), [(1, 0), (2, 0)]);
        assert_eq!(parents(&[(0, &[22], &[])]), []);
    }

    /// The root and the aggregator both list everything below them, so endpoint 3 is in
    /// three lists; its parent is the bridged device it is a part of.
    #[test]
    fn a_bridged_device_is_below_its_aggregator_and_its_parts_below_it() {
        assert_eq!(
            parents(&[
                (0, &[22], &[1, 2, 3, 4]),
                (1, &[14], &[2, 3, 4]),
                (2, &[19], &[3]),
                (3, &[770], &[]),
                (4, &[19, 256], &[]),
            ]),
            [(1, 0), (2, 1), (3, 2), (4, 1)]
        );
    }

    #[test]
    fn a_composed_device_lists_its_own_children_only() {
        // A refrigerator (112) with two cabinets (113).
        assert_eq!(
            parents(&[(0, &[22], &[1, 2, 3]), (1, &[112], &[2, 3]), (2, &[113], &[]), (3, &[113], &[])]),
            [(1, 0), (2, 1), (3, 1)]
        );
    }

    #[test]
    fn what_the_attributes_do_not_tell_is_left_out() {
        // Endpoint 2 has not reported its parts yet, and may turn out to hold 1.
        let mut attributes = node(&[(0, &[22], &[1, 2]), (1, &[256], &[])]);
        attributes.insert("2/6/0".into(), json!(true));
        assert_eq!(endpoint_parents(&attributes), BTreeMap::new());

        // Endpoint 1 names a part, but not what kind of endpoint it is.
        let mut attributes = node(&[(0, &[22], &[1, 2]), (2, &[256], &[])]);
        attributes.insert("1/29/3".into(), json!([2]));
        assert_eq!(endpoint_parents(&attributes), BTreeMap::from([(1, 0)]));

        assert_eq!(endpoint_parents(&Map::new()), BTreeMap::new());
        // Two endpoints that name each other have no place in the tree.
        assert_eq!(parents(&[(0, &[22], &[1, 2]), (1, &[256], &[2]), (2, &[256], &[1])]), []);
    }

    #[test]
    fn an_endpoint_only_a_part_names_is_on_the_node_too() {
        assert_eq!(
            parents(&[(0, &[22], &[1]), (1, &[14], &[2]), (2, &[19], &[])]),
            [(1, 0), (2, 1)]
        );
        // One that was removed is not, even while its attributes are still here.
        assert_eq!(parents(&[(0, &[22], &[1]), (1, &[14], &[]), (2, &[19], &[])]), [(1, 0)]);
    }
}
