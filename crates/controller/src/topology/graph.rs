//! Derives the network map from what the nodes report about their own connection:
//! the Thread neighbor and route tables, and the access point of a Wi-Fi node.
//!
//! A Thread link is reported by both ends, each with its own idea of its quality, or
//! by one end only when the other is not ours. So links are collected per pair of
//! nodes first. Neighbors that are not commissioned here become nodes as well: a
//! border router when mDNS knows the address, `thread_unknown` otherwise.
//!
//! Adapted from `topology-utils.ts` and `NetworkTopologyService.ts` of
//! matterjs-server (Apache-2.0, Open Home Foundation), so that both servers draw the
//! same map.

use std::collections::{BTreeMap, HashMap, HashSet};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use matter_rs_wire::node::MatterNodeData;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::border_routers::{hex, BorderRouterEntry};

type Attributes = Map<String, Value>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkType {
    Thread,
    Wifi,
    Ethernet,
    Unknown,
}

/// Ordered from worst to best. `None` is a link that is known to be dead,
/// `Unknown` one that nobody measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Strength {
    Unknown,
    None,
    Weak,
    Medium,
    Strong,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Topology {
    /// Epoch milliseconds.
    pub collected_at: u64,
    #[serde(flatten)]
    pub graph: Graph,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Graph {
    pub nodes: Vec<Node>,
    pub connections: Vec<Connection>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Node {
    pub id: String,
    pub kind: &'static str,
    pub network_type: NetworkType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_bridge: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ext_address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rloc16: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ext_pan_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vendor_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bssid: Option<String>,
}

impl Node {
    fn new(id: String, kind: &'static str, network_type: NetworkType) -> Self {
        Self {
            id, kind, network_type, node_id: None, role: None, available: None, is_bridge: None,
            ext_address: None, rloc16: None, ext_pan_id: None, network_name: None, host_name: None,
            vendor_name: None, model_name: None, last_seen: None, ssid: None, bssid: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Connection {
    pub source: String,
    pub target: String,
    pub network: NetworkType,
    pub strength: Strength,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_to_target: Option<Direction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_to_source: Option<Direction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub via_route_table: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_cost: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Direction {
    pub strength: Strength,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lqi: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rssi: Option<i64>,
}

/// The feature map of NetworkCommissioning says what the node connects over.
pub fn network_type(attributes: &Attributes) -> NetworkType {
    match attributes.get("0/49/65532").and_then(Value::as_u64) {
        Some(features) if features & 2 != 0 => NetworkType::Thread,
        Some(features) if features & 1 != 0 => NetworkType::Wifi,
        Some(features) if features & 4 != 0 => NetworkType::Ethernet,
        _ => NetworkType::Unknown,
    }
}

/// Builds the map. The same input in another order, a neighbor table for one, gives an
/// equal map: that is how [`super::NetworkTopology`] sees whether anything changed.
pub fn build(nodes: &[MatterNodeData], border_routers: &[BorderRouterEntry]) -> Graph {
    let network_names: HashMap<&str, &str> = border_routers.iter()
        .filter_map(|br| Some((br.extended_pan_id_hex.as_deref()?, br.network_name.as_deref()?)))
        .collect();

    let mut graph = Graph::default();
    for data in nodes {
        graph.nodes.push(matter_node(data, &network_names));
    }
    add_thread_links(&mut graph, nodes, border_routers, &network_names);
    add_access_points(&mut graph, nodes);
    graph
}

fn matter_node(data: &MatterNodeData, network_names: &HashMap<&str, &str>) -> Node {
    let attributes = &data.attributes;
    let network = network_type(attributes);
    let mut node = Node {
        node_id: Some(data.node_id),
        available: Some(data.available),
        is_bridge: data.is_bridge.then_some(true),
        ..Node::new(data.node_id.to_string(), "matter", network)
    };
    match network {
        NetworkType::Thread => {
            node.role = attributes.get("0/53/1").and_then(Value::as_u64).and_then(thread_role);
            node.ext_address = ext_address(attributes).map(id_hex);
            node.rloc16 = rloc16(attributes);
            node.ext_pan_id = ext_pan_id(attributes);
            node.network_name = attributes.get("0/53/2").and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .or_else(|| network_names.get(node.ext_pan_id.as_deref()?).copied())
                .map(String::from);
        }
        NetworkType::Wifi => {
            node.role = Some("station");
            node.ssid = ssid(attributes);
            node.bssid = bssid(attributes);
        }
        NetworkType::Ethernet | NetworkType::Unknown => {}
    }
    node
}

fn thread_role(role: u64) -> Option<&'static str> {
    Some(match role {
        1 => "unassigned",
        2 => "sleepy_end_device",
        3 => "end_device",
        4 => "reed",
        5 => "router",
        6 => "leader",
        _ => return None,
    })
}

fn id_hex(id: u64) -> String { format!("{id:016X}") }

fn ext_pan_id(attributes: &Attributes) -> Option<String> {
    attributes.get("0/53/4").and_then(Value::as_u64).map(id_hex)
}

fn rloc16(attributes: &Attributes) -> Option<u64> {
    attributes.get("0/53/64").and_then(Value::as_u64)
}

fn bytes(value: &Value) -> Option<Vec<u8>> { STANDARD.decode(value.as_str()?).ok() }

/// Big-endian. Some devices put a prefix byte in front, hence the *last* eight.
fn u64_from(bytes: &[u8]) -> u64 {
    bytes[bytes.len().saturating_sub(8)..].iter().fold(0, |n, b| (n << 8) | u64::from(*b))
}

/// The hardware address of the Thread interface, or of the first one when none of
/// them says it is Thread.
fn ext_address(attributes: &Attributes) -> Option<u64> {
    const THREAD_INTERFACE: u64 = 4;
    let interfaces = attributes.get("0/51/0")?.as_array()?;
    let interface = interfaces.iter()
        .find(|i| i.get("7").and_then(Value::as_u64) == Some(THREAD_INTERFACE))
        .or(interfaces.first())?;
    Some(u64_from(&bytes(interface.get("4")?)?)).filter(|address| *address != 0)
}

/// Field accessors for the entries of the two tables, whose keys are field ids.
struct Entry<'a>(&'a Value);

impl Entry<'_> {
    fn number(&self, field: &str) -> u64 { self.0.get(field).and_then(Value::as_u64).unwrap_or(0) }
    fn flag(&self, field: &str) -> bool { self.0.get(field).and_then(Value::as_bool).unwrap_or(false) }
    fn signed(&self, field: &str) -> Option<i64> { self.0.get(field).and_then(Value::as_i64) }

    /// Field 0 of both tables. The specification says it is a number; there are
    /// devices that send bytes.
    fn ext_address(&self) -> u64 {
        match self.0.get("0") {
            Some(v @ Value::String(_)) => bytes(v).map_or(0, |b| u64_from(&b)),
            Some(v) => v.as_u64().unwrap_or(0),
            None => 0,
        }
    }
}

fn table<'a>(attributes: &'a Attributes, path: &str) -> Vec<Entry<'a>> {
    attributes.get(path).and_then(Value::as_array).map_or_else(Vec::new, |t| t.iter().map(Entry).collect())
}

struct Neighbor {
    ext_address: u64,
    rloc16: u64,
    lqi: u64,
    rssi: Option<i64>,
    rx_on_when_idle: bool,
}

/// `ThreadNetworkDiagnostics.NeighborTable`.
fn neighbors(attributes: &Attributes) -> Vec<Neighbor> {
    table(attributes, "0/53/7").iter().map(|e| Neighbor {
        ext_address: e.ext_address(),
        rloc16: e.number("2"),
        lqi: e.number("5"),
        rssi: e.signed("6").or_else(|| e.signed("7")),
        rx_on_when_idle: e.flag("10"),
    }).collect()
}

struct Route {
    ext_address: u64,
    rloc16: u64,
    path_cost: u64,
    lqi: u64,
    allocated: bool,
}

/// `ThreadNetworkDiagnostics.RouteTable`, without the routers it has no link to.
fn routes(attributes: &Attributes) -> Vec<Route> {
    table(attributes, "0/53/8").iter().filter(|e| e.flag("9")).map(|e| {
        let (lqi_in, lqi_out) = (e.number("5"), e.number("6"));
        Route {
            ext_address: e.ext_address(),
            rloc16: e.number("1"),
            path_cost: e.number("4"),
            // The rounded average, unless only one direction was measured.
            lqi: if lqi_in > 0 && lqi_out > 0 { (lqi_in + lqi_out).div_ceil(2) } else { lqi_in.max(lqi_out) },
            allocated: e.flag("8"),
        }
    }).collect()
}

/// OpenThread reports 0 to 3, whatever the specification allows.
fn strength_of_lqi(lqi: u64) -> Strength {
    match lqi {
        0 => Strength::None,
        1 => Strength::Weak,
        2 => Strength::Medium,
        _ => Strength::Strong,
    }
}

struct Link {
    direction: Direction,
    path_cost: Option<u64>,
    from_route_table: bool,
}

/// What each of the two ends says about the link: first the one with the lowest id.
type Links = BTreeMap<(String, String), [Option<Link>; 2]>;

/// The first report for a direction counts.
fn add_link(links: &mut Links, from: &str, to: &str, link: Link) {
    if from == to { return; }
    let (pair, end) = if from < to { ((from, to), 0) } else { ((to, from), 1) };
    let ends = links.entry((pair.0.to_string(), pair.1.to_string())).or_default();
    ends[end].get_or_insert(link);
}

fn add_thread_links(
    graph: &mut Graph,
    nodes: &[MatterNodeData],
    border_routers: &[BorderRouterEntry],
    network_names: &HashMap<&str, &str>,
) {
    let thread: Vec<(String, &Attributes)> = nodes.iter()
        .filter(|n| network_type(&n.attributes) == NetworkType::Thread)
        .map(|n| (n.node_id.to_string(), &n.attributes))
        .collect();
    let by_ext_address: HashMap<u64, &str> = thread.iter()
        .filter_map(|(id, a)| Some((ext_address(a)?, id.as_str()))).collect();
    let by_rloc16: HashMap<u64, &str> = thread.iter()
        .filter_map(|(id, a)| Some((rloc16(a)?, id.as_str()))).collect();
    // A node does not always report its address, but the short one does identify it.
    let commissioned = |ext_address: u64, rloc16: u64| {
        by_ext_address.get(&ext_address)
            .or_else(|| by_rloc16.get(&rloc16).filter(|_| rloc16 != 0))
            .copied()
    };

    let mut externals: BTreeMap<u64, Node> = BTreeMap::new();
    for (_, attributes) in &thread {
        let network = ext_pan_id(attributes);
        for neighbor in neighbors(attributes) {
            if commissioned(neighbor.ext_address, neighbor.rloc16).is_some() { continue; }
            let address = id_hex(neighbor.ext_address);
            let node = externals.entry(neighbor.ext_address).or_insert_with(|| {
                match border_routers.iter().find(|br| br.ext_address_hex == address) {
                    Some(br) => border_router_node(br),
                    None => Node {
                        ext_address: Some(address.clone()),
                        ..Node::new(format!("unknown_{address}"), "thread_unknown", NetworkType::Thread)
                    },
                }
            });
            if node.kind == "border_router" { continue; }
            if neighbor.rx_on_when_idle { node.role = Some("router"); }
            if node.ext_pan_id.is_none() { node.ext_pan_id = network.clone(); }
        }
    }
    for node in externals.values_mut().filter(|n| n.kind == "thread_unknown") {
        node.network_name = node.ext_pan_id.as_deref().and_then(|xp| network_names.get(xp)).map(|n| n.to_string());
    }

    let mut links = Links::new();
    for (from, attributes) in &thread {
        let target = |ext_address: u64, rloc16: u64| {
            commissioned(ext_address, rloc16).or_else(|| externals.get(&ext_address).map(|n| n.id.as_str()))
        };
        let routes = routes(attributes);
        for n in neighbors(attributes) {
            let Some(to) = target(n.ext_address, n.rloc16) else { continue };
            add_link(&mut links, from, to, Link {
                direction: Direction { strength: strength_of_lqi(n.lqi), lqi: Some(n.lqi), rssi: n.rssi },
                path_cost: routes.iter().find(|r| r.ext_address == n.ext_address).map(|r| r.path_cost),
                from_route_table: false,
            });
        }
        // Second, because it says less about the link than the neighbor table does.
        for r in routes.iter().filter(|r| r.allocated) {
            let Some(to) = target(r.ext_address, r.rloc16) else { continue };
            add_link(&mut links, from, to, Link {
                direction: Direction { strength: strength_of_lqi(r.lqi), lqi: Some(r.lqi), rssi: None },
                path_cost: Some(r.path_cost),
                from_route_table: true,
            });
        }
    }

    let mut linked = HashSet::new();
    for ((source, target), [there, back]) in links {
        let both = || there.iter().chain(&back);
        let strength = both().map(|l| l.direction.strength).max().unwrap_or(Strength::None);
        if strength == Strength::None { continue; }
        linked.extend([source.clone(), target.clone()]);
        graph.connections.push(Connection {
            source, target, network: NetworkType::Thread, strength,
            via_route_table: both().any(|l| l.from_route_table).then_some(true),
            path_cost: both().find_map(|l| l.path_cost),
            source_to_target: there.map(|l| l.direction),
            target_to_source: back.map(|l| l.direction),
        });
    }
    // A device that is only known from a dead link is most likely long gone.
    graph.nodes.extend(externals.into_values().filter(|n| linked.contains(&n.id)));
}

fn border_router_node(br: &BorderRouterEntry) -> Node {
    let host_name = br.hostname.as_deref().map(|name| {
        let name = name.strip_suffix('.').unwrap_or(name);
        match name.len().checked_sub(".local".len()) {
            Some(end) if name.is_char_boundary(end) && name[end..].eq_ignore_ascii_case(".local") => &name[..end],
            _ => name,
        }
    });
    Node {
        role: Some("router"),
        ext_address: Some(br.ext_address_hex.clone()),
        ext_pan_id: br.extended_pan_id_hex.clone(),
        network_name: br.network_name.clone(),
        host_name: host_name.filter(|n| !n.is_empty()).map(String::from),
        vendor_name: br.vendor_name.clone(),
        model_name: br.model_name.clone(),
        last_seen: Some(br.last_seen),
        ..Node::new(format!("br_{}", br.ext_address_hex), "border_router", NetworkType::Thread)
    }
}

/// The access point of a Wi-Fi node: `WiFiNetworkDiagnostics.BSSID`.
fn bssid(attributes: &Attributes) -> Option<String> {
    let bytes = bytes(attributes.get("0/54/0")?).filter(|b| !b.is_empty())?;
    Some(bytes.iter().map(|b| hex(&[*b])).collect::<Vec<_>>().join(":"))
}

/// The network a Wi-Fi node is on, from the list NetworkCommissioning keeps. A saved
/// network it is not on would be the wrong name.
fn ssid(attributes: &Attributes) -> Option<String> {
    let networks = attributes.get("0/49/1")?.as_array()?;
    let connected = networks.iter().find(|n| n.get("1").and_then(Value::as_bool) == Some(true))?;
    let bytes = bytes(connected.get("0")?).filter(|b| (1..=32).contains(&b.len()))?;
    String::from_utf8(bytes).ok().filter(|s| !s.bytes().any(|b| b.is_ascii_control()))
}

fn strength_of_rssi(rssi: i64) -> Strength {
    match rssi {
        r if r > -70 => Strength::Strong,
        r if r > -85 => Strength::Medium,
        _ => Strength::Weak,
    }
}

/// One node per access point, with a connection from every station on it.
fn add_access_points(graph: &mut Graph, nodes: &[MatterNodeData]) {
    let mut access_points: BTreeMap<String, Node> = BTreeMap::new();
    for data in nodes.iter().filter(|n| network_type(&n.attributes) == NetworkType::Wifi) {
        let Some(bssid) = bssid(&data.attributes) else { continue };
        let id = format!("ap_{}", bssid.replace(':', ""));
        let ap = access_points.entry(id.clone()).or_insert_with(|| Node {
            role: Some("ap"),
            // Clients from before the `bssid` field read it here.
            network_name: Some(bssid.clone()),
            bssid: Some(bssid),
            ..Node::new(id.clone(), "wifi_ap", NetworkType::Wifi)
        });
        if ap.ssid.is_none() { ap.ssid = ssid(&data.attributes); }

        let rssi = data.attributes.get("0/54/4").and_then(Value::as_i64);
        let strength = rssi.map_or(Strength::Unknown, strength_of_rssi);
        graph.connections.push(Connection {
            source: data.node_id.to_string(),
            target: id,
            network: NetworkType::Wifi,
            strength,
            source_to_target: rssi.map(|_| Direction { strength, lqi: None, rssi }),
            target_to_source: None,
            via_route_table: None,
            path_cost: None,
        });
    }
    graph.nodes.extend(access_points.into_values());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::border_routers::Source;
    use serde_json::json;

    const XP: u64 = 0x1122_3344_5566_7788;
    const BR: &str = "1122AABBCC334455";

    fn b64(bytes: &[u8]) -> String { STANDARD.encode(bytes) }

    fn node(node_id: u64, attributes: Value) -> MatterNodeData {
        MatterNodeData {
            node_id, date_commissioned: String::new(), last_interview: String::new(), interview_version: 6,
            available: true, is_bridge: false, attributes: attributes.as_object().unwrap().clone(),
            attribute_subscriptions: vec![], matter_version: None,
            endpoint_parents: Default::default(),
        }
    }

    /// A Thread node whose extended address ends in its node id.
    fn thread(node_id: u64, rloc16: u64, neighbors: Value, routes: Value) -> MatterNodeData {
        node(node_id, json!({
            "0/49/65532": 2, "0/53/1": 5, "0/53/4": XP, "0/53/64": rloc16,
            "0/51/0": [{"4": "", "7": 1}, {"4": b64(&(0xAA00 + node_id).to_be_bytes()), "7": 4}],
            "0/53/7": neighbors, "0/53/8": routes,
        }))
    }

    fn wifi(node_id: u64, ssid: Option<&str>, rssi: Value) -> MatterNodeData {
        let networks = ssid.map(|s| json!([{"0": b64(b"saved"), "1": false}, {"0": b64(s.as_bytes()), "1": true}]));
        node(node_id, json!({
            "0/49/65532": 1, "0/49/1": networks, "0/54/0": b64(&[0x11, 0x22, 0x33, 0x44, 0x55, 0x66]), "0/54/4": rssi,
        }))
    }

    fn border_router() -> BorderRouterEntry {
        BorderRouterEntry {
            ext_address_hex: BR.into(), extended_pan_id_hex: Some(format!("{XP:016X}")),
            network_name: Some("OpenThread".into()), vendor_name: Some("Acme".into()),
            hostname: Some("Kitchen.local.".into()), sources: vec![Source::Meshcop], last_seen: 1000,
            ..Default::default()
        }
    }

    fn neighbor_of_br(lqi: u64) -> Value {
        json!([{"0": b64(&u64::from_str_radix(BR, 16).unwrap().to_be_bytes()), "2": 61440, "5": lqi, "7": -70, "10": true}])
    }

    fn wire(nodes: &[MatterNodeData], brs: &[BorderRouterEntry]) -> Value {
        serde_json::to_value(build(nodes, brs)).unwrap()
    }

    #[test]
    fn a_link_shows_what_both_ends_say_about_it() {
        let one = thread(1, 1024, json!([{"0": 0, "2": 2048, "5": 3, "6": -40}]), json!([]));
        let two = thread(2, 2048, json!([{"0": 0xAA01, "2": 1024, "5": 2, "6": null, "7": -60}]), json!([]));
        let v = wire(&[one, two], &[border_router()]);
        assert_eq!(v["nodes"][0], json!({
            "id": "1", "kind": "matter", "network_type": "thread", "node_id": 1, "role": "router",
            "available": true, "ext_address": "000000000000AA01", "rloc16": 1024,
            "ext_pan_id": "1122334455667788", "network_name": "OpenThread",
        }));
        assert_eq!(v["connections"], json!([{
            "source": "1", "target": "2", "network": "thread", "strength": "strong",
            "source_to_target": {"strength": "strong", "lqi": 3, "rssi": -40},
            "target_to_source": {"strength": "medium", "lqi": 2, "rssi": -60},
        }]));
        assert_eq!(v["nodes"].as_array().unwrap().len(), 2, "the border router has no link, so it is left out");
    }

    #[test]
    fn a_neighbor_that_is_not_ours_is_a_border_router_or_unknown() {
        let nodes = [thread(1, 1024, neighbor_of_br(2), json!([]))];
        let v = wire(&nodes, &[border_router()]);
        assert_eq!(v["nodes"][1], json!({
            "id": format!("br_{BR}"), "kind": "border_router", "network_type": "thread", "role": "router",
            "ext_address": BR, "ext_pan_id": "1122334455667788", "network_name": "OpenThread",
            "host_name": "Kitchen", "vendor_name": "Acme", "last_seen": 1000,
        }));
        assert_eq!(v["connections"][0]["target"], format!("br_{BR}"));

        let elsewhere = BorderRouterEntry { ext_address_hex: "00".into(), ..border_router() };
        let v = wire(&nodes, &[elsewhere]);
        assert_eq!(v["nodes"][1], json!({
            "id": format!("unknown_{BR}"), "kind": "thread_unknown", "network_type": "thread", "role": "router",
            "ext_address": BR, "ext_pan_id": "1122334455667788", "network_name": "OpenThread",
        }));
    }

    #[test]
    fn dead_links_are_left_out_with_the_strangers_behind_them() {
        let v = wire(&[thread(1, 1024, neighbor_of_br(0), json!([]))], &[border_router()]);
        assert_eq!(v["connections"], json!([]));
        assert_eq!(v["nodes"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn the_route_table_fills_in_the_missing_direction() {
        let one = thread(1, 1024, json!([{"0": 0xAA02, "2": 2048, "5": 1, "6": -80}]), json!([]));
        let two = thread(2, 2048, json!([]), json!([
            {"0": 0xAA01, "1": 1024, "4": 1, "5": 3, "6": 2, "8": true, "9": true},
            {"0": 0xAA01, "1": 1024, "4": 9, "5": 3, "6": 3, "8": true, "9": false},
        ]));
        let v = wire(&[one, two], &[]);
        assert_eq!(v["connections"], json!([{
            "source": "1", "target": "2", "network": "thread", "strength": "strong",
            "source_to_target": {"strength": "weak", "lqi": 1, "rssi": -80},
            "target_to_source": {"strength": "strong", "lqi": 3},
            "via_route_table": true, "path_cost": 1,
        }]));
    }

    #[test]
    fn stations_share_the_node_of_their_access_point() {
        let v = wire(&[wifi(5, None, json!(-55)), wifi(6, Some("Home"), json!(-90)), wifi(7, Some("Home"), json!(null))], &[]);
        assert_eq!(v["nodes"][0], json!({
            "id": "5", "kind": "matter", "network_type": "wifi", "node_id": 5, "role": "station",
            "available": true, "bssid": "11:22:33:44:55:66",
        }));
        assert_eq!(v["nodes"][1]["ssid"], "Home");
        assert_eq!(v["nodes"][3], json!({
            "id": "ap_112233445566", "kind": "wifi_ap", "network_type": "wifi", "role": "ap",
            "network_name": "11:22:33:44:55:66", "ssid": "Home", "bssid": "11:22:33:44:55:66",
        }));
        assert_eq!(v["connections"], json!([
            {"source": "5", "target": "ap_112233445566", "network": "wifi", "strength": "strong",
             "source_to_target": {"strength": "strong", "rssi": -55}},
            {"source": "6", "target": "ap_112233445566", "network": "wifi", "strength": "weak",
             "source_to_target": {"strength": "weak", "rssi": -90}},
            {"source": "7", "target": "ap_112233445566", "network": "wifi", "strength": "unknown"},
        ]));
    }

    #[test]
    fn other_nodes_stand_on_their_own() {
        let mut ethernet = node(1, json!({"0/49/65532": 4}));
        ethernet.is_bridge = true;
        ethernet.available = false;
        let v = wire(&[ethernet, node(2, json!({}))], &[]);
        assert_eq!(v, json!({"connections": [], "nodes": [
            {"id": "1", "kind": "matter", "network_type": "ethernet", "node_id": 1, "available": false, "is_bridge": true},
            {"id": "2", "kind": "matter", "network_type": "unknown", "node_id": 2, "available": true},
        ]}));
    }

    #[test]
    fn unusable_attributes_do_no_harm() {
        let odd = node(1, json!({
            "0/49/65532": 2, "0/51/0": [{"4": "%%%"}], "0/53/1": 77, "0/53/4": null, "0/53/7": [5, {}], "0/53/8": "x",
        }));
        let binary_ssid = node(2, json!({
            "0/49/65532": 1, "0/49/1": [{"0": b64(&[1, 2, 3]), "1": true}], "0/54/0": null,
        }));
        let v = wire(&[odd, binary_ssid], &[]);
        assert_eq!(v["connections"], json!([]));
        assert_eq!(v["nodes"][0], json!({
            "id": "1", "kind": "matter", "network_type": "thread", "node_id": 1, "available": true}));
        assert_eq!(v["nodes"][1].get("ssid"), None);
    }
}
