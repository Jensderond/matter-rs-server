//! Test nodes: the nodes of a diagnostics dump, to look at someone else's device
//! without having it.
//!
//! They exist in memory only and are kept apart from the registry, so that nothing
//! that talks to devices can ever pick one up. The commands below answer for them,
//! with the canned results of matterjs-server's `TestNodeCommandHandler`. Any other
//! command does not find the node in the registry and says that it does not exist.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::Mutex;

use matter_rs_wire::envelope::{CommandMessage, EventMessage};
use matter_rs_wire::error::ServerErrorCode;
use matter_rs_wire::node::MatterNodeData;
use serde_json::{json, Map, Value};

use crate::api::CommandError;
use crate::commands::interaction::{is_well_formed, parse_attribute_path};
use crate::commands::raw_interaction::batched_commands;
use crate::commands::{err, invalid, narrow, require_str, require_u64};
use crate::lock::lock;
use crate::real::MatterController;

/// The "Temporary Local" node ids of the Matter specification (Core, 2.5.5), which no
/// commissioned node can have.
const TEST_NODE_IDS: RangeInclusive<u64> = 0xFFFF_FFFE_0000_0000..=0xFFFF_FFFE_FFFF_FFFF;

/// What is taken over from a dump, as it is there.
const NODE_FIELDS: [&str; 7] = [
    "date_commissioned", "last_interview", "interview_version", "available", "is_bridge",
    "attributes", "endpoint_parents",
];

/// By node id, in the shape clients get them.
#[derive(Default)]
pub struct TestNodes(Mutex<BTreeMap<u64, Value>>);

impl TestNodes {
    pub fn len(&self) -> usize { lock(&self.0).len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    pub fn all(&self, only_available: bool) -> Vec<Value> {
        lock(&self.0).values().filter(|n| !only_available || n["available"] == true).cloned().collect()
    }

    /// The part of the nodes that the network map is made from.
    pub fn for_the_map(&self) -> Vec<MatterNodeData> {
        lock(&self.0).iter().map(|(node_id, node)| MatterNodeData {
            node_id: *node_id,
            date_commissioned: String::new(),
            last_interview: String::new(),
            interview_version: 0,
            available: node["available"] == true,
            is_bridge: node["is_bridge"] == true,
            attributes: node["attributes"].as_object().cloned().unwrap_or_default(),
            attribute_subscriptions: vec![],
            matter_version: None,
            endpoint_parents: Default::default(),
        }).collect()
    }

    /// Adds the nodes under new ids, and returns them.
    fn add(&self, dumped: Vec<Map<String, Value>>) -> Vec<Value> {
        let mut nodes = lock(&self.0);
        let first = nodes.last_key_value().map_or(*TEST_NODE_IDS.start(), |(id, _)| id + 1);
        (first..).zip(dumped).map(|(node_id, mut dump)| {
            let mut node = Map::from_iter([
                ("node_id".to_string(), json!(node_id)), ("attribute_subscriptions".to_string(), json!([])),
            ]);
            for field in NODE_FIELDS {
                match dump.remove(field) {
                    // Python clients write null for "not sent by the server".
                    None => {}
                    Some(Value::Null) if field == "endpoint_parents" => {}
                    Some(value) => { node.insert(field.to_string(), value); }
                }
            }
            nodes.insert(node_id, Value::Object(node.clone()));
            Value::Object(node)
        }).collect()
    }
}

/// `import_test_node`. The nodes arrive as `node_added` events; the result is null.
pub fn import(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let dumped = parse_dump(require_str(args, "dump")?)?;
    for node in c.test_nodes.add(dumped) {
        tracing::info!("Imported test node {}", node["node_id"]);
        send(c, "node_added", node);
    }
    Ok(Value::Null)
}

/// The nodes in a dump: `data.node` in Home Assistant's download for a device, and
/// `data.server.nodes` (or `data.nodes`) in the one for the integration.
fn parse_dump(dump: &str) -> Result<Vec<Map<String, Value>>, CommandError> {
    // Not InvalidArguments: matterjs-server lets the parser's own error through.
    let unusable = |msg: String| err(ServerErrorCode::UnknownError, msg);
    let mut dump: Value = serde_json::from_str(dump).map_err(|e| unusable(e.to_string()))?;
    let mut take = |pointer: &str| dump.pointer_mut(pointer).map(Value::take).filter(|v| !v.is_null());
    let nodes = if let Some(node) = take("/data/node") {
        vec![node]
    } else {
        match take("/data/server/nodes").or_else(|| take("/data/nodes")) {
            Some(Value::Array(nodes)) => nodes,
            Some(Value::Object(nodes)) => {
                // Keyed by node id: in numeric order, as JavaScript has them.
                let mut nodes: Vec<_> = nodes.into_iter().collect();
                nodes.sort_by_key(|(id, _)| id.parse::<u64>().unwrap_or(u64::MAX));
                nodes.into_iter().map(|(_, node)| node).collect()
            }
            _ => return Err(invalid("Invalid dump format: cannot find node data")),
        }
    };
    nodes.into_iter().map(|node| match node {
        Value::Object(node) if node.get("attributes").is_some_and(Value::is_object) => Ok(node),
        _ => Err(unusable("Invalid dump format: a node has no attributes".into())),
    }).collect()
}

/// The answer to a command for a test node, or `None` when it is for the regular
/// handlers: not about a test node, or not something a test node can do.
pub fn handle_command(c: &MatterController, cmd: &CommandMessage) -> Option<Result<Value, CommandError>> {
    let args = &cmd.args;
    let node_id = args.get("node_id")?.as_u64().filter(|id| TEST_NODE_IDS.contains(id))?;
    Some(match cmd.command.as_str() {
        "get_node" => existing(c, node_id, |node| node.clone()),
        "read_attribute" => read_attribute(c, node_id, args),
        "interview_node" => existing(c, node_id, |node| {
            let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3f000").to_string();
            node["last_interview"] = json!(now);
            node.clone()
        }).map(|node| { send(c, "node_updated", node); Value::Null }),
        "remove_node" => match lock(&c.test_nodes.0).remove(&node_id) {
            Some(_) => { send(c, "node_removed", json!(node_id)); Ok(Value::Null) }
            None => Err(not_exists(node_id)),
        },
        // matterjs-server answers the rest without looking whether the node exists.
        "write_attribute" | "write_atomic_attribute" => write_attribute(&cmd.command, args),
        "device_command" => device_command(args),
        "batched_device_commands" => batched_commands(args)
            .map(|commands| commands.iter().map(|_| json!({"status": 0})).collect()),
        "read" => Err(invalid("read and subscribe are not supported for test nodes")),
        "get_node_ip_addresses" => Ok(json!(["0.0.0.0", "0000:1111:2222:3333:4444"])),
        "ping_node" => Ok(json!({"0.0.0.0": true, "0000:1111:2222:3333:4444": true})),
        "get_icd_state" | "register_icd" | "unregister_icd" | "resync_icd" =>
            Err(invalid("ICD commands are not supported for test nodes")),
        _ => return None,
    })
}

fn existing<R>(c: &MatterController, node_id: u64, f: impl FnOnce(&mut Value) -> R) -> Result<R, CommandError> {
    lock(&c.test_nodes.0).get_mut(&node_id).map(f).ok_or_else(|| not_exists(node_id))
}

fn not_exists(node_id: u64) -> CommandError {
    err(ServerErrorCode::NodeNotExists, format!("Node {node_id} does not exist"))
}

fn send(c: &MatterController, event: &str, data: Value) {
    let _ = c.events.send(EventMessage { event: event.into(), data });
}

/// Reads the dump. A path that is not in it is left out of the result, which is an
/// error only if nothing but wildcards was asked for.
fn read_attribute(c: &MatterController, node_id: u64, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let paths: Vec<&str> = match args.get("attribute_path") {
        Some(Value::String(path)) => vec![path],
        Some(Value::Array(paths)) => paths.iter().map(Value::as_str).collect::<Option<_>>()
            .ok_or_else(|| invalid("attribute_path entries must be strings"))?,
        _ => return Err(invalid("attribute_path must be a string or list of strings")),
    };
    let node = existing(c, node_id, |node| node.clone())?;
    let mut result = Map::new();
    for path in &paths {
        let wanted = parse_attribute_path(path)?;
        if !path.contains('*') {
            if let Some(value) = node["attributes"].get(path) { result.insert(path.to_string(), value.clone()); }
            continue;
        }
        for (path, value) in node["attributes"].as_object().into_iter().flatten() {
            let Ok(p) = parse_attribute_path(path) else { continue };
            if wanted.endpoint.is_none_or(|e| p.endpoint == Some(e))
                && wanted.cluster.is_none_or(|c| p.cluster == Some(c))
                && wanted.attribute.is_none_or(|a| p.attribute == Some(a))
            {
                result.insert(path.clone(), value.clone());
            }
        }
    }
    if result.is_empty() && paths.iter().all(|p| p.contains('*')) {
        return Err(err(ServerErrorCode::SdkStackError, "Failed to read attribute: no values returned"));
    }
    Ok(Value::Object(result))
}

/// Reports success; the node keeps its value.
fn write_attribute(command: &str, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let path = require_str(args, "attribute_path")?;
    if !is_well_formed(path, 3) {
        return Err(invalid(format!("{command} needs attribute_path as endpoint/cluster/attribute")));
    }
    let path = parse_attribute_path(path)?;
    let (Some(cluster), Some(attribute)) = (path.cluster, path.attribute) else {
        return Err(invalid(format!("{command} supports a wildcard only for the endpoint in attribute_path")));
    };
    let endpoint = path.endpoint
        .ok_or_else(|| invalid(format!("{command} to a test node needs a specific endpoint")))?;
    Ok(json!([{
        "Path": { "EndpointId": endpoint, "ClusterId": cluster, "AttributeId": attribute },
        "Status": 0
    }]))
}

/// Reports success, for any command name and payload.
fn device_command(args: &Map<String, Value>) -> Result<Value, CommandError> {
    narrow::<u16>(require_u64(args, "endpoint_id")?, "endpoint_id")?;
    narrow::<u32>(require_u64(args, "cluster_id")?, "cluster_id")?;
    require_str(args, "command_name")?;
    Ok(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::real::test_rig::*;

    const FIRST: u64 = 0xFFFF_FFFE_0000_0000;

    /// What Home Assistant downloads as diagnostics of an Eve plug: the node is
    /// `eve_energy_plug.json` from the tests of its Matter integration (Apache-2.0),
    /// redacted and wrapped the way the integration does it.
    const HA_DEVICE_DUMP: &str = include_str!("../tests/fixtures/ha-device-diagnostics.json");

    async fn import(r: &Rig, dump: &str) -> Result<Value, CommandError> {
        call(r, "import_test_node", json!({"dump": dump})).await
    }

    fn light(name: &str) -> Value {
        json!({"node_id": 1, "date_commissioned": "d", "last_interview": "i", "interview_version": 6,
               "available": true, "is_bridge": false, "attributes": {"0/40/3": name, "1/6/0": true, "2/6/0": false},
               "attribute_subscriptions": [[1, 6, 0]], "matter_version": "1.4.0"})
    }

    #[tokio::test]
    async fn imports_a_home_assistant_device_dump() {
        let r = rig_with_nodes(vec![node_record(5)]);
        let mut events = r.ctrl.events.subscribe();
        assert_eq!(import(&r, HA_DEVICE_DUMP).await.unwrap(), Value::Null);

        let added = events.try_recv().unwrap();
        assert_eq!((&*added.event, &added.data["node_id"]), ("node_added", &json!(FIRST)));
        let dump: Value = serde_json::from_str(HA_DEVICE_DUMP).unwrap();
        assert_eq!(added.data["attributes"], dump["data"]["node"]["attributes"]);
        assert_eq!(added.data["attribute_subscriptions"], json!([]));
        assert!(added.data.get("matter_version").is_none() && added.data.get("endpoint_parents").is_none());

        assert_eq!(call(&r, "get_node", json!({"node_id": FIRST})).await.unwrap(), added.data);
        for command in ["get_nodes", "start_listening"] {
            let nodes = call(&r, command, json!({})).await.unwrap();
            assert_eq!((nodes.as_array().unwrap().len(), &nodes[1]), (2, &added.data));
        }
        assert_eq!(call(&r, "diagnostics", json!({})).await.unwrap()["nodes"][1], added.data);
        assert_eq!(crate::api::Controller::node_count(&*r.ctrl), 2);
    }

    #[tokio::test]
    async fn imports_every_node_of_a_server_dump_in_order() {
        let r = rig();
        let nodes = json!({"10": light("ten"), "9": light("nine")});
        import(&r, &json!({"data": {"server": {"nodes": nodes}}}).to_string()).await.unwrap();
        let mut offline = light("last");
        offline["available"] = json!(false);
        offline["endpoint_parents"] = json!({"1": 0});
        import(&r, &json!({"data": {"nodes": [offline]}}).to_string()).await.unwrap();

        let all = call(&r, "get_nodes", json!({})).await.unwrap();
        let seen: Vec<_> = all.as_array().unwrap().iter()
            .map(|n| (n["node_id"].as_u64().unwrap() - FIRST, n["attributes"]["0/40/3"].as_str().unwrap())).collect();
        assert_eq!(seen, [(0, "nine"), (1, "ten"), (2, "last")]);
        assert_eq!(all[2]["endpoint_parents"], json!({"1": 0}));
        let available = call(&r, "get_nodes", json!({"only_available": true})).await.unwrap();
        assert_eq!(available.as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn unusable_dumps_import_nothing() {
        let r = rig();
        let code = |r: Result<Value, CommandError>| r.unwrap_err().code.code();
        assert_eq!(code(import(&r, "not json").await), 0);
        let e = import(&r, r#"{"data": {"server": {}}}"#).await.unwrap_err();
        assert_eq!((e.code.code(), &*e.details), (8, "Invalid dump format: cannot find node data"));
        assert_eq!(code(import(&r, "[]").await), 8);
        let half = json!({"data": {"nodes": [light("fine"), {"node_id": 2}]}}).to_string();
        assert_eq!(code(import(&r, &half).await), 0);
        assert_eq!(code(call(&r, "import_test_node", json!({})).await), 8);
        assert!(r.ctrl.test_nodes.is_empty());
    }

    #[tokio::test]
    async fn commands_answer_without_a_device() {
        let r = rig();
        let mut dump = light("lamp");
        dump["attributes"]["1/1029/0"] = json!(u64::MAX);
        import(&r, &json!({"data": {"node": dump}}).to_string()).await.unwrap();
        let mut events = r.ctrl.events.subscribe();
        let on = |extra: Value| { let mut a = json!({"node_id": FIRST}); a.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone()); a };

        let read = |path: Value| call(&r, "read_attribute", on(json!({"attribute_path": path})));
        assert_eq!(read(json!("1/1029/0")).await.unwrap(), json!({"1/1029/0": u64::MAX}));
        assert_eq!(read(json!(["*/6/0", "0/40/3"])).await.unwrap(), json!({"1/6/0": true, "2/6/0": false, "0/40/3": "lamp"}));
        assert_eq!(read(json!("9/9/9")).await.unwrap(), json!({}));
        assert_eq!(read(json!("*/9/9")).await.unwrap_err().code.code(), 7);

        let write = |path: &str| call(&r, "write_attribute", on(json!({"attribute_path": path, "value": false})));
        assert_eq!(write("1/6/0").await.unwrap(),
                   json!([{"Path": {"EndpointId": 1, "ClusterId": 6, "AttributeId": 0}, "Status": 0}]));
        assert_eq!(read(json!("1/6/0")).await.unwrap(), json!({"1/6/0": true}));
        assert_eq!(write("*/6/0").await.unwrap_err().details, "write_attribute to a test node needs a specific endpoint");
        assert_eq!(write("1/6/*").await.unwrap_err().code.code(), 8);
        assert_eq!(write("l/6/0").await.unwrap_err().code.code(), 8);
        let atomic = on(json!({"attribute_path": "1/513/80", "value": [], "skip_data_version_check": true}));
        assert_eq!(call(&r, "write_atomic_attribute", atomic).await.unwrap()[0]["Status"], 0);
        assert_eq!(call(&r, "read", on(json!({"attribute_paths": ["1/6/0"]}))).await.unwrap_err().details,
                   "read and subscribe are not supported for test nodes");
        let toggle = json!({"endpoint_id": 1, "cluster_id": 6, "command_name": "toggle"});
        assert_eq!(call(&r, "batched_device_commands", on(json!({"commands": [toggle, toggle]}))).await.unwrap(),
                   json!([{"status": 0}, {"status": 0}]));

        let toggle = on(json!({"endpoint_id": 1, "cluster_id": 6, "command_name": "toggle", "payload": {}}));
        assert_eq!(call(&r, "device_command", toggle).await.unwrap(), Value::Null);
        assert_eq!(call(&r, "ping_node", on(json!({}))).await.unwrap()["0.0.0.0"], true);
        assert_eq!(call(&r, "get_node_ip_addresses", on(json!({}))).await.unwrap()[1], "0000:1111:2222:3333:4444");
        assert_eq!(call(&r, "get_icd_state", on(json!({}))).await.unwrap_err().details,
                   "ICD commands are not supported for test nodes");
        for command in ["open_commissioning_window", "get_matter_fabrics"] {
            let e = call(&r, command, on(json!({}))).await.unwrap_err();
            assert_eq!(e.details, format!("Node {FIRST} does not exist"), "{command}");
        }
        assert!(events.try_recv().is_err());

        let map = call(&r, "get_network_topology", json!({})).await.unwrap();
        assert_eq!((&map["nodes"][0]["node_id"], &map["nodes"][0]["available"]), (&json!(FIRST), &json!(true)));

        assert_eq!(call(&r, "interview_node", on(json!({}))).await.unwrap(), Value::Null);
        let updated = events.try_recv().unwrap();
        assert_eq!(updated.event, "node_updated");
        assert_ne!(updated.data["last_interview"], "i");

        assert_eq!(call(&r, "remove_node", on(json!({}))).await.unwrap(), Value::Null);
        let removed = events.try_recv().unwrap();
        assert_eq!((&*removed.event, removed.data), ("node_removed", json!(FIRST)));
        for command in ["get_node", "remove_node", "interview_node"] {
            assert_eq!(call(&r, command, on(json!({}))).await.unwrap_err().code.code(), 5, "{command}");
        }
        assert!(r.stack.calls().is_empty(), "a test node reached the stack: {:?}", r.stack.calls());
    }
}
