//! `read` and `batched_device_commands`: one Matter request, described by the client
//! part by part. The checks and their messages are those of matterjs-server.

use serde_json::{json, Map, Value};

use matter_rs_wire::error::ServerErrorCode;

use crate::api::CommandError;
use crate::commands::interaction::{
    check_interaction_timeout, is_well_formed, parse_attribute_path, timed_request_timeout,
};
use crate::commands::{device_err, invalid, require_u64};
use crate::interactions::{BatchRequest, BatchedCommand, DataVersionFilter, EventPathSpec, ReadRequest};
use crate::node_manager::build_node_event;
use crate::real::MatterController;
use crate::stack_api::{AttributePathSpec, DeviceStatus};

/// BasicInformation.MaxPathsPerInvoke.
const MAX_PATHS_PER_INVOKE: &str = "0/40/22";

/// Its commands carry a session only the server knows the state of.
const WEBRTC_TRANSPORT_PROVIDER: u64 = 0x0553;

pub async fn read(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    let report = c.stack.read(read_request(node_id, args)?).await
        .map_err(|e| device_err(ServerErrorCode::SdkStackError, e))?;

    let events: Vec<_> = report.events.into_iter().map(|e| build_node_event(node_id, e)).collect();
    let mut out = json!({
        "attributes": report.attributes.into_iter().collect::<Map<_, _>>(),
        "events": events,
    });
    for (key, statuses) in [("attribute_status", report.attribute_status), ("event_status", report.event_status)] {
        if !statuses.is_empty() {
            out[key] = statuses.into_iter().map(|(path, s)| (path, status_json(s))).collect();
        }
    }
    if !report.data_versions.is_empty() {
        out["data_versions"] = report.data_versions.into_iter().map(|(path, v)| (path, json!(v))).collect();
    }
    Ok(out)
}

fn status_json(status: DeviceStatus) -> Value {
    let mut out = json!({ "status": status.status });
    if let Some(cluster_status) = status.cluster_status { out["cluster_status"] = json!(cluster_status); }
    out
}

fn read_request(node_id: u64, args: &Map<String, Value>) -> Result<ReadRequest, CommandError> {
    // First the shape of every argument, then the values in it, then whether they go
    // together: which mistake is reported first is part of the contract too.
    let attribute_paths = list(args, "attribute_paths")?.iter()
        .map(|path| path_text(Some(path), "attribute_paths", 3)).collect::<Result<Vec<_>, _>>()?;
    let event_paths = list(args, "event_paths")?.iter()
        .map(|e| path_text(entry(e, "event_paths")?.get("path"), "event_paths", 3))
        .collect::<Result<Vec<_>, _>>()?;
    let event_min = present(args, "event_min");
    let bad_event_min = || invalid("event_min must be an event number, an integer from 0 to 2^64-1");
    if event_min.is_some_and(|v| !v.is_number()) { return Err(bad_event_min()); }
    let fabric_filtered = match present(args, "fabric_filtered") {
        None => true,
        Some(v) => v.as_bool().ok_or_else(|| invalid("fabric_filtered must be true or false"))?,
    };
    let bad_version = || invalid("data_version must be an integer from 0 to 2^32-1");
    let versions = list(args, "data_version_filters")?.iter().map(|e| {
        let e = entry(e, "data_version_filters")?;
        let path = path_text(e.get("path"), "data_version_filters", 2)?;
        let version = e.get("data_version").filter(|v| v.is_number()).ok_or_else(bad_version)?;
        Ok((path, version))
    }).collect::<Result<Vec<_>, CommandError>>()?;

    let attributes = attribute_paths.into_iter()
        .map(|path| parse_path(path, "attribute_paths", 3)).collect::<Result<Vec<_>, _>>()?;
    let events = event_paths.into_iter().map(|path| {
        // An event path has the same three parts.
        let AttributePathSpec { endpoint, cluster, attribute: event } = parse_path(path, "event_paths", 3)?;
        Ok(EventPathSpec { endpoint, cluster, event })
    }).collect::<Result<Vec<_>, CommandError>>()?;
    let data_version_filters = versions.into_iter().map(|(path, version)| {
        let AttributePathSpec { endpoint: Some(endpoint), cluster: Some(cluster), .. } =
            parse_path(path, "data_version_filters", 2)?
        else {
            return Err(invalid(format!("Data version filter path \"{path}\" must name an endpoint and a cluster")));
        };
        let data_version = version.as_u64().and_then(|v| u32::try_from(v).ok()).ok_or_else(bad_version)?;
        Ok(DataVersionFilter { endpoint, cluster, data_version })
    }).collect::<Result<Vec<_>, _>>()?;
    let event_min = event_min.map(|v| v.as_u64().ok_or_else(bad_event_min)).transpose()?;

    if attributes.is_empty() && events.is_empty() {
        return Err(invalid("At least one attribute or event path is required"));
    }
    if event_min.is_some() && events.is_empty() {
        return Err(invalid("event_min requires event_paths"));
    }
    if !data_version_filters.is_empty() && attributes.is_empty() {
        return Err(invalid("data_version_filters requires attribute_paths"));
    }
    Ok(ReadRequest { node_id, attributes, events, event_min, fabric_filtered, data_version_filters })
}

/// The argument, unless it is left out or null.
fn present<'a>(args: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    args.get(key).filter(|v| !v.is_null())
}

fn list<'a>(args: &'a Map<String, Value>, field: &str) -> Result<&'a [Value], CommandError> {
    match present(args, field) {
        None => Ok(&[]),
        Some(v) => v.as_array().map(Vec::as_slice).ok_or_else(|| invalid(format!("{field} must be a list"))),
    }
}

fn entry<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, CommandError> {
    value.as_object().ok_or_else(|| invalid(format!("Each entry of {field} must be an object with a path")))
}

fn malformed(path: &Value, field: &str, parts: usize) -> CommandError {
    invalid(format!(
        "Malformed {field} path {path}: expected {parts} parts separated by \"/\", each a number or \"*\""))
}

fn path_text<'a>(path: Option<&'a Value>, field: &str, parts: usize) -> Result<&'a str, CommandError> {
    let path = path.unwrap_or(&Value::Null);
    path.as_str().ok_or_else(|| malformed(path, field, parts))
}

/// `parts` is 3, or 2 for the path of a cluster, whose attribute is then a wildcard.
fn parse_path(path: &str, field: &str, parts: usize) -> Result<AttributePathSpec, CommandError> {
    if !is_well_formed(path, parts) { return Err(malformed(&json!(path), field, parts)); }
    if parts == 2 { parse_attribute_path(&format!("{path}/*")) } else { parse_attribute_path(path) }
}

pub async fn batched_device_commands(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    let commands = batched_commands(args)?;
    let timed_ms = timed_request_timeout(args)?;
    check_interaction_timeout(args)?;

    let max = c.registry
        .with_entry(node_id, |e| e.record.attributes.get(MAX_PATHS_PER_INVOKE).and_then(Value::as_u64))
        .flatten().unwrap_or(1);
    if commands.len() as u64 > max {
        return Err(invalid(format!(
            "batched_device_commands has {} commands, but node {node_id} accepts at most {max} per invoke \
             (its MaxPathsPerInvoke, 1 when it reports none)", commands.len())));
    }

    let results = c.stack.invoke_batch(BatchRequest { node_id, commands, timed_ms }).await
        .map_err(|e| device_err(ServerErrorCode::SdkStackError, e))?;
    Ok(results.into_iter().map(|r| {
        let mut out = status_json(r.status);
        if let Some(response) = r.response { out["response"] = response; }
        out
    }).collect())
}

pub fn batched_commands(args: &Map<String, Value>) -> Result<Vec<BatchedCommand>, CommandError> {
    args.get("commands").and_then(Value::as_array).filter(|c| !c.is_empty())
        .ok_or_else(|| invalid("batched_device_commands requires a non-empty commands list"))?
        .iter().enumerate().map(|(i, command)| batched_command(i, command))
        .collect()
}

fn batched_command(i: usize, command: &Value) -> Result<BatchedCommand, CommandError> {
    let command = command.as_object()
        .ok_or_else(|| invalid(format!("batched_device_commands command {i} must be an object")))?;
    let id = |key: &str, max: u64| command.get(key).and_then(Value::as_u64).filter(|id| *id <= max);
    let (Some(endpoint), Some(cluster), Some(command_name)) = (
        id("endpoint_id", 0xfffe), id("cluster_id", 0xffff_ffff), command.get("command_name").and_then(Value::as_str),
    ) else {
        return Err(invalid(format!(
            "batched_device_commands command {i} needs endpoint_id, cluster_id and command_name")));
    };
    if cluster == WEBRTC_TRANSPORT_PROVIDER {
        return Err(invalid(format!(
            "batched_device_commands command {i}: send WebRTC Transport Provider commands with \
             device_command or send_webrtc_provider_command")));
    }
    Ok(BatchedCommand {
        endpoint: endpoint as u16,
        cluster: cluster as u32,
        command_name: command_name.to_string(),
        payload: command.get("payload").cloned().unwrap_or_else(|| json!({})),
    })
}

#[cfg(test)]
mod tests {
    use crate::interactions::{CommandResult, ReadReport};
    use crate::real::test_rig::*;
    use crate::stack_api::{DeviceStatus, NodeEventData};
    use serde_json::json;

    fn status(status: u8, cluster_status: Option<u8>) -> DeviceStatus { DeviceStatus { status, cluster_status } }

    #[tokio::test]
    async fn read_returns_values_events_statuses_and_versions() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.report_response.lock().unwrap() = Some(Ok(ReadReport {
            attributes: vec![("1/6/0".into(), json!(true))],
            events: vec![NodeEventData { endpoint_id: 0, cluster_id: 40, event_id: 0, event_number: 7,
                priority: 2, timestamp: 9, timestamp_type: 1, data: json!({"softwareVersion": 1}) }],
            attribute_status: vec![("9/6/0".into(), status(127, None))],
            event_status: vec![("*/40/9".into(), status(1, Some(3)))],
            data_versions: vec![("1/6".into(), 77)],
        }));
        let v = call(&r, "read", json!({
            "node_id": 5, "attribute_paths": ["1/6/*", "9/6/0"], "event_paths": [{"path": "*/40/*"}],
            "event_min": 6, "data_version_filters": [{"path": "0/29", "data_version": 4294967295u32}],
        })).await.unwrap();
        assert_eq!(v, json!({
            "attributes": {"1/6/0": true},
            "events": [{"node_id": 5, "endpoint_id": 0, "cluster_id": 40, "event_id": 0, "event_number": 7,
                "priority": 2, "timestamp": 9, "timestamp_type": 1, "data": {"softwareVersion": 1}}],
            "attribute_status": {"9/6/0": {"status": 127}},
            "event_status": {"*/40/9": {"status": 1, "cluster_status": 3}},
            "data_versions": {"1/6": 77},
        }));
        let sent = r.stack.calls().into_iter().find(|c| c.starts_with("ReadRequest")).unwrap();
        for part in ["attribute: None", "event_min: Some(6)", "fabric_filtered: true", "data_version: 4294967295"] {
            assert!(sent.contains(part), "{part} in {sent}");
        }

        // What there is nothing of is left out, but for the two main parts.
        *r.stack.report_response.lock().unwrap() = Some(Ok(ReadReport::default()));
        let v = call(&r, "read", json!({"node_id": 5, "attribute_paths": ["1/6/0"]})).await.unwrap();
        assert_eq!(v, json!({"attributes": {}, "events": []}));
    }

    #[tokio::test]
    async fn read_refuses_what_makes_no_request() {
        let r = rig_with_nodes(vec![node_record(5)]);
        let path = "expected 3 parts separated by \"/\", each a number or \"*\"";
        for (args, details) in [
            (json!({}), "At least one attribute or event path is required".to_string()),
            (json!({"attribute_paths": "1/6/0"}), "attribute_paths must be a list".into()),
            (json!({"attribute_paths": ["1/6"]}), format!("Malformed attribute_paths path \"1/6\": {path}")),
            (json!({"attribute_paths": [7]}), format!("Malformed attribute_paths path 7: {path}")),
            (json!({"event_paths": ["0/40/0"]}), "Each entry of event_paths must be an object with a path".into()),
            (json!({"event_paths": [{"path": "0/x/0"}]}), format!("Malformed event_paths path \"0/x/0\": {path}")),
            (json!({"attribute_paths": ["1/6/0"], "fabric_filtered": 1}), "fabric_filtered must be true or false".into()),
            (json!({"attribute_paths": ["1/6/0"], "event_min": 1}), "event_min requires event_paths".into()),
            (json!({"event_paths": [{"path": "0/40/0"}], "event_min": -1}),
                "event_min must be an event number, an integer from 0 to 2^64-1".into()),
            (json!({"event_paths": [{"path": "0/40/0"}], "data_version_filters": [{"path": "0/40", "data_version": 1}]}),
                "data_version_filters requires attribute_paths".into()),
            (json!({"attribute_paths": ["1/6/0"], "data_version_filters": [{"path": "*/6", "data_version": 1}]}),
                "Data version filter path \"*/6\" must name an endpoint and a cluster".into()),
            (json!({"attribute_paths": ["1/6/0"], "data_version_filters": [{"path": "1/6", "data_version": 4294967296u64}]}),
                "data_version must be an integer from 0 to 2^32-1".into()),
        ] {
            let mut full = args.clone();
            full["node_id"] = json!(5);
            let e = call(&r, "read", full).await.unwrap_err();
            assert_eq!((e.code.code(), e.details), (8, details), "{args}");
        }
        assert!(!r.stack.calls().iter().any(|c| c.starts_with("ReadRequest")));
    }

    #[tokio::test]
    async fn a_batch_answers_per_command() {
        let mut node = node_record(5);
        node.attributes.insert("0/40/22".into(), json!(2));
        let r = rig_with_nodes(vec![node]);
        r.stack.batch_responses.lock().unwrap().push_back(Ok(vec![
            CommandResult { status: status(0, None), response: Some(json!({"status": 0})) },
            CommandResult { status: status(1, Some(2)), response: None },
        ]));
        let toggle = json!({"endpoint_id": 1, "cluster_id": 6, "command_name": "toggle"});
        let v = call(&r, "batched_device_commands", json!({"node_id": 5, "commands": [toggle, toggle]})).await.unwrap();
        assert_eq!(v, json!([{"status": 0, "response": {"status": 0}}, {"status": 1, "cluster_status": 2}]));

        let e = call(&r, "batched_device_commands", json!({"node_id": 5, "commands": [toggle, toggle, toggle]}))
            .await.unwrap_err();
        assert_eq!(e.details, "batched_device_commands has 3 commands, but node 5 accepts at most 2 per invoke \
                               (its MaxPathsPerInvoke, 1 when it reports none)");
    }

    #[tokio::test]
    async fn a_malformed_batch_is_refused_as_a_whole() {
        let r = rig_with_nodes(vec![node_record(5)]);
        for (commands, details) in [
            (json!([]), "batched_device_commands requires a non-empty commands list"),
            (json!([1]), "batched_device_commands command 0 must be an object"),
            (json!([{"endpoint_id": 65535, "cluster_id": 6, "command_name": "toggle"}]),
                "batched_device_commands command 0 needs endpoint_id, cluster_id and command_name"),
            (json!([{"endpoint_id": 1, "cluster_id": 1363, "command_name": "endSession"}]),
                "batched_device_commands command 0: send WebRTC Transport Provider commands with \
                 device_command or send_webrtc_provider_command"),
        ] {
            let e = call(&r, "batched_device_commands", json!({"node_id": 5, "commands": commands})).await.unwrap_err();
            assert_eq!((e.code.code(), e.details.as_str()), (8, details));
        }
    }
}
