use serde_json::{json, Map, Value};

use matter_rs_wire::error::ServerErrorCode;

use crate::api::CommandError;
use crate::commands::atomic_write::{is_atomic, BUSY};
use crate::commands::{device_err, err, invalid, narrow, opt_bool, require_str, require_u64};
use crate::interactions::{WriteRequest, WriteStatus};
use crate::real::MatterController;
use crate::stack_api::{AttributePathSpec, DeviceStatus};

/// Node splitAttributePath: decimal segments; non-numeric OR the sentinels
/// 0xffff (endpoint) / 0xffffffff (cluster, attribute) mean wildcard.
///
/// A segment that parses but does not fit its id width is an error, never a
/// truncation: `"70000/6/0"` used to read (and via `write_attribute`, write)
/// endpoint 4464.
pub fn parse_attribute_path(path: &str) -> Result<AttributePathSpec, CommandError> {
    let parts: Vec<&str> = path.split('/').collect();
    if parts.len() != 3 {
        return Err(invalid(format!("Invalid attribute path: {path}")));
    }
    let seg = |s: &str, sentinel: u64| -> Option<u64> {
        match s.parse::<u64>() {
            Ok(n) if n == sentinel => None,
            Ok(n) => Some(n),
            Err(_) => None, // '*' or anything non-numeric
        }
    };
    // `try_from` + a lazy error rather than `commands::narrow`: this runs on every
    // segment of every path (the interview reads wildcards in bulk), and `narrow`
    // would want the message string built up front, three allocations per path.
    let too_big = |what: &str, n: u64| invalid(format!("{what} in attribute path {path:?} out of range: {n}"));
    Ok(AttributePathSpec {
        endpoint: seg(parts[0], 0xFFFF)
            .map(|n| u16::try_from(n).map_err(|_| too_big("endpoint id", n))).transpose()?,
        cluster: seg(parts[1], 0xFFFF_FFFF)
            .map(|n| u32::try_from(n).map_err(|_| too_big("cluster id", n))).transpose()?,
        attribute: seg(parts[2], 0xFFFF_FFFF)
            .map(|n| u32::try_from(n).map_err(|_| too_big("attribute id", n))).transpose()?,
    })
}

/// Whether `path` has this many parts, each a number or "*". For the commands where a
/// typing error must not turn into a wildcard, as it does in [`parse_attribute_path`].
pub fn is_well_formed(path: &str, parts: usize) -> bool {
    let ok = |part: &str| part == "*"
        || (part.bytes().all(|b| b.is_ascii_digit()) && part.parse::<u64>().is_ok());
    path.split('/').count() == parts && path.split('/').all(ok)
}

/// An optional whole number of milliseconds from 0 to `max`; 0 means the same as
/// leaving it out.
fn opt_millis(args: &Map<String, Value>, key: &str, max: u64) -> Result<Option<u64>, CommandError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_u64().filter(|ms| *ms <= max).map(|ms| Some(ms).filter(|ms| *ms > 0))
            .ok_or_else(|| invalid(format!("{key} must be an integer from 0 to {max}"))),
    }
}

pub fn timed_request_timeout(args: &Map<String, Value>) -> Result<Option<u16>, CommandError> {
    let ms = opt_millis(args, "timed_request_timeout_ms", u16::MAX.into())?;
    Ok(ms.map(|ms| ms as u16))
}

/// Checks `interaction_timeout_ms` without using it: how long rs-matter waits for an
/// answer follows from the device's own timing, and cannot be set per request.
pub fn check_interaction_timeout(args: &Map<String, Value>) -> Result<(), CommandError> {
    // The largest integer JavaScript has.
    opt_millis(args, "interaction_timeout_ms", (1 << 53) - 1).map(|_| ())
}

/// The answer to a write, one entry per endpoint, in the shape of the Python server.
pub fn write_results(cluster: u32, attribute: u32, statuses: &[WriteStatus]) -> Value {
    statuses.iter().map(|w| {
        let mut entry = json!({
            "Path": { "EndpointId": w.endpoint, "ClusterId": cluster, "AttributeId": attribute },
            "Status": w.status.status,
        });
        if let Some(cluster_status) = w.status.cluster_status {
            entry["ClusterStatus"] = json!(cluster_status);
        }
        entry
    }).collect()
}

pub async fn read_attribute(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    let fabric_filtered = opt_bool(args, "fabric_filtered").unwrap_or(false);
    let raw = args.get("attribute_path")
        .ok_or_else(|| invalid("missing or invalid required argument: attribute_path"))?;
    let path_strings: Vec<String> = match raw {
        Value::String(s) => vec![s.clone()],
        Value::Array(a) => a.iter()
            .map(|v| v.as_str().map(String::from)
                .ok_or_else(|| invalid("attribute_path entries must be strings")))
            .collect::<Result<_, _>>()?,
        _ => return Err(invalid("attribute_path must be a string or list of strings")),
    };
    let paths = path_strings.iter().map(|p| parse_attribute_path(p)).collect::<Result<Vec<_>, _>>()?;
    let values = c.stack.read_attributes(node_id, paths, fabric_filtered).await
        .map_err(|e| device_err(ServerErrorCode::SdkStackError, e))?;
    if values.is_empty() {
        return Err(err(ServerErrorCode::SdkStackError, "Failed to read attribute: no values returned"));
    }
    Ok(Value::Object(values.into_iter().collect()))
}

pub async fn write_attribute(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    let path = require_str(args, "attribute_path")?;
    if !is_well_formed(path, 3) {
        return Err(invalid("write_attribute needs attribute_path as endpoint/cluster/attribute, \
                            each a number or \"*\""));
    }
    let spec = parse_attribute_path(path)?;
    let (Some(cluster), Some(attribute)) = (spec.cluster, spec.attribute) else {
        return Err(invalid("write_attribute supports a wildcard only for the endpoint in attribute_path"));
    };
    let timed_ms = timed_request_timeout(args)?;

    // The device would take this for a part of the atomic write that is open.
    if is_atomic(cluster, attribute) && c.atomic_writes.is_open(node_id, cluster, spec.endpoint) {
        let status = DeviceStatus { status: BUSY, cluster_status: None };
        let endpoints = match spec.endpoint {
            Some(endpoint) => vec![endpoint],
            None => endpoints_with(c, node_id, cluster),
        };
        let busy: Vec<_> = endpoints.into_iter().map(|endpoint| WriteStatus { endpoint, status }).collect();
        return Ok(write_results(cluster, attribute, &busy));
    }

    let value = args.get("value").cloned().unwrap_or(Value::Null);
    let req = WriteRequest {
        node_id, endpoint: spec.endpoint, cluster, attribute, value, timed_ms, data_version: None,
    };
    let statuses = c.stack.write(req).await.map_err(|e| device_err(ServerErrorCode::SdkStackError, e))?;
    Ok(write_results(cluster, attribute, &statuses))
}

/// The endpoints of the node that have `cluster`, in order.
fn endpoints_with(c: &MatterController, node_id: u64, cluster: u32) -> Vec<u16> {
    let paths = c.registry.with_entry(node_id, |e| e.record.attributes.keys().cloned().collect::<Vec<_>>());
    let endpoints: std::collections::BTreeSet<u16> = paths.unwrap_or_default().iter()
        .filter_map(|p| parse_attribute_path(p).ok())
        .filter(|p| p.cluster == Some(cluster))
        .filter_map(|p| p.endpoint)
        .collect();
    endpoints.into_iter().collect()
}

pub async fn device_command(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    let endpoint: u16 = narrow(require_u64(args, "endpoint_id")?, "endpoint_id")?;
    let cluster: u32 = narrow(require_u64(args, "cluster_id")?, "cluster_id")?;
    let command_name = require_str(args, "command_name")?.to_string();
    let payload = args.get("payload").cloned().unwrap_or_else(|| json!({}));
    let timed_ms = timed_request_timeout(args)?;
    check_interaction_timeout(args)?;
    c.stack.invoke(node_id, endpoint, cluster, command_name, payload, timed_ms).await
        .map_err(|e| device_err(ServerErrorCode::SdkStackError, e))
}

#[cfg(test)]
mod tests {
    use crate::interactions::WriteStatus;
    use crate::real::test_rig::*;
    use crate::stack_api::DeviceStatus;
    use serde_json::json;

    const MALFORMED: &str =
        "write_attribute needs attribute_path as endpoint/cluster/attribute, each a number or \"*\"";

    #[tokio::test]
    async fn read_attribute_single_and_wildcard_paths() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.read_response.lock().unwrap() =
            Some(Ok(vec![("1/6/0".into(), json!(true)), ("2/6/0".into(), json!(false))]));
        let v = call(&r, "read_attribute", json!({"node_id": 5, "attribute_path": "*/6/0"})).await.unwrap();
        assert_eq!(v, json!({"1/6/0": true, "2/6/0": false}));
        assert!(r.stack.calls().iter().any(|c| c == "read node=5 paths=1 ff=false"));
    }

    #[tokio::test]
    async fn read_attribute_accepts_path_list_and_sentinels() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.read_response.lock().unwrap() = Some(Ok(vec![("1/6/0".into(), json!(true))]));
        let v = call(&r, "read_attribute",
            json!({"node_id": 5, "attribute_path": ["1/6/0", "65535/4294967295/4294967295"]})).await.unwrap();
        assert_eq!(v["1/6/0"], true);
        assert!(r.stack.calls().iter().any(|c| c == "read node=5 paths=2 ff=false"));
    }

    #[tokio::test]
    async fn read_attribute_empty_result_is_sdk_error() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.read_response.lock().unwrap() = Some(Ok(vec![]));
        let e = call(&r, "read_attribute", json!({"node_id": 5, "attribute_path": "1/6/0"})).await.unwrap_err();
        assert_eq!(e.code.code(), 7);
        assert_eq!(e.details, "Failed to read attribute: no values returned");
    }

    #[tokio::test]
    async fn write_attribute_takes_a_wildcard_for_the_endpoint_only() {
        let r = rig_with_nodes(vec![node_record(5)]);
        for (path, details) in [
            ("1/*/0", "write_attribute supports a wildcard only for the endpoint in attribute_path"),
            ("1/6/4294967295", "write_attribute supports a wildcard only for the endpoint in attribute_path"),
            // A typing error must not write to every endpoint.
            ("l/6/0", MALFORMED), ("/6/0", MALFORMED), ("1/6", MALFORMED),
            ("99999999999999999999/6/0", MALFORMED),
        ] {
            let e = call(&r, "write_attribute",
                json!({"node_id": 5, "attribute_path": path, "value": true})).await.unwrap_err();
            assert_eq!((e.code.code(), e.details.as_str()), (8, details), "{path}");
        }
        assert!(!r.stack.calls().iter().any(|c| c.starts_with("WriteRequest")));

        r.stack.write_responses.lock().unwrap().push_back(Ok(vec![
            WriteStatus { endpoint: 1, status: DeviceStatus { status: 0, cluster_status: None } },
            WriteStatus { endpoint: 2, status: DeviceStatus { status: 1, cluster_status: Some(4) } },
        ]));
        let v = call(&r, "write_attribute", json!({"node_id": 5, "attribute_path": "*/6/0", "value": true,
            "timed_request_timeout_ms": 500})).await.unwrap();
        assert_eq!(v, json!([
            {"Path": {"EndpointId": 1, "ClusterId": 6, "AttributeId": 0}, "Status": 0},
            {"Path": {"EndpointId": 2, "ClusterId": 6, "AttributeId": 0}, "Status": 1, "ClusterStatus": 4},
        ]));
        assert!(r.stack.calls().iter().any(|c| c.contains("endpoint: None") && c.contains("timed_ms: Some(500)")));

        let v = call(&r, "write_attribute",
            json!({"node_id": 5, "attribute_path": "1/8/16385", "value": 100})).await.unwrap();
        assert_eq!(v, json!([{"Path": {"EndpointId": 1, "ClusterId": 8, "AttributeId": 16385}, "Status": 0}]));
    }

    #[tokio::test]
    async fn device_command_passes_through() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.invoke_response.lock().unwrap() = Some(Ok(serde_json::Value::Null));
        let v = call(&r, "device_command", json!({
            "node_id": 5, "endpoint_id": 1, "cluster_id": 6,
            "command_name": "toggle", "payload": {}})).await.unwrap();
        assert_eq!(v, serde_json::Value::Null);
        assert!(r.stack.calls().iter().any(|c| c == "invoke node=5 1/6 toggle timed=None"));
    }

    /// Important-2 regression: a segment that does not fit its id width is an
    /// error, not a truncation. `70000 as u16` is 4464, so this used to be a
    /// *successful* read of a different endpoint — and through `write_attribute`,
    /// a successful write to one.
    #[tokio::test]
    async fn out_of_range_attribute_path_segments_are_rejected_not_truncated() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.read_response.lock().unwrap() = Some(Ok(vec![("1/6/0".into(), json!(true))]));
        let e = call(&r, "read_attribute", json!({"node_id": 5, "attribute_path": "70000/6/0"}))
            .await.unwrap_err();
        assert_eq!(e.code.code(), 8);
        assert_eq!(e.details, "endpoint id in attribute path \"70000/6/0\" out of range: 70000");
        // Nothing was sent to the stack — the point is that no OTHER endpoint got
        // read. (Not `calls().is_empty()`: the rig's supervisor kick-off task may
        // have logged a `start_supervisor` by now.)
        assert!(!r.stack.calls().iter().any(|c| c.starts_with("read ")));

        // 0xffff/0xffffffff stay the wildcard sentinels, one below them still parses.
        let e = call(&r, "write_attribute",
            json!({"node_id": 5, "attribute_path": "1/4294967296/0", "value": 1})).await.unwrap_err();
        assert_eq!(e.code.code(), 8);
        assert!(e.details.starts_with("cluster id in attribute path"), "{}", e.details);
        let v = call(&r, "write_attribute",
            json!({"node_id": 5, "attribute_path": "65534/4294967294/0", "value": 1})).await.unwrap();
        assert_eq!(v[0]["Path"]["EndpointId"], 65534);

        // device_command's own two ids, and the timed-request budget.
        let e = call(&r, "device_command", json!({"node_id": 5, "endpoint_id": 65536,
            "cluster_id": 6, "command_name": "toggle"})).await.unwrap_err();
        assert_eq!(e.details, "endpoint_id out of range: 65536");
        let e = call(&r, "device_command", json!({"node_id": 5, "endpoint_id": 1,
            "cluster_id": 6, "command_name": "toggle", "timed_request_timeout_ms": 65536}))
            .await.unwrap_err();
        assert_eq!(e.details, "timed_request_timeout_ms must be an integer from 0 to 65535");
    }

    /// The status is there for what the client sent to the device itself, and only when
    /// it came from the device.
    #[tokio::test]
    async fn an_error_carries_the_status_the_device_answered_with() {
        use crate::stack_api::{StackError, StackErrorKind};
        let r = rig_with_nodes(vec![node_record(5)]);
        let command = json!({"node_id": 5, "endpoint_id": 1, "cluster_id": 6, "command_name": "toggle"});
        let refused = StackError::new(StackErrorKind::Sdk, "no").with_status(1, Some(2));
        *r.stack.invoke_response.lock().unwrap() = Some(Err(refused.clone()));
        let e = call(&r, "device_command", command.clone()).await.unwrap_err();
        assert_eq!((e.code.code(), e.extra.status, e.extra.cluster_status), (7, Some(1), Some(2)));

        *r.stack.invoke_response.lock().unwrap() = Some(Err(StackError::new(StackErrorKind::Timeout, "no")));
        let e = call(&r, "device_command", command).await.unwrap_err();
        assert_eq!(e.extra, Default::default());

        *r.stack.window_response.lock().unwrap() = Some(Err(refused));
        let e = call(&r, "open_commissioning_window", json!({"node_id": 5})).await.unwrap_err();
        assert_eq!(e.extra, Default::default());
    }

    #[tokio::test]
    async fn device_command_unknown_node() {
        let r = rig();
        let e = call(&r, "device_command", json!({
            "node_id": 9, "endpoint_id": 1, "cluster_id": 6, "command_name": "toggle", "payload": {}})).await.unwrap_err();
        assert_eq!(e.code.code(), 5);
        assert_eq!(e.details, "Node 9 does not exist");
    }
}
