//! Translates one device from the REST API of a border router to the shape
//! matterjs-server puts on the wire.
//!
//! What a device reports differs per device and per OpenThread version, so every field
//! is optional, and one that does not look as expected is left out.
//!
//! The field names follow `translation.ts` of `@matter/thread-br-client` and
//! `serializeBatch.ts` of matterjs-server (both Apache-2.0; Matter.js Authors and Open
//! Home Foundation).

use std::net::Ipv6Addr;

use serde_json::{json, Map, Value};

use crate::border_routers::hex;

type Object = Map<String, Value>;

/// Older OpenThread versions write `ExtAddress` where newer ones write `extAddress`.
pub fn normalize_keys(value: Value) -> Value {
    match value {
        Value::Array(items) => items.into_iter().map(normalize_keys).collect(),
        Value::Object(fields) => {
            Value::Object(fields.into_iter().map(|(k, v)| (normalize_key(k), normalize_keys(v))).collect())
        }
        other => other,
    }
}

fn normalize_key(key: String) -> String {
    match key.as_str() {
        "IP6AddressList" => "ip6AddressList".into(),
        "MACCounters" => "macCounters".into(),
        "PSKc" => "pskc".into(),
        _ => {
            let mut chars = key.chars();
            chars.next().map_or_else(String::new, |c| c.to_ascii_lowercase().to_string() + chars.as_str())
        }
    }
}

/// `None` when the entry is not even an object.
pub fn translate(entry: &Value) -> Option<Value> {
    let entry = entry.as_object()?;
    let object = |key: &str| entry.get(key).and_then(Value::as_object);
    let array = |key: &str| entry.get(key).and_then(Value::as_array);
    let fixed_hex = |key: &str| text(entry, key).filter(|s| s.len() == 16).and_then(hex_text);

    let mut node = Object::new();
    let mut set = |key: &str, value: Option<Value>| {
        if let Some(value) = value { node.insert(key.into(), value); }
    };
    set("extMacAddress", fixed_hex("extAddress"));
    set("rloc16", entry.get("rloc16").and_then(rloc16).map(Value::from));
    set("mode", object("mode").and_then(mode));
    set("connectivity", object("connectivity").and_then(connectivity));
    set("route64", object("route").and_then(route));
    set("leaderData", object("leaderData").and_then(|o| numbers(o, LEADER_DATA)).map(Value::Object));
    set("networkData", text(entry, "networkData").and_then(hex_text));
    set("ipv6Addresses", array("ipv6Addresses").or_else(|| array("ip6AddressList")).and_then(|a| ipv6_addresses(a)));
    set("macCounters", object("macCounters").and_then(|o| numbers(o, MAC_COUNTERS)).map(Value::Object));
    set("mleCounters", object("mleCounters").and_then(mle_counters));
    set("childTable", array("childTable").and_then(|t| t.iter().map(child).collect()));
    set("channelPages", text(entry, "channelPages").and_then(bytes).map(Value::from));
    set("eui64", fixed_hex("eui64"));
    for key in ["timeout", "maxChildTimeout", "version", "batteryLevel", "supplyVoltage"] {
        set(key, number(entry, key));
    }
    for key in ["vendorName", "vendorModel", "vendorSwVersion", "threadStackVersion", "vendorAppUrl"] {
        set(key, text(entry, key).map(Value::from));
    }
    Some(Value::Object(node))
}

/// Pairs of the name on the wire and the name in the REST API.
type Names = &'static [(&'static str, &'static str)];

const LEADER_DATA: Names = &[
    ("partitionId", "partitionId"), ("weighting", "weighting"), ("dataVersion", "dataVersion"),
    ("stableDataVersion", "stableDataVersion"), ("leaderRouterId", "leaderRouterId"),
];
const CONNECTIVITY: Names = &[
    ("linkQuality3", "linkQuality3"), ("linkQuality2", "linkQuality2"), ("linkQuality1", "linkQuality1"),
    ("leaderCost", "leaderCost"), ("idSequence", "idSequence"), ("activeRouters", "activeRouters"),
    ("sedBufferSize", "sedBufferSize"), ("sedDatagramCount", "sedDatagramCount"),
];
const ROUTE_ENTRY: Names = &[
    ("routerId", "routeId"), ("linkQualityOut", "linkQualityOut"), ("linkQualityIn", "linkQualityIn"),
    ("routeCost", "routeCost"),
];
const MAC_COUNTERS: Names = &[
    ("ifInUnknownProtos", "ifInUnknownProtos"), ("ifInErrors", "ifInErrors"), ("ifOutErrors", "ifOutErrors"),
    ("ifInUcastPkts", "ifInUcastPkts"), ("ifInBroadcastPkts", "ifInBroadcastPkts"), ("ifInDiscards", "ifInDiscards"),
    ("ifOutUcastPkts", "ifOutUcastPkts"), ("ifOutBroadcastPkts", "ifOutBroadcastPkts"),
    ("ifOutDiscards", "ifOutDiscards"),
];
const MLE_COUNTS: Names = &[
    ("disabledRole", "radioDisabledCount"), ("detachedRole", "detachedRoleCount"), ("childRole", "childRoleCount"),
    ("routerRole", "routerRoleCount"), ("leaderRole", "leaderRoleCount"), ("attachAttempts", "attachAttemptsCount"),
    ("partitionIdChanges", "partIdChangesCount"),
    ("betterPartitionAttachAttempts", "betterPartIdAttachAttemptsCount"), ("parentChanges", "newParentCount"),
];
const MLE_TIMES: Names = &[
    ("trackedTime", "totalTrackingTime"), ("disabledTime", "radioDisabledTime"), ("detachedTime", "detachedRoleTime"),
    ("childTime", "childRoleTime"), ("routerTime", "routerRoleTime"), ("leaderTime", "leaderRoleTime"),
];

fn text<'a>(object: &'a Object, key: &str) -> Option<&'a str> { object.get(key)?.as_str() }

fn number(object: &Object, key: &str) -> Option<Value> { object.get(key).filter(|v| v.is_number()).cloned() }

/// All of them, or nothing.
fn numbers(object: &Object, names: Names) -> Option<Object> {
    names.iter().map(|(ours, theirs)| Some((ours.to_string(), number(object, theirs)?))).collect()
}

fn bytes(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) { return None; }
    (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok()).collect()
}

fn hex_text(hex: &str) -> Option<Value> { bytes(hex).map(|_| hex.to_uppercase().into()) }

/// A number, or the same in text: `"0x4400"`, `"17408"`.
fn rloc16(value: &Value) -> Option<u16> {
    match value {
        Value::String(s) => match s.strip_prefix("0x") {
            Some(hex) => u16::from_str_radix(hex, 16).ok(),
            None => s.parse().ok(),
        },
        other => other.as_u64()?.try_into().ok(),
    }
}

fn mode(mode: &Object) -> Option<Value> {
    let flag = |key| number(mode, key).map(|n| n.as_f64() != Some(0.0));
    Some(json!({
        "rxOnWhenIdle": flag("rxOnWhenIdle")?, "ftd": flag("deviceType")?, "fullNetworkData": flag("networkData")?,
    }))
}

fn connectivity(input: &Object) -> Option<Value> {
    let mut out = numbers(input, CONNECTIVITY)?;
    let priority = number(input, "parentPriority")?.as_f64()?;
    out.insert("parentPriority".into(), json!(i32::from(priority > 0.0) - i32::from(priority < 0.0)));
    Some(Value::Object(out))
}

fn route(input: &Object) -> Option<Value> {
    let entries: Option<Vec<Object>> = input.get("routeData")?.as_array()?.iter()
        .map(|e| numbers(e.as_object()?, ROUTE_ENTRY)).collect();
    Some(json!({"idSequence": number(input, "idSequence")?, "entries": entries?}))
}

fn ipv6_addresses(input: &[Value]) -> Option<Value> {
    input.iter().map(|a| Some(hex(&a.as_str()?.parse::<Ipv6Addr>().ok()?.octets()))).collect()
}

fn mle_counters(input: &Object) -> Option<Value> {
    let mut out = numbers(input, MLE_COUNTS)?;
    for (ours, theirs) in MLE_TIMES {
        // 64 bits, which some versions therefore write as text.
        let time: u64 = match input.get(*theirs)? {
            Value::String(s) => s.parse().ok()?,
            other => other.as_u64()?,
        };
        out.insert(ours.to_string(), time.into());
    }
    Some(Value::Object(out))
}

fn child(input: &Value) -> Option<Value> {
    let input = input.as_object()?;
    // Five bits in the protocol: 2^(n-4) seconds.
    let exponent = number(input, "timeout")?.as_u64().filter(|e| *e < 32)?;
    Some(json!({
        "timeoutExponent": exponent,
        "timeoutSeconds": 1u32 << exponent.saturating_sub(4),
        // Not in the REST API; this is what OpenThread has as the default.
        "incomingLinkQuality": 0,
        "childId": number(input, "childId")?,
        "mode": mode(input.get("mode")?.as_object()?)?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translates_a_device_of_an_old_version() {
        let old = json!({
            "ExtAddress": "aabbccddeeff0001", "Rloc16": 17408,
            "Mode": {"RxOnWhenIdle": 1, "DeviceType": 1, "NetworkData": 0},
            "Connectivity": {"ParentPriority": -3, "LinkQuality3": 1, "LinkQuality2": 2, "LinkQuality1": 3,
                "LeaderCost": 4, "IdSequence": 5, "ActiveRouters": 6, "SedBufferSize": 7, "SedDatagramCount": 8},
            "Route": {"IdSequence": 9, "RouteData": [
                {"RouteId": 17, "LinkQualityOut": 3, "LinkQualityIn": 2, "RouteCost": 1}]},
            "LeaderData": {"PartitionId": 1, "Weighting": 64, "DataVersion": 2, "StableDataVersion": 3, "LeaderRouterId": 17},
            "NetworkData": "08040b02", "IP6AddressList": ["fd00::ff:fe00:4400"],
            "MACCounters": {"IfInUnknownProtos": 0, "IfInErrors": 1, "IfOutErrors": 2, "IfInUcastPkts": 3,
                "IfInBroadcastPkts": 4, "IfInDiscards": 5, "IfOutUcastPkts": 6, "IfOutBroadcastPkts": 7, "IfOutDiscards": 8},
            "ChildTable": [{"ChildId": 1, "Timeout": 12, "Mode": {"RxOnWhenIdle": 0, "DeviceType": 0, "NetworkData": 0}}],
            "ChannelPages": "0001",
        });
        assert_eq!(translate(&normalize_keys(old)).unwrap(), json!({
            "extMacAddress": "AABBCCDDEEFF0001", "rloc16": 17408,
            "mode": {"rxOnWhenIdle": true, "ftd": true, "fullNetworkData": false},
            "connectivity": {"parentPriority": -1, "linkQuality3": 1, "linkQuality2": 2, "linkQuality1": 3,
                "leaderCost": 4, "idSequence": 5, "activeRouters": 6, "sedBufferSize": 7, "sedDatagramCount": 8},
            "route64": {"idSequence": 9, "entries": [
                {"routerId": 17, "linkQualityOut": 3, "linkQualityIn": 2, "routeCost": 1}]},
            "leaderData": {"partitionId": 1, "weighting": 64, "dataVersion": 2, "stableDataVersion": 3, "leaderRouterId": 17},
            "networkData": "08040B02", "ipv6Addresses": ["FD00000000000000000000FFFE004400"],
            "macCounters": {"ifInUnknownProtos": 0, "ifInErrors": 1, "ifOutErrors": 2, "ifInUcastPkts": 3,
                "ifInBroadcastPkts": 4, "ifInDiscards": 5, "ifOutUcastPkts": 6, "ifOutBroadcastPkts": 7, "ifOutDiscards": 8},
            "childTable": [{"timeoutExponent": 12, "timeoutSeconds": 256, "incomingLinkQuality": 0, "childId": 1,
                "mode": {"rxOnWhenIdle": false, "ftd": false, "fullNetworkData": false}}],
            "channelPages": [0, 1],
        }));
    }

    #[test]
    fn translates_what_only_new_versions_have() {
        let v = translate(&json!({
            "rloc16": "0x4400", "eui64": "0011223344556677", "version": 4, "vendorName": "Acme",
            "ipv6Addresses": ["fe80::1"],
            "mleCounters": {"radioDisabledCount": 1, "detachedRoleCount": 2, "childRoleCount": 3, "routerRoleCount": 4,
                "leaderRoleCount": 5, "attachAttemptsCount": 6, "partIdChangesCount": 7,
                "betterPartIdAttachAttemptsCount": 8, "newParentCount": 9, "totalTrackingTime": "18446744073709551615",
                "radioDisabledTime": 10, "detachedRoleTime": 11, "childRoleTime": 12, "routerRoleTime": 13, "leaderRoleTime": 14},
        })).unwrap();
        assert_eq!((&v["rloc16"], &v["version"], &v["vendorName"]), (&json!(17408), &json!(4), &json!("Acme")));
        assert_eq!(v["mleCounters"]["disabledRole"], 1);
        assert_eq!(v["mleCounters"]["trackedTime"], u64::MAX);
        assert_eq!(v["mleCounters"]["leaderTime"], 14);
    }

    #[test]
    fn a_field_that_is_wrong_does_not_take_the_others_along() {
        let v = translate(&json!({
            "extAddress": "nothex", "rloc16": 70000, "mode": {"rxOnWhenIdle": 1}, "leaderData": 3,
            "ipv6Addresses": ["10.0.0.1"], "childTable": [{"childId": 1}], "channelPages": "ééé",
            "route": {"idSequence": 1}, "vendorModel": "BR-1",
        })).unwrap();
        assert_eq!(v, json!({"vendorModel": "BR-1"}));
        assert_eq!(translate(&json!("text")), None);
    }
}
