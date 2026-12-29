//! `write_atomic_attribute`: a write between a BeginWrite and a CommitWrite, the only
//! way to change the presets and schedules of a thermostat (Matter Core § 7.15).
//!
//! In between, the device refuses other writes to the cluster's atomic attributes. So
//! does this server, as the device takes everything from our node for the same writer:
//! [`OpenWrites`] keeps track of where.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use matter_rs_wire::error::ServerErrorCode;

use crate::api::CommandError;
use crate::commands::interaction::{is_well_formed, parse_attribute_path, timed_request_timeout, write_results};
use crate::commands::{device_err, invalid, opt_str, require_u64};
use crate::interactions::{WriteRequest, WriteStatus};
use crate::lock::lock;
use crate::real::MatterController;
use crate::stack_api::{AttributePathSpec, DeviceStatus, StackError, StackErrorKind};

/// The interaction model statuses this deals with.
pub const BUSY: u8 = 0x9c;
const SUCCESS: u8 = 0;
const DATA_VERSION_MISMATCH: u8 = 0x92;
const INVALID_IN_STATE: u8 = 0xcb;

/// `AtomicRequestTypeEnum`.
const BEGIN_WRITE: u8 = 0;
const COMMIT_WRITE: u8 = 1;
const ROLLBACK_WRITE: u8 = 2;

const DEFAULT_TIMEOUT_MS: u16 = 30_000;

/// The attributes that take an atomic write: `Thermostat.Presets` and `.Schedules`, and
/// Apple's `applePresetParticipationList` in the same cluster. The cluster definitions
/// we generate from do not mark them.
pub fn is_atomic(cluster: u32, attribute: u32) -> bool {
    matches!((cluster, attribute), (0x0201, 0x50 | 0x51 | 0x1349_0010))
}

/// (node id, cluster, endpoint)
type Place = (u64, u32, u16);

/// Where an atomic write is open, or may still be on the device.
#[derive(Default)]
pub struct OpenWrites(Arc<Mutex<HashSet<Place>>>);

impl OpenWrites {
    /// Whether one is open on `endpoint`, or on any if there is none given.
    pub fn is_open(&self, node_id: u64, cluster: u32, endpoint: Option<u16>) -> bool {
        lock(&self.0).iter().any(|(n, c, e)| *n == node_id && *c == cluster && endpoint.is_none_or(|ours| ours == *e))
    }

    fn open(&self, place: Place) -> Option<OpenWrite> {
        lock(&self.0).insert(place).then(|| OpenWrite { all: self.0.clone(), place })
    }
}

/// Closed on drop, so also when the command is abandoned halfway.
struct OpenWrite {
    all: Arc<Mutex<HashSet<Place>>>,
    place: Place,
}

impl Drop for OpenWrite {
    fn drop(&mut self) { lock(&self.all).remove(&self.place); }
}

pub async fn write_atomic_attribute(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    let path = opt_str(args, "attribute_path").filter(|path| is_well_formed(path, 3))
        .map(parse_attribute_path).transpose()?;
    let Some(AttributePathSpec { endpoint: Some(endpoint), cluster: Some(cluster), attribute: Some(attribute) }) = path
    else {
        return Err(invalid("write_atomic_attribute needs attribute_path as endpoint/cluster/attribute, each a \
                            number: an atomic write covers one attribute on one endpoint"));
    };
    let meta = matter_rs_gen::cluster(cluster);
    let (Some(cluster_name), Some(attribute_name)) =
        (meta.map(|m| m.name), meta.and_then(|m| m.attr(attribute)).map(|a| a.name))
    else {
        return Err(invalid(format!("Attribute {attribute} on cluster {cluster} unknown")));
    };
    if !is_atomic(cluster, attribute) {
        return Err(invalid(format!(
            "{cluster_name}.{} does not require atomic writes; use write_attribute", capitalized(attribute_name))));
    }

    let skip_check = flag(args, "skip_data_version_check")?;
    let ignore_mismatch = flag(args, "ignore_data_version_mismatch")?;
    let version = args.get("data_version").filter(|v| !v.is_null());
    if version.is_some() && skip_check {
        return Err(invalid("write_atomic_attribute takes either data_version or skip_data_version_check, not both"));
    }
    let data_version = version.and_then(Value::as_u64).and_then(|v| u32::try_from(v).ok());
    if data_version.is_none() && !skip_check {
        return Err(invalid("write_atomic_attribute needs data_version, the cluster's data version as `read` \
                            reports it (0 to 4294967295), or skip_data_version_check"));
    }
    let timed_ms = timed_request_timeout(args)?;
    let timeout_ms = match args.get("atomic_timeout_ms") {
        None | Some(Value::Null) => DEFAULT_TIMEOUT_MS,
        Some(v) => v.as_u64().and_then(|ms| u16::try_from(ms).ok()).filter(|ms| *ms > 0)
            .ok_or_else(|| invalid("atomic_timeout_ms must be an integer from 1 to 65535"))?,
    };
    if timed_ms.is_some() && data_version.is_some() {
        return Err(invalid("write_atomic_attribute sends a timed write here, which needs skip_data_version_check \
                            instead of data_version"));
    }

    let answer = |status| write_results(cluster, attribute, &[WriteStatus { endpoint, status }]);
    let Some(open) = c.atomic_writes.open((node_id, cluster, endpoint)) else {
        return Ok(answer(DeviceStatus { status: BUSY, cluster_status: None }));
    };
    let write = WriteRequest {
        node_id, endpoint: Some(endpoint), cluster, attribute,
        value: args.get("value").cloned().unwrap_or(Value::Null),
        timed_ms, data_version,
    };
    let mut writer = AtomicWriter {
        c, endpoint, write, ignore_mismatch,
        timeout: Duration::from_millis(timeout_ms.into()),
        open_until: None,
    };
    let result = writer.run().await;
    if let Some(until) = writer.open_until {
        tracing::warn!("the atomic write on node {node_id}, endpoint {endpoint} may still be open on the device; \
                        answering busy to others until it times out");
        tokio::spawn(async move {
            tokio::time::sleep_until(until.into()).await;
            drop(open);
        });
    }
    // A status, also one for a request as a whole, is the answer to the write.
    match result {
        Ok(status) => Ok(answer(status)),
        Err(e) => match e.device_status {
            Some(status) => Ok(answer(status)),
            None => Err(device_err(ServerErrorCode::SdkStackError, e)),
        },
    }
}

fn flag(args: &Map<String, Value>, key: &str) -> Result<bool, CommandError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(v) => v.as_bool().ok_or_else(|| invalid(format!("{key} must be true or false"))),
    }
}

fn capitalized(name: &str) -> String {
    let (first, rest) = name.split_at(name.chars().next().map_or(0, char::len_utf8));
    first.to_uppercase() + rest
}

struct AtomicWriter<'a> {
    c: &'a MatterController,
    endpoint: u16,
    write: WriteRequest,
    ignore_mismatch: bool,
    /// How long the device keeps the write open.
    timeout: Duration,
    /// Set when the device may still have the write open, to when it has not.
    open_until: Option<Instant>,
}

impl AtomicWriter<'_> {
    /// The status of the write: the first that is not a success, if any.
    async fn run(&mut self) -> Result<DeviceStatus, StackError> {
        let begin = match self.request(BEGIN_WRITE, &[self.write.attribute]).await {
            Ok(begin) => begin,
            Err(e) => {
                if maybe_received(&e) { self.open_until = Some(Instant::now() + self.timeout); }
                return Err(e);
            }
        };
        if let Some(refused) = begin.failure() { return Ok(refused); }
        if let Some(timeout) = begin.timeout { self.timeout = timeout; }
        let expires = Instant::now() + self.timeout;
        // Committing and rolling back name the attributes the device opened.
        let mut attributes: Vec<u32> = begin.attributes.iter().map(|(id, _)| *id).collect();
        if attributes.is_empty() { attributes.push(self.write.attribute); }

        match self.write_value().await {
            Ok(status) if status.status == SUCCESS => {}
            failed => {
                self.roll_back(&attributes, expires).await;
                return failed;
            }
        }

        match self.request(COMMIT_WRITE, &attributes).await {
            Ok(commit) => Ok(commit.failure().unwrap_or(DeviceStatus { status: SUCCESS, cluster_status: None })),
            Err(e) => {
                if e.device_status.is_none() { self.open_until = Some(expires); }
                Err(e)
            }
        }
    }

    async fn write_value(&mut self) -> Result<DeviceStatus, StackError> {
        let mut status = self.write_once().await?;
        if status.status == DATA_VERSION_MISMATCH && self.ignore_mismatch {
            tracing::info!("the data version changed since the client read it; writing again without, as it asked");
            self.write.data_version = None;
            status = self.write_once().await?;
        }
        Ok(status)
    }

    async fn write_once(&self) -> Result<DeviceStatus, StackError> {
        let statuses = self.c.stack.write(self.write.clone()).await?;
        statuses.first().map(|w| w.status)
            .ok_or_else(|| StackError::new(StackErrorKind::Sdk, "device returned no write status"))
    }

    async fn roll_back(&mut self, attributes: &[u32], expires: Instant) {
        let status = match self.request(ROLLBACK_WRITE, attributes).await {
            Ok(response) => response.status,
            Err(e) => match e.device_status {
                Some(status) => status.status,
                None => {
                    tracing::warn!("could not roll back an atomic write: {}", e.message);
                    self.open_until = Some(expires);
                    return;
                }
            },
        };
        // The other one means that nothing is open anymore.
        if status != SUCCESS && status != INVALID_IN_STATE { self.open_until = Some(expires); }
    }

    async fn request(&self, kind: u8, attributes: &[u32]) -> Result<AtomicResponse, StackError> {
        let mut payload = json!({ "requestType": kind, "attributeRequests": attributes });
        if kind == BEGIN_WRITE { payload["timeout"] = json!(self.timeout.as_millis() as u64); }
        let WriteRequest { node_id, cluster, .. } = self.write;
        let response = self.c.stack
            .invoke(node_id, self.endpoint, cluster, "atomicRequest".into(), payload, None).await?;
        AtomicResponse::parse(&response).ok_or_else(|| {
            StackError::new(StackErrorKind::Sdk, format!("unexpected answer to an atomic request: {response}"))
        })
    }
}

/// Whether the device can have got the request this is the error of, and carried it out.
fn maybe_received(e: &StackError) -> bool {
    e.device_status.is_none()
        && !matches!(e.kind, StackErrorKind::NodeUnreachable | StackErrorKind::InvalidArguments)
}

struct AtomicResponse {
    status: u8,
    /// (attribute id, status)
    attributes: Vec<(u32, u8)>,
    timeout: Option<Duration>,
}

impl AtomicResponse {
    fn parse(response: &Value) -> Option<Self> {
        let u8_of = |v: &Value| v.as_u64().and_then(|v| u8::try_from(v).ok());
        Some(Self {
            status: u8_of(&response["statusCode"])?,
            attributes: response["attributeStatus"].as_array()?.iter()
                .map(|a| Some((u32::try_from(a["attributeID"].as_u64()?).ok()?, u8_of(&a["statusCode"])?)))
                .collect::<Option<_>>()?,
            timeout: response["timeout"].as_u64().map(Duration::from_millis),
        })
    }

    /// Why the request failed, for which the status of an attribute says more than the
    /// one for the whole.
    fn failure(&self) -> Option<DeviceStatus> {
        if self.status == SUCCESS { return None; }
        let status = self.attributes.iter().map(|(_, s)| *s).find(|s| *s != SUCCESS).unwrap_or(self.status);
        Some(DeviceStatus { status, cluster_status: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::real::test_rig::*;

    const PATH: &str = "1/513/80";

    fn response(status: u8, attribute_status: u8) -> Value {
        json!({"statusCode": status, "attributeStatus": [{"attributeID": 80, "statusCode": attribute_status}],
               "timeout": 5000})
    }

    /// A controller whose device gives these answers to atomic requests, and to writes.
    fn device(atomic: Vec<Result<Value, StackError>>, writes: Vec<u8>) -> Rig {
        let mut node = node_record(5);
        node.attributes.insert("1/513/0".into(), json!(2000));
        node.attributes.insert("2/513/0".into(), json!(2000));
        let r = rig_with_nodes(vec![node]);
        r.stack.invoke_responses.lock().unwrap().extend(atomic);
        r.stack.write_responses.lock().unwrap().extend(writes.into_iter().map(|status| {
            Ok(vec![WriteStatus { endpoint: 1, status: DeviceStatus { status, cluster_status: None } }])
        }));
        r
    }

    async fn write(r: &Rig, extra: Value) -> Result<Value, CommandError> {
        let mut args = json!({"node_id": 5, "attribute_path": PATH, "value": []});
        args.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        call(r, "write_atomic_attribute", args).await
    }

    #[test]
    fn the_atomic_attributes_are_known_by_name() {
        let thermostat = matter_rs_gen::cluster(0x0201).unwrap();
        let atomic: Vec<_> = thermostat.attributes.iter()
            .filter(|a| is_atomic(0x0201, a.code)).map(|a| a.name).collect();
        assert_eq!(atomic, ["presets", "schedules", "applePresetParticipationList"]);
    }

    fn status_of(v: &Value) -> u8 { v[0]["Status"].as_u64().unwrap() as u8 }

    /// The requests that reached the device, by name.
    fn sent(r: &Rig) -> Vec<&'static str> {
        r.stack.calls().iter().filter_map(|call| {
            let kind = |n| call.contains(&format!("\"requestType\":{n}"));
            if call.starts_with("WriteRequest") {
                Some(if call.contains("data_version: Some(") { "write if unchanged" } else { "write" })
            } else if kind(0) { Some("begin") } else if kind(1) { Some("commit") } else if kind(2) { Some("rollback") }
            else { None }
        }).collect()
    }

    #[tokio::test]
    async fn begins_writes_and_commits() {
        let r = device(vec![Ok(response(0, 0)), Ok(response(0, 0))], vec![]);
        let v = write(&r, json!({"data_version": 3})).await.unwrap();
        assert_eq!(v, json!([{"Path": {"EndpointId": 1, "ClusterId": 513, "AttributeId": 80}, "Status": 0}]));
        assert_eq!(sent(&r), ["begin", "write if unchanged", "commit"]);
        assert!(!r.ctrl.atomic_writes.is_open(5, 513, None));
    }

    #[tokio::test]
    async fn a_refused_begin_writes_nothing() {
        let r = device(vec![Ok(response(1, BUSY))], vec![]);
        assert_eq!(status_of(&write(&r, json!({"skip_data_version_check": true})).await.unwrap()), BUSY);
        assert_eq!(sent(&r), ["begin"]);
        // The same when the device answers without an AtomicResponse.
        let refused = StackError::new(StackErrorKind::Sdk, "no").with_status(INVALID_IN_STATE, None);
        let r = device(vec![Err(refused)], vec![]);
        assert_eq!(status_of(&write(&r, json!({"data_version": 3})).await.unwrap()), INVALID_IN_STATE);
        assert!(!r.ctrl.atomic_writes.is_open(5, 513, None));
    }

    #[tokio::test]
    async fn a_failed_write_is_rolled_back() {
        let r = device(vec![Ok(response(0, 0)), Ok(response(0, 0))], vec![DATA_VERSION_MISMATCH]);
        let v = write(&r, json!({"data_version": 3})).await.unwrap();
        assert_eq!(status_of(&v), DATA_VERSION_MISMATCH);
        assert_eq!(sent(&r), ["begin", "write if unchanged", "rollback"]);
        assert!(!r.ctrl.atomic_writes.is_open(5, 513, None));
    }

    #[tokio::test]
    async fn a_mismatch_the_client_does_not_mind_is_written_over() {
        let r = device(vec![Ok(response(0, 0)), Ok(response(0, 0))], vec![DATA_VERSION_MISMATCH, 0]);
        let v = write(&r, json!({"data_version": 3, "ignore_data_version_mismatch": true})).await.unwrap();
        assert_eq!(status_of(&v), 0);
        assert_eq!(sent(&r), ["begin", "write if unchanged", "write", "commit"]);
    }

    #[tokio::test]
    async fn a_refused_commit_reports_the_attribute() {
        let r = device(vec![Ok(response(0, 0)), Ok(response(1, 0x87))], vec![]);
        assert_eq!(status_of(&write(&r, json!({"data_version": 3})).await.unwrap()), 0x87);
        assert_eq!(sent(&r), ["begin", "write if unchanged", "commit"]);
        assert!(!r.ctrl.atomic_writes.is_open(5, 513, None));
    }

    /// Without an answer the device may have the write open for the 5 seconds it said.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_commit_keeps_others_out_until_the_device_gives_up() {
        let lost = StackError::new(StackErrorKind::Timeout, "no answer");
        let r = device(vec![Ok(response(0, 0)), Err(lost)], vec![]);
        assert_eq!(write(&r, json!({"data_version": 3})).await.unwrap_err().details, "no answer");

        // A second atomic write, and plain ones to an attribute that needs one.
        assert_eq!(status_of(&write(&r, json!({"data_version": 3})).await.unwrap()), BUSY);
        for (path, busy) in [("1/513/80", vec![1]), ("1/513/81", vec![1]), ("*/513/80", vec![1, 2])] {
            let v = call(&r, "write_attribute", json!({"node_id": 5, "attribute_path": path, "value": []})).await.unwrap();
            let endpoints: Vec<_> = v.as_array().unwrap().iter().map(|e| {
                assert_eq!(e["Status"], BUSY);
                e["Path"]["EndpointId"].as_u64().unwrap()
            }).collect();
            assert_eq!(endpoints, busy);
        }
        // Another endpoint, or another attribute, is no part of it.
        for path in ["2/513/80", "1/513/18"] {
            let v = call(&r, "write_attribute", json!({"node_id": 5, "attribute_path": path, "value": 1})).await.unwrap();
            assert_eq!(status_of(&v), 0);
        }

        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(!r.ctrl.atomic_writes.is_open(5, 513, None));
    }

    #[tokio::test]
    async fn refuses_what_it_cannot_write_atomically() {
        let r = device(vec![], vec![]);
        for (args, details) in [
            (json!({"attribute_path": "*/513/80"}), "write_atomic_attribute needs attribute_path as \
                endpoint/cluster/attribute, each a number: an atomic write covers one attribute on one endpoint"),
            (json!({"attribute_path": "1/513/4000"}), "Attribute 4000 on cluster 513 unknown"),
            (json!({"attribute_path": "1/6/16385"}), "OnOff.OnTime does not require atomic writes; use write_attribute"),
            (json!({"skip_data_version_check": 1}), "skip_data_version_check must be true or false"),
            (json!({"skip_data_version_check": true, "data_version": 1}),
                "write_atomic_attribute takes either data_version or skip_data_version_check, not both"),
            (json!({"data_version": -1}), "write_atomic_attribute needs data_version, the cluster's data version as \
                `read` reports it (0 to 4294967295), or skip_data_version_check"),
            (json!({"data_version": 1, "atomic_timeout_ms": 0}), "atomic_timeout_ms must be an integer from 1 to 65535"),
            (json!({"data_version": 1, "timed_request_timeout_ms": 500}), "write_atomic_attribute sends a timed write \
                here, which needs skip_data_version_check instead of data_version"),
        ] {
            let e = write(&r, args).await.unwrap_err();
            assert_eq!((e.code.code(), e.details.as_str()), (8, details));
        }
        assert!(sent(&r).is_empty());
    }
}
