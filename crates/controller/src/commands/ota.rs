//! `check_node_update`, `update_node` and `initiate_ota_upload`. What they do is
//! described in [`crate::ota`].

use serde_json::{json, Map, Value};

use matter_rs_wire::error::ServerErrorCode;

use crate::api::{CommandError, ConnId, Controller as _};
use crate::commands::{err, invalid, require_u64};
use crate::ota::Product;
use crate::real::MatterController;

const OTA_REQUESTOR: u32 = 42;
/// The controller's endpoint that hosts the OTA provider, see `crates/stack/src/hosted.rs`.
pub const OTA_PROVIDER_ENDPOINT: u16 = 1;
const UPDATE_AVAILABLE: u8 = 1;
const STATE_IDLE: u64 = 1;

/// What the attribute cache says about a node's firmware.
struct Firmware {
    available: bool,
    /// `None` without an OTA Requestor cluster: the node cannot be updated by us.
    updatable: Option<(u16, Product)>,
    state: Option<u64>,
}

fn firmware(c: &MatterController, node_id: u64) -> Result<Firmware, CommandError> {
    c.ensure_node(node_id)?;
    c.registry.with_entry(node_id, |e| {
        let attributes = &e.record.attributes;
        let number = |path: &str| attributes.get(path).and_then(Value::as_u64);
        let endpoint = attributes.keys().filter_map(|path| {
            let (endpoint, rest) = path.split_once('/')?;
            rest.starts_with("42/").then(|| endpoint.parse::<u16>().ok())?
        }).min();
        let product = || Some(Product {
            vid: number("0/40/2")?.try_into().ok()?,
            pid: number("0/40/4")?.try_into().ok()?,
            current: number("0/40/9")?.try_into().ok()?,
        });
        Firmware {
            available: e.available,
            updatable: endpoint.zip(product()),
            state: endpoint.and_then(|e| number(&format!("{e}/42/2"))),
        }
    }).ok_or_else(|| err(ServerErrorCode::NodeNotExists, format!("Node {node_id} does not exist")))
}

pub async fn check_node_update(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    let ota = c.ota().ok_or_else(|| err(ServerErrorCode::UpdateCheckError, "OTA is disabled"))?;
    let node = firmware(c, node_id)?;
    let Some((_, product)) = node.updatable.filter(|_| node.available) else { return Ok(Value::Null) };
    match ota.check(product, None).await {
        Ok(found) => Ok(json!(found)),
        // As in matterjs-server: Home Assistant polls this, and an unreachable
        // ledger is not something wrong with the node.
        Err(e) => {
            tracing::warn!("failed to check for updates for node {node_id}: {e}");
            Ok(Value::Null)
        }
    }
}

pub async fn update_node(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    let fail = |message: String| err(ServerErrorCode::UpdateError, message);
    let ota = c.ota().ok_or_else(|| fail("OTA is disabled".into()))?;
    let node = firmware(c, node_id)?;
    let target: u32 = match args.get("software_version") {
        Some(Value::String(s)) => s.trim().parse().ok(),
        Some(v) => v.as_u64().and_then(|v| v.try_into().ok()),
        None => None,
    }.ok_or_else(|| invalid("missing or invalid required argument: software_version"))?;

    // The notation of matter.js, for clients that show these messages.
    let name = format!("@{}:{node_id:x}", c.fabric_index);
    if !node.available {
        return Err(fail(format!("Node {name} is not connected. Retry later")));
    }
    if let Some(state) = node.state.filter(|&s| s != STATE_IDLE) {
        return Err(fail(format!("Node {name} is already in the process of updating (state: {state})")));
    }
    let Some((endpoint, product)) = node.updatable else {
        return Err(fail(format!("Node at {name} is not currently applicable for OTA updates")));
    };
    if product.current >= target {
        return Err(fail(format!(
            "Node at {name} runs version {}, not below the target {target}", product.current)));
    }
    if let Some(version) = ota.offers.downloading(node_id).filter(|&v| v != target) {
        return Err(fail(format!(
            "Node at {name} transfers version {version} right now, cannot force version {target}")));
    }

    let update = ota.offer(node_id, product, target).await
        .map_err(|e| fail(format!("Cannot update node {name} to version {target}: {e}")))?
        .ok_or_else(|| fail("No update available for this node".into()))?;

    // The answer does not wait for the node, which may be asleep. How the update
    // goes shows in the attributes of its OTA Requestor cluster.
    let stack = c.stack.clone();
    let announcement = json!({
        "providerNodeID": c.identity.controller_node_id,
        "vendorID": c.identity.vendor_id,
        "announcementReason": UPDATE_AVAILABLE,
        "endpoint": OTA_PROVIDER_ENDPOINT,
    });
    tokio::spawn(async move {
        let sent = stack.invoke(node_id, endpoint, OTA_REQUESTOR, "AnnounceOTAProvider".into(), announcement, None);
        match sent.await {
            Ok(_) => tracing::info!("told node {node_id} about version {target}"),
            Err(e) => tracing::warn!("could not tell node {node_id} about version {target}: {}", e.message),
        }
    });
    Ok(json!(update))
}

pub async fn initiate_ota_upload(c: &MatterController, conn: ConnId) -> Result<Value, CommandError> {
    let fail = |message: &str| err(ServerErrorCode::OtaUploadError, message);
    let ota = c.ota().ok_or_else(|| fail("OTA is disabled"))?;
    if !ota.local_images_enabled() {
        return Err(fail("Uploading OTA images requires the server option --enable-test-net-dcl, \
                         without which devices are not offered uploaded images"));
    }
    ota.uploads.initiate(conn)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::api::Controller as _;
    use crate::dcl::{Dcl, DclOptions};
    use crate::ota::{image, Ota, OtaOptions};
    use crate::real::test_rig::*;
    use serde_json::{json, Value};

    /// Node 5 is a lamp on version 1; an image of version 2 is in the store.
    fn ota_rig() -> Rig {
        let mut node = node_record(5);
        node.attributes = json!({"0/40/2": 0xFFF1, "0/40/4": 0x8000, "0/40/9": 1, "0/42/2": 1})
            .as_object().unwrap().clone();
        let r = rig_with_nodes(vec![node, node_record(6)]);
        let dir = r._dir.path();
        let dcl = Arc::new(Dcl::new(DclOptions {
            offline: true, test_url: Some("http://unused".into()), ..Default::default()
        }));
        let ota = Ota::new(dcl.clone(), OtaOptions {
            store: dir.join("ota"), provider_dir: None, staging: dir.join("ota-uploads"),
            upload_max_in_flight: 5, upload_max_size: 1000,
        });
        let staged = dir.join("staged");
        std::fs::write(&staged, image::fake::image(0xFFF1, 0x8000, 2, b"two")).unwrap();
        ota.store_local(&staged).unwrap();
        r.ctrl.set_updates(dcl, Some(Arc::new(ota)));
        for id in [5, 6] { r.ctrl.registry.set_available(id, true); }
        r
    }

    async fn update_error(r: &Rig, args: Value) -> (u16, String) {
        let e = call(r, "update_node", args).await.unwrap_err();
        (e.code.code(), e.details)
    }

    #[tokio::test]
    async fn everything_says_so_when_ota_is_disabled() {
        let r = rig_with_nodes(vec![node_record(5)]);
        for (command, code) in [("check_node_update", 10), ("update_node", 11), ("initiate_ota_upload", 101)] {
            let e = call(&r, command, json!({"node_id": 5, "software_version": 2})).await.unwrap_err();
            assert_eq!((e.code.code(), e.details.as_str()), (code, "OTA is disabled"));
        }
    }

    #[tokio::test]
    async fn checks_only_nodes_that_can_be_updated() {
        let r = ota_rig();
        let v = call(&r, "check_node_update", json!({"node_id": 5})).await.unwrap();
        assert_eq!(v, json!({
            "vid": 0xFFF1, "pid": 0x8000, "software_version": 2, "software_version_string": "2.0",
            "min_applicable_software_version": 0, "max_applicable_software_version": 1,
            "update_source": "local",
        }));
        // No OTA Requestor cluster, and not connected.
        assert_eq!(call(&r, "check_node_update", json!({"node_id": 6})).await.unwrap(), Value::Null);
        r.ctrl.registry.set_available(5, false);
        assert_eq!(call(&r, "check_node_update", json!({"node_id": 5})).await.unwrap(), Value::Null);
        let e = call(&r, "check_node_update", json!({"node_id": 9})).await.unwrap_err();
        assert_eq!((e.code.code(), e.details.as_str()), (5, "Node 9 does not exist"));
    }

    #[tokio::test]
    async fn an_update_is_offered_and_announced() {
        let r = ota_rig();
        let v = call(&r, "update_node", json!({"node_id": 5, "software_version": "2"})).await.unwrap();
        assert_eq!(v["software_version"], 2);
        assert!(r.ctrl.ota().unwrap().offers.query(5, 0xFFF1, 0x8000, 1).is_some());
        tokio::task::yield_now().await;
        assert!(r.stack.calls().iter().any(|c| c == "invoke node=5 0/42 AnnounceOTAProvider timed=None"),
                "{:?}", r.stack.calls());
    }

    #[tokio::test]
    async fn an_update_that_cannot_be_done_is_refused() {
        let r = ota_rig();
        let args = |version: u32| json!({"node_id": 5, "software_version": version});
        assert_eq!(update_error(&r, args(3)).await, (11, "No update available for this node".into()));
        assert_eq!(update_error(&r, args(1)).await,
                   (11, "Node at @1:5 runs version 1, not below the target 1".into()));
        assert_eq!(update_error(&r, json!({"node_id": 6, "software_version": 2})).await,
                   (11, "Node at @1:6 is not currently applicable for OTA updates".into()));
        assert_eq!(update_error(&r, json!({"node_id": 9, "software_version": 2})).await.0, 5);
        assert_eq!(update_error(&r, json!({"node_id": 5})).await.0, 8);

        r.ctrl.registry.with_entry(5, |e| e.record.attributes.insert("0/42/2".into(), json!(4)));
        assert_eq!(update_error(&r, args(2)).await,
                   (11, "Node @1:5 is already in the process of updating (state: 4)".into()));
        r.ctrl.registry.set_available(5, false);
        assert_eq!(update_error(&r, args(2)).await, (11, "Node @1:5 is not connected. Retry later".into()));
        assert!(!r.stack.calls().iter().any(|c| c.starts_with("invoke")));
    }
}
