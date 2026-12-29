//! Registering with battery devices that sleep, so that they tell us when they are
//! awake. What there is to know about them is in [`crate::icd`].
//!
//! Errors that Node leaves to matter.js reach the client with code 0 there, whatever
//! they are, so that is what they have here too.

use std::sync::Arc;

use base64::Engine as _;
use serde_json::{json, Map, Value};
use tokio::sync::broadcast::{self, error::RecvError};

use matter_rs_wire::error::ServerErrorCode;

use crate::api::CommandError;
use crate::commands::{err, invalid, narrow, opt_bool, require_u64};
use crate::endpoints::{self, EndpointChanges};
use crate::icd::{Icd, Wanted, CLUSTER, KEY_LEN};
use crate::real::MatterController;
use crate::stack_api::{AttributePathSpec, Stack, StackError};
use crate::storage::Storage;

/// Vendor ids of the administrators that are known to cope with a LIT device: Apple
/// Keychain, SmartThings and the Open Home Foundation. As in matter.js.
const TRUSTED_VENDORS: [u16; 3] = [0x1384, 0x110a, 0x134b];

/// `IcdManagement.RegisteredClients`.
const REGISTERED_CLIENTS: u32 = 3;

/// The node that a command is for, checked to exist.
fn node_of(c: &MatterController, args: &Map<String, Value>) -> Result<u64, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    Ok(node_id)
}

/// Everything but `get_icd_state` needs a device that has the cluster.
fn sleeper_of(c: &MatterController, args: &Map<String, Value>) -> Result<u64, CommandError> {
    let node_id = node_of(c, args)?;
    if !c.storage.icd().supported(node_id) {
        return Err(failed(format!("Node {node_id} does not support ICD management")));
    }
    Ok(node_id)
}

fn failed(message: impl Into<String>) -> CommandError { err(ServerErrorCode::UnknownError, message) }

fn state(c: &MatterController, node_id: u64) -> Value {
    serde_json::to_value(c.storage.icd().state(node_id)).unwrap()
}

pub async fn get_icd_state(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    Ok(state(c, node_of(c, args)?))
}

pub async fn register_icd(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = sleeper_of(c, args)?;
    let ignored = ignored_vendors(args)?;
    let icd = c.storage.icd();
    let operation = icd.operation(node_id);
    let Ok(_guard) = operation.try_lock() else {
        return Err(failed("ICD client cannot register while another registration change is in progress."));
    };
    if icd.registered(node_id) {
        return Err(failed("ICD client is already registered; unregister first or let key refresh re-key in place."));
    }
    if !icd.subscribed(node_id) {
        return Err(failed("ICD registration requires an active subscription so the peer operating mode is not stale."));
    }
    if !icd.sends_check_ins(node_id) {
        return Err(failed("ICD registration refused: peer does not support the Check-In Protocol (CIP)."));
    }
    if !opt_bool(args, "allow_multi_admin").unwrap_or(false) {
        let fabrics = c.stack.device_fabrics(node_id).await.map_err(|e| failed(e.message))?;
        refuse_other_admins(fabrics.iter().map(|f| f.vendor_id), &ignored)?;
    }
    register(&*c.stack, icd, c.identity.controller_node_id, node_id).await.map_err(|e| failed(e.message))?;
    endpoints::emit_node_updated(&c.registry, &c.events, node_id, &EndpointChanges::default());
    Ok(state(c, node_id))
}

pub async fn unregister_icd(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = sleeper_of(c, args)?;
    if opt_bool(args, "force").unwrap_or(false) {
        // Without waiting for an operation that runs: this is the way out of one that
        // hangs on a device that does not wake up.
        c.storage.icd().forget(node_id);
    } else {
        unregister(c, node_id).await?;
    }
    endpoints::emit_node_updated(&c.registry, &c.events, node_id, &EndpointChanges::default());
    Ok(state(c, node_id))
}

pub async fn resync_icd(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = sleeper_of(c, args)?;
    c.storage.icd().forget(node_id);
    // Replaces the running one. Its new subscription is what makes us register again
    // with a LIT device.
    c.stack.start_supervisor(node_id).await;
    Ok(Value::Null)
}

fn ignored_vendors(args: &Map<String, Value>) -> Result<Vec<u16>, CommandError> {
    match args.get("ignored_vendors") {
        None | Some(Value::Null) => Ok(TRUSTED_VENDORS.to_vec()),
        Some(Value::Array(ids)) => ids.iter()
            .map(|id| narrow(id.as_u64().ok_or_else(|| invalid(format!("invalid vendor id in ignored_vendors: {id}")))?,
                             "ignored_vendors"))
            .collect(),
        Some(v) => Err(invalid(format!("invalid value for ignored_vendors: {v}"))),
    }
}

/// A LIT device is unreachable most of the time for an administrator that does not know
/// how to deal with one. We are among `admins`, hence "more than one".
fn refuse_other_admins(admins: impl Iterator<Item = u16>, ignored: &[u16]) -> Result<(), CommandError> {
    let admins: Vec<u16> = admins.filter(|v| !ignored.contains(v)).collect();
    if admins.len() <= 1 { return Ok(()); }
    let mut vendors: Vec<u16> = Vec::new();
    for v in admins {
        if !vendors.contains(&v) { vendors.push(v); }
    }
    // Clients parse this string. By hand, for the order of its fields.
    Err(err(ServerErrorCode::IcdMultiAdmin, format!(
        "{{\"message\":\"Peer has administrators from other vendors that may not support LIT\",\
         \"admin_vendor_ids\":{}}}", json!(vendors))))
}

/// Give the device a new key to sign its Check-Ins with. The caller holds
/// [`Icd::operation`].
async fn register(stack: &dyn Stack, icd: &Icd, own_node_id: u64, node_id: u64) -> Result<(), StackError> {
    let base64 = &base64::engine::general_purpose::STANDARD;
    let key: [u8; KEY_LEN] = rand::random();
    let mut request = json!({
        "checkInNodeID": own_node_id,
        "monitoredSubject": own_node_id,
        "key": base64.encode(key),
        "clientType": 0, // Permanent
    });
    // Replacing one that ran out. The device checks this unless we are an administrator
    // of it, which we are; it costs nothing to be able to prove it.
    if let Some(old) = icd.key(node_id) { request["verificationKey"] = json!(base64.encode(old)); }

    let response = stack.invoke(node_id, 0, CLUSTER, "registerClient".into(), request, None).await?;
    let counter = response.as_object()
        .and_then(|r| r.iter().find(|(name, _)| name.eq_ignore_ascii_case("icdCounter")))
        .and_then(|(_, v)| v.as_u64())
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| StackError::new(crate::stack_api::StackErrorKind::Sdk,
                                       "RegisterClient returned no ICD counter"))?;
    icd.register(node_id, key, counter);
    tracing::info!("node {node_id}: registered for its Check-Ins");
    Ok(())
}

async fn unregister(c: &MatterController, node_id: u64) -> Result<(), CommandError> {
    let icd = c.storage.icd();
    let operation = icd.operation(node_id);
    let _guard = operation.lock().await;
    let limit = icd.wakes_within(node_id);
    if tokio::time::timeout(limit, icd.until_awake(node_id)).await.is_err() {
        return Err(failed(asleep_message(node_id, limit)));
    }
    // Dropped before the device is told: if that fails it is left with a registration
    // that is no use to it, instead of us with one that it does not have.
    let Some(key) = icd.forget(node_id) else { return Ok(()) };
    let request = json!({
        "checkInNodeID": c.identity.controller_node_id,
        "verificationKey": base64::engine::general_purpose::STANDARD.encode(key),
    });
    c.stack.invoke(node_id, 0, CLUSTER, "unregisterClient".into(), request, None).await
        .map_err(|e| failed(e.message))?;
    tracing::info!("node {node_id}: unregistered from its Check-Ins");
    Ok(())
}

/// What a client is told about a device that did not wake up in time.
pub fn asleep_message(node_id: u64, limit: std::time::Duration) -> String {
    format!("LIT ICD node {node_id} did not wake within {}s", limit.as_secs())
}

/// Register with every device that turns out to be LIT, for as long as the server runs.
/// Without a registration such a device is lost with its first missed report: it sleeps,
/// and does not tell when it wakes up.
///
/// Other administrators are not asked about here. The device is LIT already, whatever
/// they can handle.
pub(crate) async fn register_lit_nodes(
    stack: Arc<dyn Stack>, storage: Arc<Storage>, own_node_id: u64, mut primed: broadcast::Receiver<u64>,
) {
    loop {
        match primed.recv().await {
            Ok(node_id) => {
                let (stack, storage) = (stack.clone(), storage.clone());
                // One that does not answer must not hold up the others.
                tokio::spawn(async move {
                    if let Err(e) = register_if_lit(&*stack, storage.icd(), own_node_id, node_id).await {
                        tracing::warn!(
                            "node {node_id}: could not register for the Check-Ins of this battery device: {}. \
                             Trying again when it reconnects",
                            e.message
                        );
                    }
                });
            }
            Err(RecvError::Lagged(n)) => tracing::debug!("missed {n} nodes to register with"),
            Err(RecvError::Closed) => return,
        }
    }
}

async fn register_if_lit(
    stack: &dyn Stack, icd: &Icd, own_node_id: u64, node_id: u64,
) -> Result<(), StackError> {
    if icd.wanted(node_id) == Wanted::No { return Ok(()); }
    let operation = icd.operation(node_id);
    let Ok(_guard) = operation.try_lock() else { return Ok(()) };
    match icd.wanted(node_id) {
        Wanted::No => return Ok(()),
        Wanted::Yes => {}
        Wanted::IfOthersAre => {
            let clients = [AttributePathSpec {
                endpoint: Some(0), cluster: Some(CLUSTER), attribute: Some(REGISTERED_CLIENTS),
            }];
            // Not fabric filtered: it is about the registrations of others.
            let read = stack.read_attributes(node_id, clients.to_vec(), false).await?;
            if !read.iter().any(|(_, v)| v.as_array().is_some_and(|l| !l.is_empty())) { return Ok(()); }
        }
    }
    register(stack, icd, own_node_id, node_id).await
}

#[cfg(test)]
mod tests {
    use crate::api::Controller;
    use crate::real::test_rig::*;
    use crate::stack_api::{DeviceFabric, StackError, StackErrorKind, StackEvent};
    use serde_json::{json, Value};
    use std::time::Duration;

    const CHECK_INS: u64 = 1;
    const LIT: u64 = 4;
    const DYNAMIC: u64 = 8;

    fn sleeper(features: u64, mode: u64) -> crate::storage::NodeRecord {
        let mut rec = node_record(5);
        rec.attributes = json!({
            "0/40/21": 0x0104_0000, "0/70/0": 3600, "0/70/1": 1000, "0/70/2": 5000,
            "0/70/8": mode, "0/70/65532": features,
        }).as_object().unwrap().clone();
        rec
    }

    /// A SIT device that can send Check-Ins, with a subscription.
    fn subscribed_rig() -> (Rig, crate::icd::SubscriptionHeld) {
        let r = rig_with_nodes(vec![sleeper(CHECK_INS, 0)]);
        let held = r.ctrl.storage.icd().hold_subscription(5);
        (r, held)
    }

    fn accept_registration(r: &Rig, counter: u64) {
        *r.stack.invoke_response.lock().unwrap() = Some(Ok(json!({"ICDCounter": counter})));
    }

    fn admins(r: &Rig, vendors: &[u16]) {
        *r.stack.fabrics_response.lock().unwrap() = Some(Ok(vendors.iter().map(|v| DeviceFabric {
            fabric_id: 1, vendor_id: *v, fabric_index: 1, fabric_label: String::new(),
        }).collect()));
    }

    #[tokio::test]
    async fn a_node_without_the_cluster() {
        let r = rig_with_nodes(vec![node_record(5)]);
        assert_eq!(call(&r, "get_icd_state", json!({"node_id": 5})).await.unwrap(), json!({
            "supported": false, "lit_supported": false, "registered": false, "operating_mode": null,
            "awake": null, "available": null, "next_expected_checkin": null,
        }));
        for command in ["register_icd", "unregister_icd", "resync_icd"] {
            let e = call(&r, command, json!({"node_id": 5})).await.unwrap_err();
            assert_eq!((e.code.code(), &*e.details), (0, "Node 5 does not support ICD management"), "{command}");
        }
        let e = call(&r, "get_icd_state", json!({"node_id": 9})).await.unwrap_err();
        assert_eq!((e.code.code(), &*e.details), (5, "Node 9 does not exist"));
    }

    #[tokio::test]
    async fn register_announces_the_node_and_answers_with_the_state() {
        let (r, _held) = subscribed_rig();
        let mut events = r.ctrl.subscribe_events();
        accept_registration(&r, 100);
        let v = call(&r, "register_icd", json!({"node_id": 5})).await.unwrap();
        assert_eq!(v, json!({
            "supported": true, "lit_supported": false, "registered": true, "operating_mode": "SIT",
            "awake": true, "available": true, "next_expected_checkin": null,
        }));
        assert_eq!(events.recv().await.unwrap().event, "node_updated");
        assert_eq!(r.stack.calls().iter().filter(|c| c.contains("registerClient")).count(), 1);

        let e = call(&r, "register_icd", json!({"node_id": 5})).await.unwrap_err();
        assert!(e.code.code() == 0 && e.details.contains("already registered"), "{e:?}");
    }

    #[tokio::test]
    async fn register_needs_a_subscription_and_check_ins() {
        let r = rig_with_nodes(vec![sleeper(0, 0)]);
        let e = call(&r, "register_icd", json!({"node_id": 5})).await.unwrap_err();
        assert!(e.code.code() == 0 && e.details.contains("active subscription"), "{e:?}");
        let _held = r.ctrl.storage.icd().hold_subscription(5);
        let e = call(&r, "register_icd", json!({"node_id": 5})).await.unwrap_err();
        assert!(e.code.code() == 0 && e.details.contains("(CIP)"), "{e:?}");
    }

    #[tokio::test]
    async fn a_device_that_refuses_leaves_no_registration() {
        let (r, _held) = subscribed_rig();
        *r.stack.invoke_response.lock().unwrap() =
            Some(Err(StackError::new(StackErrorKind::Sdk, "ResourceExhausted")));
        let e = call(&r, "register_icd", json!({"node_id": 5})).await.unwrap_err();
        assert_eq!((e.code.code(), &*e.details), (0, "ResourceExhausted"));
        assert_eq!(call(&r, "get_icd_state", json!({"node_id": 5})).await.unwrap()["registered"], false);
    }

    #[tokio::test]
    async fn other_administrators_are_refused_unless_allowed() {
        let (r, _held) = subscribed_rig();
        let register = |args: Value| {
            let mut args = args;
            args["node_id"] = json!(5);
            args
        };
        admins(&r, &[0xFFF1, 0x6006, 0x6006, 0x1384]);
        let e = call(&r, "register_icd", register(json!({}))).await.unwrap_err();
        assert_eq!(e.code.code(), 100);
        assert_eq!(e.details, "{\"message\":\"Peer has administrators from other vendors that may not \
                               support LIT\",\"admin_vendor_ids\":[65521,24582]}");

        // Only us and one that is trusted.
        admins(&r, &[0xFFF1, 0x1384]);
        accept_registration(&r, 1);
        assert!(call(&r, "register_icd", register(json!({}))).await.is_ok());
        r.ctrl.storage.icd().forget(5);

        // A list of the client replaces the trusted ones.
        admins(&r, &[0xFFF1, 0x1384]);
        let e = call(&r, "register_icd", register(json!({"ignored_vendors": [0x6006]}))).await.unwrap_err();
        assert_eq!(e.code.code(), 100);

        accept_registration(&r, 1);
        assert!(call(&r, "register_icd", register(json!({"allow_multi_admin": true}))).await.is_ok());
        let e = call(&r, "register_icd", register(json!({"ignored_vendors": [70000]}))).await.unwrap_err();
        assert_eq!(e.code.code(), 8);
    }

    #[tokio::test]
    async fn unregister_tells_the_device_and_force_does_not() {
        for (force, told) in [(false, 1), (true, 0)] {
            let (r, _held) = subscribed_rig();
            accept_registration(&r, 1);
            call(&r, "register_icd", json!({"node_id": 5})).await.unwrap();
            let mut events = r.ctrl.subscribe_events();
            let v = call(&r, "unregister_icd", json!({"node_id": 5, "force": force})).await.unwrap();
            assert_eq!(v["registered"], false);
            assert_eq!(events.recv().await.unwrap().event, "node_updated");
            assert_eq!(r.stack.calls().iter().filter(|c| c.contains("unregisterClient")).count(), told);
        }
    }

    #[tokio::test]
    async fn unregister_drops_our_side_even_if_the_device_objects() {
        let (r, _held) = subscribed_rig();
        accept_registration(&r, 1);
        call(&r, "register_icd", json!({"node_id": 5})).await.unwrap();
        *r.stack.invoke_response.lock().unwrap() = Some(Err(StackError::new(StackErrorKind::Sdk, "NotFound")));
        assert!(call(&r, "unregister_icd", json!({"node_id": 5})).await.is_err());
        assert_eq!(call(&r, "get_icd_state", json!({"node_id": 5})).await.unwrap()["registered"], false);
    }

    #[tokio::test(start_paused = true)]
    async fn unregister_gives_up_on_a_device_that_does_not_wake_and_force_works_meanwhile() {
        let r = rig_with_nodes(vec![sleeper(CHECK_INS | LIT, 1)]);
        r.ctrl.storage.icd().register(5, [1; 16], 1);
        tokio::time::advance(Duration::from_secs(10)).await;
        let e = call(&r, "unregister_icd", json!({"node_id": 5})).await.unwrap_err();
        assert_eq!((e.code.code(), &*e.details), (0, "LIT ICD node 5 did not wake within 3610s"));
        assert_eq!(call(&r, "get_icd_state", json!({"node_id": 5})).await.unwrap()["registered"], true);

        let (waiting, force) = tokio::join!(
            call(&r, "unregister_icd", json!({"node_id": 5})),
            async {
                tokio::task::yield_now().await;
                call(&r, "unregister_icd", json!({"node_id": 5, "force": true})).await
            },
        );
        assert!(waiting.is_ok() && force.is_ok());
        assert!(!r.stack.calls().iter().any(|c| c.contains("unregisterClient")), "nothing left to unregister");
    }

    #[tokio::test]
    async fn resync_forgets_and_resubscribes() {
        let (r, _held) = subscribed_rig();
        accept_registration(&r, 1);
        call(&r, "register_icd", json!({"node_id": 5})).await.unwrap();
        let before = r.stack.calls().iter().filter(|c| *c == "start_supervisor 5").count();
        assert_eq!(call(&r, "resync_icd", json!({"node_id": 5})).await.unwrap(), Value::Null);
        assert_eq!(call(&r, "get_icd_state", json!({"node_id": 5})).await.unwrap()["registered"], false);
        assert!(r.stack.calls().iter().filter(|c| *c == "start_supervisor 5").count() > before);
    }

    // ------------------------------------------------------------ on our own accord

    /// Prime node 5 with the attributes of `rec`, and wait until that was dealt with.
    async fn prime(r: &Rig, rec: &crate::storage::NodeRecord) {
        r._stack_tx.send(StackEvent::PrimingSnapshot {
            node_id: 5, attributes: rec.attributes.clone().into_iter().collect() }).unwrap();
        for _ in 0..50 { tokio::time::sleep(Duration::from_millis(1)).await; }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lit_device_is_registered_with_once_it_is_subscribed_to() {
        let rec = sleeper(CHECK_INS | LIT, 1);
        let r = rig_with_nodes(vec![rec.clone()]);
        // It refuses the first time; the next subscription is the next chance.
        *r.stack.invoke_response.lock().unwrap() = Some(Err(StackError::new(StackErrorKind::Timeout, "no answer")));
        prime(&r, &rec).await;
        assert!(!r.ctrl.storage.icd().registered(5));
        accept_registration(&r, 7);
        prime(&r, &rec).await;
        assert!(r.ctrl.storage.icd().registered(5));
        // Registered now, so there is nothing left to do.
        prime(&r, &rec).await;
        assert_eq!(r.stack.calls().iter().filter(|c| c.contains("registerClient")).count(), 2);
        assert!(!r.stack.calls().iter().any(|c| c.contains("device_fabrics")), "other admins do not matter");
    }

    #[tokio::test(start_paused = true)]
    async fn a_sit_device_is_left_alone_unless_others_may_turn_it_lit() {
        let rec = sleeper(CHECK_INS | LIT, 0);
        let r = rig_with_nodes(vec![rec.clone()]);
        prime(&r, &rec).await;
        assert!(!r.stack.calls().iter().any(|c| c.contains("70")), "{:?}", r.stack.calls());

        let rec = sleeper(CHECK_INS | LIT | DYNAMIC, 0);
        *r.stack.read_response.lock().unwrap() = Some(Ok(vec![("0/70/3".into(), json!([]))]));
        prime(&r, &rec).await;
        assert!(!r.ctrl.storage.icd().registered(5));
        *r.stack.read_response.lock().unwrap() = Some(Ok(vec![("0/70/3".into(), json!([{"1": 9, "2": 9}]))]));
        accept_registration(&r, 7);
        prime(&r, &rec).await;
        assert!(r.ctrl.storage.icd().registered(5));
    }

    #[tokio::test]
    async fn removing_a_node_removes_its_key() {
        let (r, _held) = subscribed_rig();
        accept_registration(&r, 1);
        call(&r, "register_icd", json!({"node_id": 5})).await.unwrap();
        let file = r._dir.path().join("icd/5.json");
        assert!(file.exists());
        call(&r, "remove_node", json!({"node_id": 5})).await.unwrap();
        assert!(!file.exists());
        // One that was on its way when the node was removed.
        r.ctrl.storage.icd().register(5, [1; 16], 1);
        assert!(!file.exists());
    }
}
