//! Commissioning and discovery command family: PASE commissioning over a
//! pairing code or on-network filter, opening a commissioning window, and
//! mDNS discovery of commissionable devices.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use serde_json::{json, Map, Value};

use matter_rs_wire::error::ServerErrorCode;
use matter_rs_wire::node::CommissionableNodeData;

use crate::addr::split_ip_port;
use crate::api::CommandError;
use crate::commands::{err, invalid, narrow, opt_str, opt_u64, opt_u64_strict, require_u64, stack_err};
use crate::real::MatterController;
use crate::stack_api::{
    BluetoothSupport, CommissionFailure, CommissionRequest, CommissionableTxt, NetworkCredentials, PaseTarget,
    StackError, StackErrorKind,
};
use crate::storage::{allocate_node_id, format_node_date, ConfigData, NodeRecord};

/// A failed commission or its follow-up interview, as the client sees it.
///
/// The codes and reasons are those of matterjs-server (`commissionFailureOf`): a
/// code or argument that is no good is 8, any other failure is 1, also when no
/// device was found, and the `reason` tells those apart. The two messages that say
/// what to do about it stand on their own, the others get a prefix, because that is
/// the string HA surfaces.
pub fn commission_failed(e: StackError) -> CommandError {
    let code = match e.kind {
        StackErrorKind::InvalidArguments => ServerErrorCode::InvalidArguments,
        _ => ServerErrorCode::NodeCommissionFailed,
    };
    let reason = match e.reason {
        Some(CommissionFailure::NotDiscovered) => "not-discovered",
        Some(CommissionFailure::PasscodeMismatch) => "passcode-mismatch",
        Some(CommissionFailure::InvalidPayload) => "invalid-payload",
        Some(CommissionFailure::Timeout) => "timeout",
        None if e.kind == StackErrorKind::Timeout => "timeout",
        None => "other",
    };
    let details = match e.reason {
        Some(CommissionFailure::PasscodeMismatch | CommissionFailure::InvalidPayload) => e.message,
        _ => format!("Commission failed: {}", e.message),
    };
    let mut failed = err(code, details);
    // Arguments other than the code carry no reason.
    if code == ServerErrorCode::NodeCommissionFailed || e.reason.is_some() {
        failed.extra.reason = Some(reason);
    }
    failed
}

/// The longest `discovery_timeout_s`, 48 hours: what an extended discovery takes at most.
const MAX_DISCOVERY_TIMEOUT_S: f64 = 172_800.0;

fn discovery_timeout(args: &Map<String, Value>) -> Result<Option<Duration>, CommandError> {
    let stated = match args.get("discovery_timeout_s") {
        None | Some(Value::Null) => return Ok(None),
        Some(stated) => stated,
    };
    stated.as_f64()
        .filter(|s| *s > 0.0 && *s <= MAX_DISCOVERY_TIMEOUT_S)
        .map(|s| Some(Duration::from_secs_f64(s)))
        .ok_or_else(|| {
            let stated = stated.as_str().map_or_else(|| stated.to_string(), String::from);
            invalid(format!("discovery_timeout_s must be a number of seconds above 0 and at most \
                             {MAX_DISCOVERY_TIMEOUT_S}, got {stated}"))
        })
}

/// Shared commission -> interview -> persist -> supervise flow, used by both
/// `commission_with_code` and `commission_on_network`. Holds `alloc_lock` for
/// the whole flow: it serializes node-id allocation the same way Node's
/// mutex does, and PASE commissioning serializes upstream anyway.
///
/// `bluetooth` is `Some` if the device may be looked for over Bluetooth as well.
async fn do_commission(
    c: &MatterController,
    target: PaseTarget,
    discovery_timeout: Option<Duration>,
    bluetooth: Option<NetworkCredentials>,
) -> Result<Value, CommandError> {
    let _guard = c.alloc_lock.lock().await;

    // Allocate + persist the node id BEFORE commissioning. `update_config`
    // serializes the whole read-modify-write itself, so `alloc_lock` is no longer
    // what keeps two allocations apart — it still is what keeps two PASE flows
    // apart. A persistence failure is logged inside `update_config` and does not
    // abort the flow: the id is reserved in memory for the rest of this run
    // (`registry.contains` sees it once the node is inserted), and refusing to
    // commission because config.json could not be rewritten would be a worse
    // trade on a homelab disk that just filled up.
    let (node_id, _persisted) = c.update_config(|cfg| {
        allocate_node_id(cfg, |id| c.registry.contains(id) || id == c.identity.controller_node_id)
    }).await;
    let fabric_label = c.config_snapshot().fabric_label;

    let req = CommissionRequest { node_id, target, fabric_label, discovery_timeout, bluetooth };
    let outcome = c.stack.commission(req).await.map_err(commission_failed)?;

    let attributes = match c.stack.interview(node_id).await {
        Ok(a) => a,
        Err(e) => {
            // Undone rather than kept with empty attributes: until an interview
            // succeeds HA has no device for such a node, so nobody could see it
            // there, let alone remove it, whereas a failed commissioning can simply
            // be retried. (Node has no separate interview step that can fail here.)
            if let Err(cleanup) = c.stack.remove_device_fabric(node_id, outcome.device_fabric_index).await {
                tracing::warn!(
                    "node {node_id} was commissioned but its interview failed ({}), and removing it from \
                     our fabric failed too ({}); it still holds fabric index {} while this server has no \
                     record of it, so it may need a factory reset before it can be commissioned again",
                    e.message, cleanup.message, outcome.device_fabric_index
                );
            }
            return Err(commission_failed(e));
        }
    };

    let now = format_node_date(std::time::SystemTime::now());
    let (ip, _port) = split_ip_port(&outcome.address);
    let record = NodeRecord {
        node_id,
        date_commissioned: now.clone(),
        last_interview: now,
        device_fabric_index: outcome.device_fabric_index,
        addresses: vec![ip],
        attributes: attributes.into_iter().collect(),
    };
    c.registry.insert(record.clone());
    if let Err(e) = c.storage.save_node(&record) {
        tracing::error!("persist node {node_id}: {e}");
    }

    let node_data = c.registry.node_data(node_id).ok_or_else(|| {
        err(ServerErrorCode::SdkStackError, "node vanished immediately after commissioning (internal error)")
    })?;
    let value = serde_json::to_value(&node_data).unwrap();
    let _ = c.events.send(matter_rs_wire::envelope::EventMessage {
        event: "node_added".into(),
        data: value.clone(),
    });
    c.stack.start_supervisor(node_id).await;
    Ok(value)
}

pub async fn commission_with_code(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let timeout = discovery_timeout(args)?;
    let code = opt_str(args, "code").unwrap_or("");
    if code.is_empty() {
        return Err(invalid("No pairing code provided"));
    }
    let credentials = stored_credentials(&c.config_snapshot(), args)?;
    let network_only = args.get("network_only").and_then(Value::as_bool).unwrap_or(false);
    let bluetooth = (!network_only && c.stack.bluetooth() != BluetoothSupport::None).then_some(credentials);
    do_commission(c, PaseTarget::Code { code: code.to_string() }, timeout, bluetooth).await
}

/// The stored credentials that `wifi_credentials_id` and `thread_dataset_id` name,
/// or the default ones. Naming one that does not exist is an error, also where it
/// would not be used; an empty one is as good as none.
fn stored_credentials(cfg: &ConfigData, args: &Map<String, Value>) -> Result<NetworkCredentials, CommandError> {
    let wifi_id = opt_str(args, "wifi_credentials_id");
    let thread_id = opt_str(args, "thread_dataset_id");
    let wifi = cfg.wifi_credentials.get(wifi_id.unwrap_or("default"));
    let thread = cfg.thread_datasets.get(thread_id.unwrap_or("default"));
    match (wifi_id, thread_id) {
        (Some(id), _) if wifi.is_none() => Err(invalid(format!("Unknown wifi_credentials_id: {id}"))),
        (_, Some(id)) if thread.is_none() => Err(invalid(format!("Unknown thread_dataset_id: {id}"))),
        _ => Ok(NetworkCredentials {
            wifi: wifi.filter(|w| !w.ssid.is_empty() && !w.password.is_empty()).cloned(),
            thread_dataset: thread.filter(|t| !t.is_empty()).cloned(),
        }),
    }
}

/// Where to commission for a client-supplied `ip_addr`, or `None` to discover the
/// device instead. That is Node's answer to a link-local address (with or without
/// a zone id): it may well come from a phone, whose `%eth0` means nothing here.
///
/// Through `SocketAddr` rather than `format!("{ip_addr}:5540")`, which for an IPv6
/// address yields `fd12::5:5540`: no brackets, so no longer an address and a port.
fn commissionee_addr(ip_addr: &str) -> Result<Option<SocketAddr>, CommandError> {
    if ip_addr.is_empty() || ip_addr.to_ascii_lowercase().starts_with("fe80") {
        return Ok(None);
    }
    // Only a link-local address needs its zone id, so drop it from any other.
    let bare = ip_addr.split('%').next().unwrap_or(ip_addr);
    let ip: IpAddr = bare.parse().map_err(|e| invalid(format!("invalid ip_addr {ip_addr:?}: {e}")))?;
    Ok(Some(SocketAddr::new(ip, 5540)))
}

pub async fn commission_on_network(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let passcode: u32 = narrow(
        opt_u64(args, "setup_pin_code").ok_or_else(|| invalid("No passcode provided"))?,
        "setup_pin_code",
    )?;
    let timeout = discovery_timeout(args)?;
    let filter_type = opt_u64(args, "filter_type");
    let filter = opt_u64(args, "filter");

    // Each filter is narrowed to the width mDNS actually advertises it in, so an
    // out-of-range value is rejected instead of silently discovering a different
    // device (`filter: 256` as a short discriminator used to mean 0).
    let (mut short_discriminator, mut long_discriminator, mut vendor_id, mut device_type) = (None, None, None, None);
    match filter_type {
        Some(1) => {
            let f = filter.ok_or_else(|| invalid("filter required for filter_type 1 (short discriminator)"))?;
            short_discriminator = Some(narrow::<u8>(f, "filter (short discriminator)")?);
        }
        Some(2) => {
            let f = filter.ok_or_else(|| invalid("filter required for filter_type 2 (long discriminator)"))?;
            long_discriminator = Some(narrow::<u16>(f, "filter (long discriminator)")?);
        }
        Some(3) => {
            let f = filter.ok_or_else(|| invalid("filter required for filter_type 3 (vendor ID)"))?;
            vendor_id = Some(narrow::<u16>(f, "filter (vendor ID)")?);
        }
        Some(4) => {
            let f = filter.ok_or_else(|| invalid("filter required for filter_type 4 (device type)"))?;
            device_type = Some(narrow::<u32>(f, "filter (device type)")?);
        }
        _ => {}
    }

    let on_network =
        PaseTarget::OnNetwork { passcode, long_discriminator, short_discriminator, vendor_id, device_type };
    let target = match opt_str(args, "ip_addr").map(commissionee_addr).transpose()?.flatten() {
        Some(addr) => PaseTarget::Address { passcode, addr: addr.to_string(), otherwise: Box::new(on_network) },
        None => on_network,
    };
    do_commission(c, target, timeout, None).await
}

pub async fn open_commissioning_window(c: &MatterController, args: &Map<String, Value>) -> Result<Value, CommandError> {
    let node_id = require_u64(args, "node_id")?;
    c.ensure_node(node_id)?;
    // iteration/option/discriminator accepted-and-ignored (Node behavior).
    // 65536 used to truncate to 0, i.e. a window closing the instant it opened.
    let timeout: u16 = narrow(opt_u64_strict(args, "timeout")?.unwrap_or(300), "timeout")?;
    let info = c
        .stack
        .open_commissioning_window(node_id, timeout)
        .await
        .map_err(|e| stack_err(ServerErrorCode::SdkStackError, e))?;
    Ok(json!({
        "setup_pin_code": info.setup_pin_code,
        "setup_manual_code": info.setup_manual_code,
        "setup_qr_code": info.setup_qr_code,
        "discriminator": info.discriminator,
        "vendor_id": info.vendor_id,
        "product_id": info.product_id,
        "commissioning_timeout": timeout,
    }))
}

pub async fn discover(c: &MatterController, _args: &Map<String, Value>) -> Result<Value, CommandError> {
    let devices = c
        .stack
        .browse_commissionable(3000)
        .await
        .map_err(|e| stack_err(ServerErrorCode::SdkStackError, e))?;
    let out: Vec<Value> = devices
        .into_iter()
        .map(|d| {
            let (addresses, ports): (Vec<String>, Vec<Option<u16>>) =
                d.addresses.iter().map(|a| split_ip_port(a)).unzip();
            // The browse asks for devices in commissioning mode only, so that much is
            // known without the TXT record too. The other defaults are Node's.
            let txt = d.txt.unwrap_or_else(|| CommissionableTxt { commissioning_mode: Some(1), ..Default::default() });
            serde_json::to_value(CommissionableNodeData {
                instance_name: Some(d.instance_name),
                host_name: "000000000000".into(),
                port: ports.first().copied().flatten(),
                long_discriminator: Some(txt.discriminator.unwrap_or(0)),
                vendor_id: txt.vendor_id.map_or(-1, i32::from),
                product_id: txt.product_id.map_or(-1, i32::from),
                commissioning_mode: txt.commissioning_mode.unwrap_or(0),
                device_type: Some(txt.device_type.unwrap_or(0)),
                device_name: Some(txt.device_name.unwrap_or_default()),
                pairing_instruction: Some(txt.pairing_instruction.unwrap_or_default()),
                pairing_hint: txt.pairing_hint.map_or(-1, i64::from),
                mrp_retry_interval_idle: txt.session_idle_interval_ms,
                mrp_retry_interval_active: txt.session_active_interval_ms,
                supports_tcp: txt.tcp_server,
                addresses,
                rotating_id: Some(txt.rotating_id.unwrap_or_default()),
            })
            .unwrap()
        })
        .collect();
    Ok(Value::Array(out))
}

#[cfg(test)]
mod tests {
    use crate::real::test_rig::*;
    use crate::stack_api::{CommissionOutcome, WindowInfo};
    use serde_json::json;

    #[tokio::test]
    async fn commission_with_code_full_flow() {
        use crate::api::Controller;
        let r = rig();
        *r.stack.commission_response.lock().unwrap() =
            Some(Ok(CommissionOutcome { device_fabric_index: 3, address: "192.168.1.60:5540".into() }));
        *r.stack.interview_response.lock().unwrap() =
            Some(Ok([("0/40/2".to_string(), json!(65521))].into()));
        let mut events = r.ctrl.subscribe_events();
        let v = call(&r, "commission_with_code", json!({"code": "MT:TEST"})).await.unwrap();
        assert_eq!(v["node_id"], 1);
        assert_eq!(v["available"], false); // available flips when the supervisor connects
        assert_eq!(v["attributes"]["0/40/2"], 65521);
        let ev = events.recv().await.unwrap();
        assert_eq!(ev.event, "node_added");
        assert_eq!(ev.data["node_id"], 1);
        assert!(r.stack.calls().contains(&"start_supervisor 1".to_string()));
        // node id advanced + persisted
        let e = call(&r, "get_node", json!({"node_id": 1})).await;
        assert!(e.is_ok());
    }

    /// The credentials go to the stack only when it may use Bluetooth.
    #[tokio::test]
    async fn commission_with_code_offers_the_stored_credentials_over_bluetooth() {
        use crate::stack_api::BluetoothSupport;
        let r = rig();
        call(&r, "set_wifi_credentials", json!({"ssid": "home", "credentials": "secret"})).await.unwrap();
        call(&r, "set_thread_dataset", json!({"dataset": "0e08"})).await.unwrap();
        let code = json!({"code": "MT:TEST"});
        let offered = || r.stack.commission_bluetooth.lock().unwrap().clone();

        call(&r, "commission_with_code", code.clone()).await.unwrap_err();
        assert!(offered().is_none(), "no Bluetooth");

        *r.stack.bluetooth.lock().unwrap() = BluetoothSupport::Proxy;
        call(&r, "commission_with_code", code).await.unwrap_err();
        let credentials = offered().unwrap();
        let wifi = credentials.wifi.as_ref().unwrap();
        assert_eq!((wifi.ssid.as_str(), wifi.password.as_str()), ("home", "secret"));
        assert_eq!(credentials.thread_dataset.as_deref(), Some("0e08"));
        let debug = format!("{credentials:?}");
        assert!(!debug.contains("secret") && !debug.contains("0e08"), "{debug}");

        call(&r, "commission_with_code", json!({"code": "MT:TEST", "network_only": true})).await.unwrap_err();
        assert!(offered().is_none(), "network_only");
        call(&r, "commission_on_network", json!({"setup_pin_code": 20202021})).await.unwrap_err();
        assert!(offered().is_none(), "commission_on_network");
    }

    #[tokio::test]
    async fn an_unknown_credentials_id_is_invalid_arguments() {
        let r = rig();
        for (key, network_only) in [("wifi_credentials_id", false), ("thread_dataset_id", true)] {
            let args = json!({"code": "MT:TEST", key: "nope", "network_only": network_only});
            let e = call(&r, "commission_with_code", args).await.unwrap_err();
            assert_eq!((e.code.code(), e.details), (8, format!("Unknown {key}: nope")));
        }
        assert!(r.stack.calls().iter().all(|c| !c.starts_with("commission")));
    }

    /// Task 19's live-device finding: rs-matter hands back an IPv6 peer as
    /// `"[fe80::1%14]:5540"`, and the brackets used to survive into the persisted
    /// record — so once `get_node_ip_addresses` cut the scope id off at `%`, a
    /// client got the unclosed literal `"[fe80::1"` and `ping_node` got something
    /// `ping6` refuses. Asserted end-to-end (commission -> record -> command)
    /// rather than only on the splitter, because the splitter's output is only
    /// wrong in the way that matters once a reader trims it.
    #[tokio::test]
    async fn a_commissioned_ipv6_peer_is_recorded_without_its_brackets() {
        let r = rig();
        *r.stack.commission_response.lock().unwrap() = Some(Ok(CommissionOutcome {
            device_fabric_index: 1,
            address: "[fe80::87f:8d29:2561:f7fb%14]:5540".into(),
        }));
        *r.stack.interview_response.lock().unwrap() = Some(Ok(Default::default()));
        call(&r, "commission_with_code", json!({"code": "MT:TEST"})).await.unwrap();

        // No live addresses: a restarted process only has the stored record, which
        // is exactly the case that exposed this.
        *r.stack.addresses_response.lock().unwrap() = Some(Ok(vec![]));
        let v = call(&r, "get_node_ip_addresses", json!({"node_id": 1})).await.unwrap();
        assert_eq!(v, json!(["fe80::87f:8d29:2561:f7fb"]));
        *r.stack.addresses_response.lock().unwrap() = Some(Ok(vec![]));
        let v = call(&r, "get_node_ip_addresses", json!({"node_id": 1, "scoped": true})).await.unwrap();
        assert_eq!(v, json!(["fe80::87f:8d29:2561:f7fb%14"]));
    }

    // The per-form unit test for the splitter moved with the function itself, to
    // `crate::addr`. The end-to-end case above is the one that belongs here.

    #[tokio::test]
    async fn commission_with_code_empty_code() {
        let r = rig();
        let e = call(&r, "commission_with_code", json!({"code": ""})).await.unwrap_err();
        assert_eq!(e.code.code(), 8);
        assert_eq!(e.details, "No pairing code provided");
    }

    #[tokio::test]
    async fn commission_failure_maps_to_code_1() {
        let r = rig();
        *r.stack.commission_response.lock().unwrap() = Some(Err(crate::stack_api::StackError::new(
            crate::stack_api::StackErrorKind::Busy,
            "device is busy (previous commissioning attempt may hold its failsafe for ~60s)")));
        let e = call(&r, "commission_with_code", json!({"code": "MT:TEST"})).await.unwrap_err();
        assert_eq!(e.code.code(), 1);
        assert!(e.details.starts_with("Commission failed: "));
        assert!(e.details.contains("busy"));
    }

    /// The code and `reason` a client gets for each way commissioning can fail.
    #[test]
    fn a_failed_commission_says_why() {
        use crate::stack_api::{CommissionFailure::{InvalidPayload, NotDiscovered, PasscodeMismatch}, StackError, StackErrorKind::*};
        let prefixed = "Commission failed: nope";
        for (kind, reason, code, expected, details) in [
            (NodeUnreachable, Some(NotDiscovered), 1, Some("not-discovered"), prefixed),
            (Sdk, Some(PasscodeMismatch), 1, Some("passcode-mismatch"), "nope"),
            (InvalidArguments, Some(InvalidPayload), 8, Some("invalid-payload"), "nope"),
            (InvalidArguments, None, 8, None, prefixed),
            (Timeout, None, 1, Some("timeout"), prefixed),
            // The device was there: only its new operational address was not.
            (NodeUnreachable, None, 1, Some("other"), prefixed),
            (Sdk, None, 1, Some("other"), prefixed),
            (Busy, None, 1, Some("other"), prefixed),
        ] {
            let e = StackError { reason, ..StackError::new(kind, "nope") };
            let e = super::commission_failed(e);
            assert_eq!((e.code.code(), e.extra.reason, e.details.as_str()), (code, expected, details), "for {kind:?}");
        }
    }

    #[tokio::test]
    async fn discovery_timeout_reaches_the_stack_or_is_refused() {
        for (command, args) in [
            ("commission_with_code", json!({"code": "MT:TEST"})),
            ("commission_on_network", json!({"setup_pin_code": 20202021})),
        ] {
            let with = |timeout: serde_json::Value| {
                let mut args = args.clone();
                args["discovery_timeout_s"] = timeout;
                args
            };
            let r = rig();
            for (bad, shown) in [(json!(0), "0"), (json!(-1), "-1"), (json!(172_801), "172801"), (json!("5"), "5")] {
                let e = call(&r, command, with(bad)).await.unwrap_err();
                assert_eq!(e.code.code(), 8);
                assert_eq!(e.details, format!(
                    "discovery_timeout_s must be a number of seconds above 0 and at most 172800, got {shown}"));
            }
            assert!(!r.stack.calls().iter().any(|c| c.starts_with("commission")));
            for (good, expected) in [(json!(2.5), "within=2.5s "), (json!(172_800), "within=172800s "), (json!(null), "node_id=3 ")] {
                let _ = call(&r, command, with(good)).await;
                let calls = r.stack.calls();
                let last = calls.iter().rfind(|c| c.starts_with("commission")).unwrap();
                assert!(last.contains(expected), "{last}");
            }
        }
    }

    #[tokio::test]
    async fn commission_interview_failure_removes_fabric_and_maps_to_code_1() {
        let r = rig();
        *r.stack.commission_response.lock().unwrap() =
            Some(Ok(CommissionOutcome { device_fabric_index: 7, address: "192.168.1.60:5540".into() }));
        *r.stack.interview_response.lock().unwrap() = Some(Err(crate::stack_api::StackError::new(
            crate::stack_api::StackErrorKind::Timeout, "interview timed out")));
        let e = call(&r, "commission_with_code", json!({"code": "MT:TEST"})).await.unwrap_err();
        assert_eq!(e.code.code(), 1);
        assert!(e.details.starts_with("Commission failed: "));
        assert!(e.details.contains("interview timed out"));
        assert!(r.stack.calls().iter().any(|c| c == "remove_device_fabric node=1 idx=7"));
        // best-effort cleanup only: the node must NOT have been registered
        let e2 = call(&r, "get_node", json!({"node_id": 1})).await.unwrap_err();
        assert_eq!(e2.code.code(), 5);
    }

    /// The client needs the reason commissioning failed, not that of the cleanup
    /// after it (which is logged).
    #[tokio::test]
    async fn a_failed_cleanup_does_not_hide_the_interview_error() {
        use crate::stack_api::{StackError, StackErrorKind};
        let r = rig();
        *r.stack.commission_response.lock().unwrap() =
            Some(Ok(CommissionOutcome { device_fabric_index: 7, address: "192.168.1.60:5540".into() }));
        *r.stack.interview_response.lock().unwrap() =
            Some(Err(StackError::new(StackErrorKind::Timeout, "interview timed out")));
        *r.stack.remove_fabric_response.lock().unwrap() =
            Some(Err(StackError::new(StackErrorKind::NodeUnreachable, "gone")));
        let e = call(&r, "commission_with_code", json!({"code": "MT:TEST"})).await.unwrap_err();
        assert_eq!(e.code.code(), 1);
        assert_eq!(e.details, "Commission failed: interview timed out");
        assert!(r.stack.remove_fabric_response.lock().unwrap().is_none(), "cleanup was attempted");
    }

    #[tokio::test]
    async fn commission_on_network_ip_addr_uses_address_target() {
        let r = rig();
        *r.stack.commission_response.lock().unwrap() =
            Some(Ok(CommissionOutcome { device_fabric_index: 1, address: "192.168.1.99:5540".into() }));
        call(&r, "commission_on_network",
            json!({"setup_pin_code": 20202021, "ip_addr": "192.168.1.99"})).await.unwrap();
        assert!(r.stack.calls().iter().any(|c| c.contains("address") && c.contains("addr=192.168.1.99:5540")));
    }

    /// `fd12::5:5540`, without brackets, is what this used to send: the stack
    /// rejected it, so commissioning by IPv6 address never worked.
    #[tokio::test]
    async fn commission_on_network_brackets_an_ipv6_ip_addr() {
        for (ip_addr, expected) in [("fd12::5", "[fd12::5]:5540"), ("fd12::5%eth0", "[fd12::5]:5540")] {
            let r = rig();
            *r.stack.commission_response.lock().unwrap() =
                Some(Ok(CommissionOutcome { device_fabric_index: 1, address: expected.into() }));
            call(&r, "commission_on_network",
                json!({"setup_pin_code": 20202021, "ip_addr": ip_addr})).await.unwrap();
            assert!(r.stack.calls().iter().any(|c| c.ends_with(&format!("addr={expected}"))),
                    "for {ip_addr}: {:?}", r.stack.calls());
        }
    }

    #[tokio::test]
    async fn commission_on_network_rejects_an_invalid_ip_addr() {
        let r = rig();
        for bad in ["not-an-address", "192.168.1.99:5540", "[fd12::5]:5540"] {
            let e = call(&r, "commission_on_network",
                json!({"setup_pin_code": 20202021, "ip_addr": bad})).await.unwrap_err();
            assert_eq!(e.code.code(), 8);
            assert!(e.details.starts_with(&format!("invalid ip_addr {bad:?}")), "{}", e.details);
        }
        assert!(!r.stack.calls().iter().any(|c| c.starts_with("commission ")));
    }

    #[tokio::test]
    async fn commission_on_network_link_local_ip_falls_back_to_on_network() {
        for ip_addr in ["fe80::1", "fe80::1%eth0", "FE80::1", ""] {
            let r = rig();
            *r.stack.commission_response.lock().unwrap() =
                Some(Ok(CommissionOutcome { device_fabric_index: 1, address: "192.168.1.50:5540".into() }));
            call(&r, "commission_on_network",
                json!({"setup_pin_code": 20202021, "ip_addr": ip_addr})).await.unwrap();
            assert!(r.stack.calls().iter().any(|c| c.contains("onnetwork")), "for {ip_addr:?}");
        }
    }

    #[tokio::test]
    async fn commission_on_network_long_discriminator_filter_reaches_stack() {
        let r = rig();
        *r.stack.commission_response.lock().unwrap() =
            Some(Ok(CommissionOutcome { device_fabric_index: 1, address: "192.168.1.50:5540".into() }));
        call(&r, "commission_on_network",
            json!({"setup_pin_code": 20202021, "filter_type": 2, "filter": 3840})).await.unwrap();
        assert!(r.stack.calls().iter().any(|c| c.contains("onnetwork") && c.contains("long=Some(3840)")));
    }

    #[tokio::test]
    async fn commission_on_network_filter_validation() {
        let r = rig();
        let e = call(&r, "commission_on_network", json!({"setup_pin_code": 20202021, "filter_type": 2})).await.unwrap_err();
        assert_eq!(e.details, "filter required for filter_type 2 (long discriminator)");
        let e = call(&r, "commission_on_network", json!({"setup_pin_code": 20202021, "filter_type": 4})).await.unwrap_err();
        assert_eq!(e.details, "filter required for filter_type 4 (device type)");
        let _ = call(&r, "commission_on_network", json!({"setup_pin_code": 20202021, "filter_type": 4, "filter": 257})).await;
        assert!(r.stack.calls().iter().any(|c| c.contains("type=Some(257)")));
        let e = call(&r, "commission_on_network", json!({})).await.unwrap_err();
        assert_eq!(e.details, "No passcode provided");
    }

    #[tokio::test]
    async fn open_commissioning_window_shape() {
        let r = rig_with_nodes(vec![node_record(5)]);
        *r.stack.window_response.lock().unwrap() = Some(Ok(WindowInfo {
            setup_pin_code: 12345678, setup_manual_code: "36296231493".into(),
            setup_qr_code: "MT:ABC".into(), discriminator: 2047, vendor_id: 0xfff1, product_id: 0x8001 }));
        let v = call(&r, "open_commissioning_window", json!({"node_id": 5})).await.unwrap();
        assert_eq!(v, json!({"setup_pin_code": 12345678, "setup_manual_code": "36296231493", "setup_qr_code": "MT:ABC",
            "discriminator": 2047, "vendor_id": 65521, "product_id": 32769, "commissioning_timeout": 300}));
        assert!(r.stack.calls().iter().any(|c| c == "ocw node=5 timeout=300"));
    }

    /// A present `timeout` that is not a u64 used to fall back to the 300s
    /// default via `as_u64 -> None` — a client asking for `-1` or `2.5` got a
    /// silently different window than requested. Absent or JSON null still
    /// means the default.
    #[tokio::test]
    async fn open_commissioning_window_rejects_a_non_u64_timeout() {
        let r = rig_with_nodes(vec![node_record(5)]);
        for bad in [json!(-1), json!(2.5)] {
            let e = call(&r, "open_commissioning_window", json!({"node_id": 5, "timeout": bad}))
                .await
                .unwrap_err();
            assert_eq!(e.details, format!("invalid value for timeout: {bad}"));
        }
        *r.stack.window_response.lock().unwrap() = Some(Ok(WindowInfo {
            setup_pin_code: 1, setup_manual_code: "m".into(), setup_qr_code: "q".into(),
            discriminator: 0, vendor_id: 0, product_id: 0 }));
        call(&r, "open_commissioning_window", json!({"node_id": 5, "timeout": null}))
            .await
            .unwrap();
        assert!(r.stack.calls().iter().any(|c| c == "ocw node=5 timeout=300"));
    }

    #[tokio::test]
    async fn discover_reports_what_the_device_advertises() {
        use crate::stack_api::{CommissionableTxt, DiscoveredDevice};
        let r = rig();
        *r.stack.browse_response.lock().unwrap() = Some(Ok(vec![
            DiscoveredDevice {
                instance_name: "A5F15790B69D73D9".into(),
                addresses: vec!["192.168.1.61:5540".into(), "[fd12::5]:5540".into()],
                txt: Some(CommissionableTxt {
                    discriminator: Some(3840), commissioning_mode: Some(2),
                    vendor_id: Some(65521), product_id: Some(32769),
                    device_type: Some(256), device_name: Some("Hall light".into()),
                    rotating_id: Some("0A1B".into()), pairing_hint: Some(33),
                    pairing_instruction: Some("Hold 5s".into()),
                    session_idle_interval_ms: Some(500), session_active_interval_ms: Some(300),
                    tcp_server: true,
                }),
            },
            DiscoveredDevice { instance_name: "B".into(), addresses: vec!["192.168.1.62:5540".into()], txt: None },
        ]));
        let v = call(&r, "discover_commissionable_nodes", json!({})).await.unwrap();
        assert_eq!(v[0], json!({
            "instance_name": "A5F15790B69D73D9", "host_name": "000000000000", "port": 5540,
            "long_discriminator": 3840, "vendor_id": 65521, "product_id": 32769,
            "commissioning_mode": 2, "device_type": 256, "device_name": "Hall light",
            "pairing_instruction": "Hold 5s", "pairing_hint": 33,
            "mrp_retry_interval_idle": 500, "mrp_retry_interval_active": 300,
            "supports_tcp": true, "addresses": ["192.168.1.61", "fd12::5"], "rotating_id": "0A1B",
        }));
        // Without the record, matterjs-server's values for a field that is missing.
        assert_eq!(v[1], json!({
            "instance_name": "B", "host_name": "000000000000", "port": 5540,
            "long_discriminator": 0, "vendor_id": -1, "product_id": -1,
            "commissioning_mode": 1, "device_type": 0, "device_name": "",
            "pairing_instruction": "", "pairing_hint": -1,
            "supports_tcp": false, "addresses": ["192.168.1.62"], "rotating_id": "",
        }));
    }
}
