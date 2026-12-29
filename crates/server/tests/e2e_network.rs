//! The network map, border router discovery and Thread diagnostics against
//! `scripts/virtual-network.cjs`: matter.js devices that say they are on Wi-Fi and
//! Thread, and a stand-in for a border router, announced over real mDNS.
//!
//! Separate from `e2e_virtual.rs`, which explains why it is ignored by default, and with
//! the same variables:
//!
//! ```text
//! MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_network -- --ignored
//! ```

use std::process::Stdio;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio_tungstenite::tungstenite::Message;

/// The first `npx` run downloads the package.
const BOOT_CAP: Duration = Duration::from_secs(300);
const REPLY_CAP: Duration = Duration::from_secs(120);

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The rest of the first line that starts with `prefix`. Goes on reading after that:
/// matter.js stops when nobody empties the pipe.
async fn await_line(child: &mut Child, prefix: &'static str) -> String {
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut tx = Some(tx);
        while let Ok(Some(line)) = lines.next_line().await {
            if let Some(rest) = line.strip_prefix(prefix) {
                if let Some(tx) = tx.take() { let _ = tx.send(rest.trim().to_string()); }
            }
        }
    });
    tokio::time::timeout(BOOT_CAP, rx).await.expect("took too long to start").expect("exited while starting")
}

/// Ends the whole process group, also when the test fails: `npx` starts the script as a
/// child of its own, which would keep the ports.
struct KillGroup(u32);

impl Drop for KillGroup {
    fn drop(&mut self) {
        let _ = std::process::Command::new("kill").args(["-KILL", "--", &format!("-{}", self.0)]).status();
    }
}

/// One client. What arrives while it waits for something else is kept in `seen`.
struct Client {
    ws: Ws,
    seen: Vec<Value>,
}

impl Client {
    async fn connect(addr: &str) -> Self {
        let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
        Self { ws, seen: Vec::new() }
    }

    /// The first frame that matches, from what was seen or is still to come.
    async fn find(&mut self, what: &str, matches: impl Fn(&Value) -> bool) -> Value {
        if let Some(i) = self.seen.iter().position(&matches) { return self.seen.remove(i); }
        let deadline = tokio::time::Instant::now() + REPLY_CAP;
        loop {
            let frame = tokio::time::timeout_at(deadline, self.ws.next()).await
                .unwrap_or_else(|_| panic!("timed out waiting for {what}")).unwrap().unwrap();
            let Message::Text(text) = frame else { continue };
            eprintln!("ws <- {:.600}", text.as_str());
            let frame: Value = serde_json::from_str(&text).unwrap();
            if matches(&frame) { return frame; }
            self.seen.push(frame);
        }
    }

    async fn call(&mut self, command: &str, args: Value) -> Value {
        let frame = json!({"message_id": command, "command": command, "args": args});
        self.ws.send(Message::text(frame.to_string())).await.unwrap();
        let reply = self.find(command, |v| v["message_id"] == command).await;
        assert!(reply.get("error_code").is_none(), "{command} failed: {reply}");
        reply["result"].clone()
    }
}

fn connection<'a>(map: &'a Value, from: &str, to: &str) -> &'a Value {
    map["connections"].as_array().unwrap().iter()
        .find(|c| c["source"] == from && c["target"] == to)
        .unwrap_or_else(|| panic!("no connection from {from} to {to} in {map:#}"))
}

#[tokio::test]
#[ignore = "needs npx + a LAN interface; set MRS_E2E=1 and see scripts/e2e-virtual-device.md"]
async fn maps_a_virtual_network() {
    if std::env::var("MRS_E2E").as_deref() != Ok("1") {
        eprintln!("skipping: set MRS_E2E=1 to run the virtual network e2e");
        return;
    }
    let interface = std::env::var("MRS_E2E_INTERFACE").unwrap_or_else(|_| "en0".into());
    let (network_dir, server_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/virtual-network.cjs");
    let mut network = Command::new("npx")
        .args(["-y", "-p", "@matter/examples", "node", script, &interface])
        .env("MATTER_STORAGE_PATH", network_dir.path())
        .stdout(Stdio::piped()).stderr(Stdio::null())
        .process_group(0)
        .spawn().expect("npx not on PATH");
    let _group = KillGroup(network.id().unwrap());
    let ready = await_line(&mut network, "ready ").await;
    let (rest_port, codes) = ready.split_once(' ').unwrap();

    let mut server = Command::new(env!("CARGO_BIN_EXE_matter-rs-server"))
        .args(["--port", "0", "--listen-address", "127.0.0.1", "--primary-interface", &interface])
        .args(["--storage-path", server_dir.path().to_str().unwrap()])
        .args(["--thread-rest-probe-port", rest_port])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn().unwrap();
    let addr = await_line(&mut server, "listening on ").await;

    // One client that uses the new commands, and one that is only listening.
    let mut client = Client::connect(&addr).await;
    let mut bystander = Client::connect(&addr).await;
    bystander.call("start_listening", json!({})).await;

    // --- the border router --------------------------------------------------
    let mut found = json!([]);
    for _ in 0..30 {
        found = client.call("get_thread_border_routers", json!({})).await;
        if found != json!([]) { break; }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let router = &found[0];
    assert_eq!(router["extAddressHex"], "0303030303030303", "{found}");
    assert_eq!(router["extendedPanIdHex"], "1122334455667788");
    assert_eq!((&router["networkName"], &router["vendorName"]), (&json!("Virtual"), &json!("Acme")));
    assert_eq!((&router["hostname"], &router["meshcopPort"]), (&json!("virtual-border-router.local"), &json!(49154)));
    assert_eq!(router["addresses"].as_array().unwrap().len(), 1);

    let args = json!({"ext_pan_id": "1122334455667788"});
    let diagnostics = client.call("get_thread_diagnostics", args).await;
    assert_eq!(diagnostics["source"], "otbr-rest", "{diagnostics}");
    assert_eq!(diagnostics["nodes"][1], json!({"extMacAddress": "0101010101010101", "rloc16": 0x400}));
    client.find("the diagnostics as an event", |v| v["event"] == "thread_diagnostics_updated").await;

    // --- the map ------------------------------------------------------------
    for (i, code) in codes.split(' ').enumerate() {
        let node = bystander.call("commission_with_code", json!({"code": code})).await;
        assert_eq!(node["node_id"], i as u64 + 1);
        bystander.find("the node to be available", |v| {
            v["event"] == "node_updated" && v["data"]["node_id"] == node["node_id"] && v["data"]["available"] == true
        }).await;
    }
    let map = client.call("get_network_topology", json!({})).await;
    let node = |id: &str| map["nodes"].as_array().unwrap().iter()
        .find(|n| n["id"] == id).unwrap_or_else(|| panic!("no node {id} in {map:#}"));
    assert_eq!((&node("1")["network_type"], &node("1")["ssid"]), (&json!("wifi"), &json!("Home Wi-Fi")));
    assert_eq!((&node("2")["network_type"], &node("2")["role"]), (&json!("thread"), &json!("leader")));
    assert_eq!((&node("3")["role"], &node("3")["ext_address"]), (&json!("router"), &json!("0202020202020202")));
    assert_eq!(node("3")["network_name"], "Virtual");

    // Both ends see each other, and one of them the border router.
    let link = connection(&map, "2", "3");
    assert_eq!(link["source_to_target"]["rssi"], -40);
    assert_eq!(link["target_to_source"]["rssi"], -45);
    let border_router = map["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "border_router").unwrap();
    assert_eq!(border_router["ext_address"], "0303030303030303");
    connection(&map, "2", border_router["id"].as_str().unwrap());
    let access_point = map["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "wifi_ap").unwrap();
    let access_point = access_point["id"].as_str().unwrap();
    assert_eq!(connection(&map, "1", access_point)["source_to_target"]["rssi"], -50);

    // --- a change that only a refresh finds ---------------------------------
    // Devices are not required to report a signal strength.
    bystander.call("device_command", json!({
        "node_id": 1, "endpoint_id": 1, "cluster_id": 6, "command_name": "on", "payload": {},
    })).await;
    let map = client.call("get_network_topology", json!({"refresh": true})).await;
    assert_eq!(connection(&map, "1", access_point)["source_to_target"]["rssi"], -90);
    client.find("the new map as an event", |v| {
        v["event"] == "network_topology_updated"
            && connection(&v["data"], "1", access_point)["source_to_target"]["rssi"] == -90
    }).await;

    // This also reads what is left for it.
    bystander.call("get_nodes", json!({})).await;
    for event in ["network_topology_updated", "thread_diagnostics_updated"] {
        assert!(bystander.seen.iter().all(|v| v["event"] != event), "{event} went to a client that never asked");
    }

    let _ = server.kill().await;
}
