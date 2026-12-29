//! Pairing over Bluetooth, end to end but without a radio: the real binary with
//! `--ble-proxy`, and `scripts/virtual-ble-device.cjs`, a matter.js device with a
//! proxy client in front of it.
//!
//! Its own test binary, `#[ignore]`d and gated on `MRS_E2E=1`, for the reasons given
//! in `e2e_virtual.rs`:
//!
//!   MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_ble -- --ignored

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio_tungstenite::tungstenite::Message;

/// The version the script was written for; it uses more than the public API.
const MATTER_JS: &str = "@matter/main@0.18.2";
/// The manual pairing code for the script's passcode and discriminator.
const CODE: &str = "34970112332";
const PASSWORD: &str = "correct horse";

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

#[tokio::test]
#[ignore = "needs npm + a LAN interface; set MRS_E2E=1"]
async fn pairs_a_virtual_wifi_device_over_the_ble_proxy() {
    if std::env::var("MRS_E2E").as_deref() != Ok("1") {
        eprintln!("skipping: set MRS_E2E=1 to run the Bluetooth e2e");
        return;
    }
    let modules = install_matter_js().await;
    let device_dir = tempfile::tempdir().unwrap();
    let server_dir = tempfile::tempdir().unwrap();
    let (_server, addr) = start_server(server_dir.path()).await;
    let _device = start_device(&modules, device_dir.path(), &addr).await;

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    let info = next(&mut ws).await;
    assert_eq!((&info["bluetooth_enabled"], &info["ble_proxy_enabled"]), (&json!(true), &json!(true)));
    call(&mut ws, "start_listening", json!({})).await;

    // Each failure leaves the device ready for the next attempt.
    let failure = call(&mut ws, "commission_with_code", json!({"code": CODE})).await;
    let details = failure["details"].as_str().unwrap();
    assert!(details.contains("No Wi-Fi/Thread network credentials are configured"), "{failure}");

    set_wifi(&mut ws, "wrong").await;
    let failure = call(&mut ws, "commission_with_code", json!({"code": CODE})).await;
    let details = failure["details"].as_str().unwrap();
    assert!(details.contains("failed to connect to WiFi network \"home\": status=AuthFailure"), "{failure}");

    set_wifi(&mut ws, PASSWORD).await;
    let reply = call(&mut ws, "commission_with_code", json!({"code": CODE})).await;
    let node = &reply["result"];
    assert_eq!(node["attributes"]["0/40/1"], "virtual", "{reply}");
    // `networks`: the id of a Wi-Fi network is its SSID.
    assert_eq!(node["attributes"]["0/49/1"], json!([{"0": "aG9tZQ==", "1": true}]));

    // It is an ordinary node now.
    let toggle = json!({"node_id": node["node_id"], "endpoint_id": 1, "cluster_id": 6,
        "command_name": "toggle", "payload": {}});
    let reply = call(&mut ws, "device_command", toggle).await;
    assert!(reply.get("error_code").is_none(), "{reply}");
}

async fn set_wifi(ws: &mut Ws, password: &str) {
    let reply = call(ws, "set_wifi_credentials", json!({"ssid": "home", "credentials": password})).await;
    assert!(reply.get("error_code").is_none(), "{reply}");
}

/// Returns its `node_modules`, kept between runs.
async fn install_matter_js() -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("matterjs");
    std::fs::create_dir_all(&dir).unwrap();
    let status = Command::new("npm")
        .args(["install", "--no-save", "--no-audit", "--no-fund", "--prefix", dir.to_str().unwrap(), MATTER_JS])
        .status()
        .await
        .expect("npm not on PATH");
    assert!(status.success(), "npm install {MATTER_JS} failed");
    dir.join("node_modules")
}

async fn start_device(modules: &Path, storage: &Path, addr: &str) -> Child {
    let mut child = Command::new("node")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/virtual-ble-device.cjs"))
        .arg(format!("ws://{addr}/ble"))
        .env("NODE_PATH", modules)
        .env("MATTER_STORAGE_PATH", storage)
        .env("NETWORK_PASSWORD", PASSWORD)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("node not on PATH");
    wait_for(&mut child, "hello_response").await;
    child
}

async fn start_server(storage: &Path) -> (Child, String) {
    let iface = std::env::var("MRS_E2E_INTERFACE").unwrap_or_else(|_| "en0".into());
    let mut child = Command::new(env!("CARGO_BIN_EXE_matter-rs-server"))
        .args(["--port", "0", "--listen-address", "127.0.0.1", "--ble-proxy"])
        .args(["--storage-path", storage.to_str().unwrap()])
        .args(["--primary-interface", &iface])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let line = wait_for(&mut child, "listening on ").await;
    let addr = line.trim_start_matches("listening on ").trim().to_string();
    (child, addr)
}

/// The first line of output with `text`. The rest is read as well, for as long as
/// the child runs: it would block on a full pipe.
async fn wait_for(child: &mut Child, text: &'static str) -> String {
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut tx = Some(tx);
        while let Ok(Some(line)) = lines.next_line().await {
            if line.contains(text) {
                if let Some(tx) = tx.take() {
                    let _ = tx.send(line);
                }
            }
        }
    });
    let line = tokio::time::timeout(Duration::from_secs(60), rx).await;
    line.unwrap_or_else(|_| panic!("no {text:?} within 60s")).expect("it exited too early")
}

async fn next(ws: &mut Ws) -> Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(120), ws.next()).await;
        if let Message::Text(text) = message.expect("timed out").expect("closed").unwrap() {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

/// The reply, whether it is a result or an error.
async fn call(ws: &mut Ws, command: &str, args: Value) -> Value {
    let frame = json!({"message_id": command, "command": command, "args": args});
    ws.send(Message::text(frame.to_string())).await.unwrap();
    loop {
        let message = next(ws).await;
        if message["message_id"] == command {
            return message;
        }
    }
}
