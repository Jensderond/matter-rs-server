//! End-to-end firmware updates of a virtual matter.js device: once with an image
//! from a (fake) ledger, once with an uploaded image. The device downloads both
//! from the real stack, over BDX, and restarts with the new version.
//!
//! `#[ignore]`d and gated on `MRS_E2E=1` for the reasons given in `e2e_virtual.rs`:
//! it needs `node`, `npm` and a LAN interface. The device is
//! `scripts/matterjs-ota-device.cjs`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use sha2::Digest as _;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio_tungstenite::tungstenite::Message;

use matter_rs_controller::ota::image::fake::image;

const MATTER_JS: &str = "@matter/main@0.18.2";
const BOOT_CAP: Duration = Duration::from_secs(60);
const REPLY_CAP: Duration = Duration::from_secs(60);
/// Query, download, restart and a new subscription.
const UPDATE_CAP: Duration = Duration::from_secs(120);

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

#[tokio::test]
#[ignore = "needs npm + a LAN interface; set MRS_E2E=1 and see docs/firmware-updates.md"]
async fn updates_a_virtual_matter_js_device() {
    if std::env::var("MRS_E2E").as_deref() != Ok("1") {
        eprintln!("skipping: set MRS_E2E=1 to run the virtual-device e2e");
        return;
    }
    let iface = std::env::var("MRS_E2E_INTERFACE").unwrap_or_else(|_| "en0".into());
    let modules = install_matter_js().await;
    // Large enough for a few hundred blocks.
    let from_ledger = image(0xFFF1, 0x8000, 2, &vec![0xA5; 300_000]);
    let uploaded = image(0xFFF1, 0x8000, 3, &vec![0x5A; 100_000]);
    let ledger = serve_ledger(from_ledger).await;

    let device_dir = tempfile::tempdir().unwrap();
    let server_dir = tempfile::tempdir().unwrap();
    let mut device = Command::new("node");
    device.arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/matterjs-ota-device.cjs"))
        .current_dir(&modules)
        .env("MATTER_STORAGE_PATH", device_dir.path())
        .process_group(0);
    let (mut device, code) = start(device, "pairing code: ").await;
    let mut server = Command::new(env!("CARGO_BIN_EXE_matter-rs-server"));
    server.args(["--port", "0", "--listen-address", "127.0.0.1", "--primary-interface", &iface])
        .arg("--storage-path").arg(server_dir.path())
        .arg("--enable-test-net-dcl")
        .env("MATTER_DCL_PRODUCTIONURL", &ledger)
        .env("MATTER_DCL_TESTURL", &ledger);
    let (mut server, addr) = start(server, "listening on ").await;

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    command(&mut ws, "start_listening", json!({})).await;
    let node = command(&mut ws, "commission_with_code", json!({"code": code})).await;
    assert_eq!(node["attributes"]["0/40/9"], 1, "{node}");
    wait_for(&mut ws, "the first subscription", |event, data| {
        event == "node_updated" && data["available"] == true
    }).await;

    let check = command(&mut ws, "check_node_update", json!({"node_id": 1})).await;
    assert_eq!((&check["software_version"], &check["update_source"]), (&json!(2), &json!("main-net-dcl")));
    update(&mut ws, 2).await;
    assert_eq!(command(&mut ws, "check_node_update", json!({"node_id": 1})).await, Value::Null);

    let ticket = command(&mut ws, "initiate_ota_upload", json!({})).await;
    let url = format!("http://{addr}/ota-upload/{}", ticket["upload_id"].as_str().unwrap());
    let stored = reqwest::Client::new().post(url).body(uploaded).send().await.unwrap();
    assert_eq!(stored.status(), 200, "{:?}", stored.text().await);
    let check = command(&mut ws, "check_node_update", json!({"node_id": 1})).await;
    assert_eq!((&check["software_version"], &check["update_source"]), (&json!(3), &json!("local")));
    update(&mut ws, 3).await;

    let _ = server.kill().await;
    // The device is a process with a child, see the script.
    if let Some(pid) = device.id() {
        let _ = Command::new("kill").args(["-KILL", &format!("-{pid}")]).status().await;
    }
    let _ = device.kill().await;
}

/// Starts the update and follows it as a client sees it, up to the new version.
async fn update(ws: &mut Ws, version: u32) {
    let result = command(ws, "update_node", json!({"node_id": 1, "software_version": version})).await;
    assert_eq!(result["software_version"], version);
    let mut states = Vec::new();
    wait_for(ws, "the new version", |event, data| {
        // StateTransition. The UpdateState attribute has the same, but its reports
        // skip states that pass quickly.
        if event == "node_event" && data["cluster_id"] == 42 && data["event_id"] == 0 {
            states.push(data["data"]["newState"].clone());
        }
        (event == "attribute_updated" && data[1] == "0/40/9" && data[2] == version)
            || (event == "node_updated" && data["available"] == true && data["attributes"]["0/40/9"] == version)
    }).await;
    eprintln!("update states on the way to version {version}: {states:?}");
    // Querying, downloading, applying. An earlier update's return to idle can still
    // come in before that.
    assert!(states.ends_with(&[json!(2), json!(4), json!(5)]), "unexpected states {states:?}");
}

/// The package stays in the target directory, so only the first run downloads it.
async fn install_matter_js() -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("matterjs");
    std::fs::create_dir_all(&dir).unwrap();
    if !dir.join("node_modules/@matter/main/package.json").exists() {
        let status = Command::new("npm").args(["install", "--no-audit", "--no-fund", "--prefix"]).arg(&dir)
            .arg(MATTER_JS).status().await.expect("npm not on PATH");
        assert!(status.success(), "npm install failed");
    }
    dir
}

/// A ledger with one release of the device's product, and the image it points to.
async fn serve_ledger(image: Vec<u8>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let base = "/dcl/model/versions/65521/32768";
    let routes: Arc<HashMap<String, Vec<u8>>> = Arc::new(HashMap::from([
        (base.to_string(), json!({"modelVersions": {
            "vid": 0xFFF1, "pid": 0x8000, "softwareVersions": [2]}}).to_string().into_bytes()),
        (format!("{base}/2"), json!({"modelVersion": {
            "vid": 0xFFF1, "pid": 0x8000, "softwareVersion": 2, "softwareVersionString": "2.0",
            "softwareVersionValid": true, "otaUrl": format!("{url}/2.ota"),
            "otaFileSize": image.len().to_string(),
            "otaChecksum": base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(&image)),
            "otaChecksumType": 1, "minApplicableSoftwareVersion": 0, "maxApplicableSoftwareVersion": 1,
            "releaseNotesUrl": "", "schemaVersion": 0}}).to_string().into_bytes()),
        ("/2.ota".to_string(), image),
    ]));
    let app = axum::Router::new().fallback(move |uri: axum::http::Uri| async move {
        routes.get(uri.path()).cloned().ok_or(axum::http::StatusCode::NOT_FOUND)
    });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

/// Runs a program until it prints a line starting with `marker`; returns the rest
/// of that line. Its output has to be read for as long as it runs, or it stops on
/// a full pipe.
async fn start(mut program: Command, marker: &'static str) -> (Child, String) {
    let mut child = program.stdout(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut tx = Some(tx);
        while let Ok(Some(line)) = lines.next_line().await {
            if std::env::var_os("MRS_E2E_LOG").is_some() { eprintln!("| {line}"); }
            if let Some(rest) = line.strip_prefix(marker) {
                if let Some(tx) = tx.take() { let _ = tx.send(rest.trim().to_string()); }
            }
        }
    });
    let found = tokio::time::timeout(BOOT_CAP, rx).await
        .unwrap_or_else(|_| panic!("never saw {marker:?}"))
        .unwrap_or_else(|_| panic!("exited before {marker:?}"));
    (child, found)
}

async fn next(ws: &mut Ws, what: &str, deadline: tokio::time::Instant) -> Value {
    loop {
        let message = tokio::time::timeout_at(deadline, ws.next()).await
            .unwrap_or_else(|_| panic!("timed out waiting for {what}")).unwrap().unwrap();
        if let Message::Text(t) = message {
            eprintln!("ws <- {:.300}", t.as_str());
            return serde_json::from_str(&t).unwrap();
        }
    }
}

async fn command(ws: &mut Ws, command: &str, args: Value) -> Value {
    ws.send(Message::text(json!({"message_id": command, "command": command, "args": args}).to_string())).await.unwrap();
    let deadline = tokio::time::Instant::now() + REPLY_CAP;
    loop {
        let v = next(ws, command, deadline).await;
        if v["message_id"] == command {
            assert!(v.get("error_code").is_none(), "{command} failed: {v}");
            return v["result"].clone();
        }
    }
}

async fn wait_for(ws: &mut Ws, what: &str, mut done: impl FnMut(&str, &Value) -> bool) {
    let deadline = tokio::time::Instant::now() + UPDATE_CAP;
    loop {
        let v = next(ws, what, deadline).await;
        if done(v["event"].as_str().unwrap_or_default(), &v["data"]) { return; }
    }
}
