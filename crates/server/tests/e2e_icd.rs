//! A battery device that sleeps, end to end: the real binary against
//! `scripts/matterjs-icd-device.cjs`, a matter.js device that goes to sleep on command.
//!
//! `#[ignore]`d and gated on `MRS_E2E=1` for the same reasons as `e2e_virtual.rs`, which
//! also says why its processes are drained and killed the way they are:
//!
//! ```bash
//! MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_icd -- --ignored
//! ```

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tokio_tungstenite::tungstenite::Message;

/// The first `npx` run downloads the package.
const DEVICE_BOOT_CAP: Duration = Duration::from_secs(300);
const CAP: Duration = Duration::from_secs(60);

/// What the device is awake for after it checks in, so what everything that waits for
/// that has to fit in.
const ACTIVE_THRESHOLD: Duration = Duration::from_secs(5);

#[tokio::test]
#[ignore = "needs npx + a LAN interface; set MRS_E2E=1"]
async fn a_sleeping_device_checks_in() {
    if std::env::var("MRS_E2E").as_deref() != Ok("1") {
        eprintln!("skipping: set MRS_E2E=1 to run the virtual-device e2e");
        return;
    }
    let device_dir = tempfile::tempdir().unwrap();
    let server_dir = tempfile::tempdir().unwrap();
    let registration = server_dir.path().join("icd/1.json");

    let (mut device, code) = Device::start(device_dir.path()).await;
    let mut server = Server::start(server_dir.path()).await;

    // --- a LIT device is registered with once it is subscribed to ------------
    server.call("commission_with_code", json!({"code": code})).await;
    server.available().await;
    let deadline = tokio::time::Instant::now() + CAP;
    while server.icd_state().await["registered"] != true {
        assert!(tokio::time::Instant::now() < deadline, "never registered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(server.icd_state().await, json!({
        "supported": true, "lit_supported": true, "registered": true, "operating_mode": "LIT",
        "awake": true, "available": true, "next_expected_checkin": null,
    }));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&registration).unwrap().permissions().mode() & 0o777, 0o600);
    }

    // --- a command waits for the device to wake up ---------------------------
    tokio::time::sleep(ACTIVE_THRESHOLD + Duration::from_secs(1)).await;
    device.say("idle").await;
    let state = server.icd_state().await;
    assert_eq!((&state["awake"], &state["available"]), (&json!(false), &json!(true)));
    let toggle = server.send("device_command", json!({
        "node_id": 1, "endpoint_id": 1, "cluster_id": 6, "command_name": "toggle", "payload": {},
    })).await;
    device.say("active").await;
    // Its subscription still stands, so it does not check in but has something to report.
    device.say("toggle").await;
    assert_eq!(server.result(&toggle).await, Value::Null);

    // --- a restart of the server ends the subscription, a Check-In renews it --
    server.stop().await;
    device.say("reboot").await;
    // The end of its sessions wakes the device, for as long as any other activity does.
    tokio::time::sleep(Duration::from_secs(1)).await;
    device.say("idle").await;
    let mut server = Server::start(server_dir.path()).await;
    assert_eq!(server.icd_state().await["registered"], true);
    device.say("active").await;
    tokio::time::timeout(ACTIVE_THRESHOLD, server.available()).await.expect("too late for a real device");

    // --- a device that lost its subscription tells us, before we miss it ------
    let before = offset(&registration);
    device.say("reboot").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    device.say("idle").await;
    // Also skips what is left of the events of the previous subscription.
    server.icd_state().await;
    device.say("active").await;
    tokio::time::timeout(ACTIVE_THRESHOLD, server.available()).await.expect("too late for a real device");
    assert!(offset(&registration) > before, "the counter has to be stored, or a restart allows a replay");

    // --- and back to an ordinary device --------------------------------------
    let state = server.call("unregister_icd", json!({"node_id": 1})).await;
    assert_eq!(state["registered"], false);
    assert!(!registration.exists());
    assert_eq!(server.call("register_icd", json!({"node_id": 1})).await["registered"], true);
    assert!(registration.exists());
    server.call("remove_node", json!({"node_id": 1})).await;
    assert!(!registration.exists());

    server.stop().await;
    device.stop().await;
}

fn offset(registration: &Path) -> u64 {
    let v: Value = serde_json::from_slice(&std::fs::read(registration).unwrap()).unwrap();
    v["last_offset"].as_u64().unwrap()
}

/// Every line, for as long as the process runs.
fn lines(from: impl AsyncRead + Unpin + Send + 'static) -> UnboundedReceiver<String> {
    let (tx, rx) = unbounded_channel();
    tokio::spawn(async move {
        let mut lines = BufReader::new(from).lines();
        while let Ok(Some(line)) = lines.next_line().await { let _ = tx.send(line); }
    });
    rx
}

/// What follows `prefix` on the first line that starts with it.
async fn line(lines: &mut UnboundedReceiver<String>, prefix: &str, cap: Duration) -> String {
    tokio::time::timeout(cap, async {
        loop {
            let line = lines.recv().await.unwrap_or_else(|| panic!("exited before {prefix:?}"));
            if let Some(rest) = line.strip_prefix(prefix) { return rest.trim().to_string(); }
        }
    }).await.unwrap_or_else(|_| panic!("timed out waiting for {prefix:?}"))
}

struct Device { child: Child, stdin: ChildStdin, lines: UnboundedReceiver<String> }

impl Device {
    /// A device that sleeps for 30 s and is LIT from the start, and its pairing code.
    async fn start(storage: &Path) -> (Self, String) {
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/matterjs-icd-device.cjs");
        let mut child = Command::new("npx")
            .args(["-y", "-p", "@matter/main@0.18.2", "node", script, "dynamic", "30"])
            .env("MATTER_STORAGE_PATH", storage)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .expect("npx not on PATH");
        let stdin = child.stdin.take().unwrap();
        let mut lines = lines(child.stdout.take().unwrap());
        let code = line(&mut lines, "pairing code ", DEVICE_BOOT_CAP).await;
        (Self { child, stdin, lines }, code)
    }

    async fn say(&mut self, command: &str) {
        eprintln!("device <- {command}");
        self.stdin.write_all(format!("{command}\n").as_bytes()).await.unwrap();
        line(&mut self.lines, &format!("done {command}"), CAP).await;
    }

    async fn stop(mut self) {
        if let Some(pid) = self.child.id() {
            let _ = Command::new("kill").args(["-KILL", "--", &format!("-{pid}")]).status().await;
        }
        let _ = self.child.kill().await;
    }
}

struct Server {
    child: Child,
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    sent: u32,
}

impl Server {
    /// Started on this storage, and listened to.
    async fn start(storage: &Path) -> Self {
        let iface = std::env::var("MRS_E2E_INTERFACE").unwrap_or_else(|_| "en0".into());
        let mut child = Command::new(env!("CARGO_BIN_EXE_matter-rs-server"))
            .args(["--port", "0", "--listen-address", "127.0.0.1"])
            .args(["--storage-path", storage.to_str().unwrap()])
            .args(["--primary-interface", &iface])
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let addr = line(&mut lines(child.stdout.take().unwrap()), "listening on ", CAP).await;
        let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
        let mut server = Self { child, ws, sent: 0 };
        server.call("start_listening", json!({})).await;
        server
    }

    async fn next(&mut self) -> Value {
        loop {
            let frame = tokio::time::timeout(CAP, self.ws.next()).await.expect("no more frames");
            if let Message::Text(t) = frame.expect("the connection closed").unwrap() {
                eprintln!("ws <- {:.300}", t.as_str());
                return serde_json::from_str(&t).unwrap();
            }
        }
    }

    async fn send(&mut self, command: &str, args: Value) -> String {
        self.sent += 1;
        let id = self.sent.to_string();
        let frame = json!({"message_id": id, "command": command, "args": args});
        self.ws.send(Message::text(frame.to_string())).await.unwrap();
        id
    }

    async fn result(&mut self, id: &str) -> Value {
        loop {
            let v = self.next().await;
            if v["message_id"] != id { continue; }
            assert!(v.get("error_code").is_none(), "command {id} failed: {v}");
            return v["result"].clone();
        }
    }

    async fn call(&mut self, command: &str, args: Value) -> Value {
        let id = self.send(command, args).await;
        self.result(&id).await
    }

    async fn icd_state(&mut self) -> Value { self.call("get_icd_state", json!({"node_id": 1})).await }

    /// Until an event says that the node is available: it was just subscribed to.
    async fn available(&mut self) {
        loop {
            let v = self.next().await;
            if v["event"] == "node_updated" && v["data"]["available"] == true { return; }
        }
    }

    async fn stop(mut self) { let _ = self.child.kill().await; }
}
