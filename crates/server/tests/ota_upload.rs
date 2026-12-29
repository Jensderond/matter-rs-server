//! Firmware uploads over the real HTTP and WebSocket interface. The Matter stack
//! is a fake; `e2e_ota.rs` covers a device that installs the image.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

use matter_rs_controller::dcl::{Dcl, DclOptions};
use matter_rs_controller::ota::image::fake::image;
use matter_rs_controller::ota::{Ota, OtaOptions};
use matter_rs_controller::real::{LogLevels, MatterController};
use matter_rs_controller::stack_api::{fake::FakeStack, StackEvent};
use matter_rs_controller::storage::{ServerIdentity, Storage, IDENTITY_VERSION};
use matter_rs_server::http::{build_router, AppState};

struct NopLog;
impl LogLevels for NopLog {
    fn get(&self) -> (String, Option<String>) { ("info".into(), None) }
    fn set(&self, _: Option<&str>, _: Option<&str>) {}
}

struct Rig {
    addr: SocketAddr,
    dir: tempfile::TempDir,
    /// Keeps the controller's event loop and the server alive.
    _alive: (tokio::sync::mpsc::UnboundedSender<StackEvent>, tokio::sync::watch::Sender<bool>),
}

const LIMIT: u64 = 1024 * 1024;

async fn server(ota: bool) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let identity = ServerIdentity {
        version: IDENTITY_VERSION, fabric_id: 1, vendor_id: 0xFFF1, controller_node_id: 112233,
        compressed_fabric_id: 1, ca_private_key: vec![], rcac_tlv: vec![],
        controller_private_key: vec![], controller_noc_tlv: vec![], ipk: vec![],
    };
    let (stack_tx, stack_rx) = tokio::sync::mpsc::unbounded_channel();
    let storage = Arc::new(Storage::open(dir.path()).unwrap());
    let controller = MatterController::new(
        Arc::new(FakeStack::new()), storage, identity, 1, "test".into(), false, Arc::new(NopLog), stack_rx);
    let dcl = Arc::new(Dcl::new(DclOptions {
        offline: true, test_url: Some("http://unused".into()), ..Default::default()
    }));
    let service = Ota::new(dcl.clone(), OtaOptions {
        store: dir.path().join("ota"), provider_dir: None, staging: dir.path().join("ota-uploads"),
        upload_max_in_flight: 1, upload_max_size: LIMIT,
    });
    controller.set_updates(dcl, ota.then(|| Arc::new(service)));

    let (tx, rx) = tokio::sync::watch::channel(false);
    let router = build_router(AppState { controller, shutdown: rx, allowed_origins: Arc::new([]) });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = router.into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    Rig { addr, dir, _alive: (stack_tx, tx) }
}

impl Rig {
    async fn initiate(&self) -> Value {
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws", self.addr)).await.unwrap();
        ws.send(Message::text(json!({"message_id": "1", "command": "initiate_ota_upload"}).to_string())).await.unwrap();
        loop {
            let v: Value = serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            if v["message_id"] == "1" { return v; }
        }
    }

    async fn post(&self, path: &str, body: impl Into<reqwest::Body>) -> (u16, Value) {
        let response = reqwest::Client::new().post(format!("http://{}{path}", self.addr)).body(body).send().await.unwrap();
        (response.status().as_u16(), response.json().await.unwrap_or_default())
    }

    fn files(&self, dir: &str) -> usize {
        std::fs::read_dir(self.dir.path().join(dir)).map(|d| d.count()).unwrap_or(0)
    }
}

fn path(ticket: &Value) -> String { format!("/ota-upload/{}", ticket["result"]["upload_id"].as_str().unwrap()) }

#[tokio::test]
async fn an_uploaded_image_is_stored_once() {
    let r = server(true).await;
    let ticket = r.initiate().await;
    assert_eq!((&ticket["result"]["expires_in"], &ticket["result"]["max_size"]), (&json!(60), &json!(LIMIT)));
    let bytes = image(0xFFF1, 0x8000, 3, &vec![7; 500_000]);
    assert_eq!(r.post(&path(&ticket), bytes.clone()).await, (200, json!({
        "vid": 0xFFF1, "pid": 0x8000, "software_version": 3, "software_version_string": "3.0",
        "min_applicable_software_version": 0, "max_applicable_software_version": 2,
        "update_source": "local",
    })));
    assert_eq!((r.files("ota"), r.files("ota-uploads")), (1, 0));
    assert_eq!(r.post(&path(&ticket), bytes).await,
               (400, json!({"error_code": 101, "message": "Unknown OTA upload id"})));
}

#[tokio::test]
async fn a_bad_image_is_refused_and_frees_the_slot() {
    let r = server(true).await;
    // One slot, so every round also shows that the one before gave it back.
    let (status, body) = r.post(&path(&r.initiate().await), "not an image").await;
    assert_eq!((status, body), (400, json!({
        "error_code": 101, "message": "Failed to store OTA image: this is not a Matter firmware image"})));

    let too_large = (413, json!({"error": "Firmware image exceeds the 1 MB limit"}));
    assert_eq!(r.post(&path(&r.initiate().await), vec![0; LIMIT as usize + 1]).await, too_large);
    // Without a Content-Length the limit is found out along the way.
    let endless = futures_util::stream::iter((0..40).map(|_| Ok::<_, std::io::Error>(vec![0u8; 64 * 1024])));
    assert_eq!(r.post(&path(&r.initiate().await), reqwest::Body::wrap_stream(endless)).await, too_large);
    assert_eq!((r.files("ota"), r.files("ota-uploads")), (0, 0));

    let ticket = r.initiate().await;
    assert!(ticket["result"].is_object(), "{ticket}");
    let full = r.initiate().await;
    assert_eq!((&full["error_code"], &full["details"]),
               (&json!(101), &json!("Too many OTA uploads in flight (limit 1); retry once one completes")));
}

#[tokio::test]
async fn a_client_that_hangs_up_leaves_nothing_behind() {
    use tokio::io::AsyncWriteExt as _;
    let r = server(true).await;
    let head = format!("POST {} HTTP/1.1\r\nhost: x\r\ncontent-length: 1000\r\n\r\nhalf", path(&r.initiate().await));
    let mut socket = tokio::net::TcpStream::connect(r.addr).await.unwrap();
    socket.write_all(head.as_bytes()).await.unwrap();
    wait_for(|| r.files("ota-uploads") == 1).await;
    drop(socket);
    wait_for(|| r.files("ota-uploads") == 0).await;
    assert!(r.initiate().await["result"].is_object());
}

async fn wait_for(condition: impl Fn() -> bool) {
    for _ in 0..200 {
        if condition() { return; }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("it never happened");
}

#[tokio::test]
async fn other_requests_are_answered_as_in_matterjs_server() {
    let r = server(true).await;
    let missing = json!({"error": "Upload id missing; request one via the initiate_ota_upload command"});
    for path in ["/ota-upload", "/ota-upload/", "/ota-upload/..%2fota", "/ota-upload/ABC", "/ota-upload/a/b"] {
        assert_eq!(r.post(path, "x").await, (404, missing.clone()), "{path}");
    }
    let get = reqwest::get(format!("http://{}/ota-upload/x", r.addr)).await.unwrap();
    assert_eq!((get.status().as_u16(), get.headers()["allow"].to_str().unwrap()), (405, "POST"));

    let disabled = server(false).await;
    assert_eq!(disabled.post("/ota-upload/x", "x").await.0, 404);
    assert_eq!(disabled.initiate().await["details"], "OTA is disabled");
}
