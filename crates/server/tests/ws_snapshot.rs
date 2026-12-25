//! `start_listening` against the real `MatterController`: no state change may fall
//! between the node snapshot it returns and the events that follow.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use matter_rs_controller::api::{CommandError, ConnId, Controller};
use matter_rs_controller::real::{LogLevels, MatterController};
use matter_rs_controller::stack_api::{fake::FakeStack, NodeConnState, StackEvent};
use matter_rs_controller::storage::{NodeRecord, ServerIdentity, Storage, IDENTITY_VERSION};
use matter_rs_wire::envelope::{CommandMessage, EventMessage};
use matter_rs_wire::server_info::ServerInfoMessage;
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::Message;

mod common;
use common::spawn_server;

const CAP: Duration = Duration::from_secs(10);

struct NopLog;
impl LogLevels for NopLog {
    fn get(&self) -> (String, Option<String>) { ("info".into(), None) }
    fn set(&self, _console: Option<&str>, _file: Option<&str>) {}
}

/// The real controller, with two node changes published once `start_listening` has
/// taken its snapshot but before the server has the reply. That window is far too
/// short in production to hit by chance without a flaky test.
struct ChangesDuringSnapshot {
    inner: Arc<MatterController>,
    stack_tx: mpsc::UnboundedSender<StackEvent>,
}

impl ChangesDuringSnapshot {
    /// Pushes `event` through the real NodeManager and waits until it is published.
    async fn publish(&self, event: StackEvent) {
        let mut events = self.inner.subscribe_events();
        self.stack_tx.send(event).unwrap();
        tokio::time::timeout(CAP, events.recv()).await.unwrap().unwrap();
    }
}

#[async_trait::async_trait]
impl Controller for ChangesDuringSnapshot {
    fn server_info(&self) -> ServerInfoMessage { self.inner.server_info() }
    fn node_count(&self) -> usize { self.inner.node_count() }
    async fn handle_command(&self, conn: ConnId, cmd: &CommandMessage) -> Result<Value, CommandError> {
        let result = self.inner.handle_command(conn, cmd).await;
        if cmd.command == "start_listening" {
            self.publish(StackEvent::NodeState {
                node_id: 5, state: NodeConnState::Connected { max_interval_secs: 60 } }).await;
            self.publish(StackEvent::AttributesChanged {
                node_id: 5, changes: vec![("1/6/0".into(), json!("after"))] }).await;
        }
        result
    }
    fn connection_closed(&self, conn: ConnId) { self.inner.connection_closed(conn) }
    fn subscribe_events(&self) -> broadcast::Receiver<EventMessage> { self.inner.subscribe_events() }
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn next_json(ws: &mut Ws) -> Value {
    loop {
        let msg = tokio::time::timeout(CAP, ws.next()).await.expect("no frame from the server");
        if let Message::Text(t) = msg.unwrap().unwrap() { return serde_json::from_str(&t).unwrap(); }
    }
}

#[tokio::test]
async fn changes_during_start_listening_follow_its_reply() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::open(dir.path()).unwrap());
    storage.save_node(&NodeRecord {
        node_id: 5, date_commissioned: "d".into(), last_interview: "l".into(), device_fabric_index: 1,
        addresses: vec![], attributes: serde_json::Map::new() }).unwrap();
    let identity = ServerIdentity {
        version: IDENTITY_VERSION, fabric_id: 1, vendor_id: 0xFFF1, controller_node_id: 112233,
        compressed_fabric_id: 7, ca_private_key: vec![], rcac_tlv: vec![],
        controller_private_key: vec![], controller_noc_tlv: vec![], ipk: vec![] };
    let (stack_tx, stack_rx) = mpsc::unbounded_channel();
    let inner = MatterController::new(Arc::new(FakeStack::new()), storage, identity, 1,
        "test".into(), false, Arc::new(NopLog), stack_rx);
    let controller = Arc::new(ChangesDuringSnapshot { inner, stack_tx });

    let (addr, _s) = spawn_server(controller.clone()).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    let _hello = next_json(&mut ws).await;
    controller.publish(StackEvent::AttributesChanged {
        node_id: 5, changes: vec![("1/6/0".into(), json!("before"))] }).await;

    ws.send(Message::text(r#"{"message_id":"1","command":"start_listening"}"#)).await.unwrap();
    // HA takes the next frame for the reply, whatever it is.
    let reply = next_json(&mut ws).await;
    assert_eq!(reply["message_id"], "1");
    assert_eq!(reply["result"][0]["available"], false);
    assert_eq!(reply["result"][0]["attributes"]["1/6/0"], "before");

    // Not preceded by the "before" update, which the snapshot already covers.
    let ev = next_json(&mut ws).await;
    assert_eq!(ev["event"], "node_updated");
    assert_eq!(ev["data"]["available"], true);
    let ev = next_json(&mut ws).await;
    assert_eq!(ev, json!({"event": "attribute_updated", "data": [5, "1/6/0", "after"]}));
}
