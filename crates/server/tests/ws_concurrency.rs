//! Concurrent command execution on ONE connection, which is all Home Assistant
//! ever opens: a slow command must not hold up anything unrelated to it.
//!
//! The tests about ordering run on tokio's multi-thread runtime, as the server
//! does: on a single thread, tasks happen to start in the order they were spawned,
//! and an ordering bug would not show.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use matter_rs_controller::api::{CommandError, ConnId, Controller};
use matter_rs_wire::envelope::{CommandMessage, EventMessage};
use matter_rs_wire::server_info::ServerInfoMessage;
use serde_json::{json, Value};
use tokio::sync::{broadcast, Semaphore};
use tokio_tungstenite::tungstenite::Message;

mod common;
use common::{spawn_server, test_server_info};

/// Turns a hang into a failure; nothing here waits for it on success.
const CAP: Duration = Duration::from_secs(10);

/// Commands with a `gate` argument block until the test opens that gate, so no
/// test depends on timing. `started` and `finished` record `tag` arguments.
struct GatedController {
    events: broadcast::Sender<EventMessage>,
    gates: Mutex<HashMap<String, Arc<Semaphore>>>,
    started: Mutex<Vec<String>>,
    finished: Mutex<Vec<String>>,
    closed: Mutex<u32>,
}

impl GatedController {
    fn new() -> Arc<Self> {
        let (events, _) = broadcast::channel(1024);
        Arc::new(Self { events, gates: Default::default(), started: Default::default(),
                        finished: Default::default(), closed: Default::default() })
    }
    fn gate(&self, name: &str) -> Arc<Semaphore> {
        self.gates.lock().unwrap().entry(name.into()).or_insert_with(|| Arc::new(Semaphore::new(0))).clone()
    }
    fn open(&self, name: &str) { self.gate(name).add_permits(Semaphore::MAX_PERMITS / 2); }
    fn started(&self) -> Vec<String> { self.started.lock().unwrap().clone() }
    fn finished(&self) -> Vec<String> { self.finished.lock().unwrap().clone() }
}

#[async_trait::async_trait]
impl Controller for GatedController {
    fn server_info(&self) -> ServerInfoMessage { test_server_info() }
    fn node_count(&self) -> usize { 0 }
    async fn handle_command(&self, _conn: ConnId, cmd: &CommandMessage) -> Result<Value, CommandError> {
        let arg = |key: &str| cmd.args.get(key).and_then(Value::as_str).map(String::from);
        let tag = arg("tag").unwrap_or_default();
        self.started.lock().unwrap().push(tag.clone());
        if let Some(gate) = arg("gate") {
            let _ = self.gate(&gate).acquire().await.unwrap();
        }
        if let Some(event) = arg("emit") {
            self.events.send(EventMessage { event, data: Value::Null }).unwrap();
        }
        if cmd.command == "panic" { panic!("deliberate, from ws_concurrency.rs"); }
        self.finished.lock().unwrap().push(tag.clone());
        Ok(json!(tag))
    }
    fn connection_closed(&self, _conn: ConnId) { *self.closed.lock().unwrap() += 1; }
    fn subscribe_events(&self) -> broadcast::Receiver<EventMessage> { self.events.subscribe() }
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(c: Arc<GatedController>) -> (Ws, tokio::sync::watch::Sender<bool>) {
    let (addr, shutdown) = spawn_server(c).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    let _hello = next_json(&mut ws).await;
    (ws, shutdown)
}

async fn next_message(ws: &mut Ws) -> Message {
    tokio::time::timeout(CAP, ws.next()).await.expect("no frame from the server").unwrap().unwrap()
}

async fn next_json(ws: &mut Ws) -> Value {
    loop {
        if let Message::Text(t) = next_message(ws).await { return serde_json::from_str(&t).unwrap(); }
    }
}

async fn send(ws: &mut Ws, id: &str, command: &str, args: Value) {
    let frame = json!({"message_id": id, "command": command, "args": args});
    ws.send(Message::text(frame.to_string())).await.unwrap();
}

async fn until(what: &str, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(CAP, async {
        while !condition() { tokio::time::sleep(Duration::from_millis(2)).await; }
    }).await.unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

#[tokio::test]
async fn a_slow_command_blocks_neither_commands_nor_events_nor_pings() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    send(&mut ws, "l", "start_listening", json!({})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "l");

    send(&mut ws, "slow", "device_command", json!({"node_id": 1, "gate": "g", "tag": "slow"})).await;
    until("the slow command runs", || c.started().contains(&"slow".into())).await;

    send(&mut ws, "other-node", "device_command", json!({"node_id": 2})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "other-node");
    send(&mut ws, "local", "get_nodes", json!({})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "local");
    c.events.send(EventMessage { event: "node_updated".into(), data: json!(7) }).unwrap();
    assert_eq!(next_json(&mut ws).await, json!({"event": "node_updated", "data": 7}));
    ws.send(Message::Ping(vec![42])).await.unwrap();
    assert_eq!(next_message(&mut ws).await, Message::Pong(vec![42]));

    c.open("g");
    assert_eq!(next_json(&mut ws).await, json!({"message_id": "slow", "result": "slow"}));
}

/// matterjs-server sends what a command changed before it answers, whether the
/// connection runs the command itself or in a task.
#[tokio::test(flavor = "multi_thread")]
async fn events_of_a_command_precede_its_reply() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    // Before listening there is no event at all.
    send(&mut ws, "early", "import_test_node", json!({"emit": "node_added"})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "early");
    send(&mut ws, "l", "start_listening", json!({})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "l");
    for i in 0..50 {
        let command = if i % 2 == 0 { "import_test_node" } else { "interview_node" };
        send(&mut ws, &i.to_string(), command, json!({"node_id": 1, "emit": "changed"})).await;
        assert_eq!(next_json(&mut ws).await["event"], "changed", "{command}");
        assert_eq!(next_json(&mut ws).await["message_id"], i.to_string());
    }
}

/// Two commands for one node must reach it in the order they were sent: an "on"
/// overtaken by the "off" behind it leaves the light in the wrong state.
#[tokio::test(flavor = "multi_thread")]
async fn commands_for_one_node_run_one_at_a_time_in_order() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    for i in 0..20 {
        let gate = if i == 0 { json!("g") } else { Value::Null };
        send(&mut ws, &i.to_string(), "device_command",
             json!({"node_id": 1, "tag": i.to_string(), "gate": gate})).await;
    }
    // The reply proves the server has read all 20 by now.
    send(&mut ws, "after", "get_nodes", json!({"tag": "after"})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "after");
    assert!(!c.started().contains(&"1".into()), "ran beside its predecessor: {:?}", c.started());

    c.open("g");
    for i in 0..20 {
        assert_eq!(next_json(&mut ws).await["message_id"], i.to_string());
    }
}

/// A label change sent before a commissioning has to be done before it starts,
/// because the new device is stamped with the label of that moment.
#[tokio::test(flavor = "multi_thread")]
async fn commissioning_waits_for_the_fabric_label_before_it() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    send(&mut ws, "1", "set_default_fabric_label", json!({"tag": "label", "gate": "g"})).await;
    send(&mut ws, "2", "commission_with_code", json!({"tag": "commission"})).await;
    send(&mut ws, "3", "set_wifi_credentials", json!({"tag": "wifi"})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "3");
    assert!(!c.started().contains(&"commission".into()));
    c.open("g");
    assert_eq!(next_json(&mut ws).await["message_id"], "1");
    assert_eq!(next_json(&mut ws).await["message_id"], "2");
}

/// Credentials followed by a commissioning, both unawaited by the client: the
/// commissioning must see them, and two writes must land in the order sent.
#[tokio::test(flavor = "multi_thread")]
async fn credentials_are_stored_before_a_later_command_starts() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    let mut expected = Vec::new();
    for i in 0..20 {
        for command in ["set_wifi_credentials", "remove_wifi_credentials", "commission_with_code"] {
            let tag = format!("{command} {i}");
            send(&mut ws, &tag, command, json!({"tag": tag})).await;
            expected.push(tag);
        }
    }
    for _ in 0..expected.len() { next_json(&mut ws).await; }
    let started = c.started();
    let at = |tag: &str| started.iter().position(|t| t == tag).unwrap();
    for i in 0..20 {
        let set = at(&format!("set_wifi_credentials {i}"));
        let remove = at(&format!("remove_wifi_credentials {i}"));
        let commission = at(&format!("commission_with_code {i}"));
        assert!(set < remove && remove < commission, "round {i}: {started:?}");
    }
}

#[tokio::test]
async fn a_panicking_command_is_answered_and_the_connection_survives() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    send(&mut ws, "p", "panic", json!({})).await;
    let reply = next_json(&mut ws).await;
    assert_eq!(reply["message_id"], "p");
    assert_eq!(reply["error_code"], 0);
    assert_eq!(reply["details"], "internal error while handling panic");
    send(&mut ws, "next", "get_nodes", json!({})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "next");
}

/// A client that goes away mid-commissioning must not abort it. What was still
/// queued is dropped: after a reconnect it would run beside the commands of the new
/// connection, and a stale "off" could overtake a newer "on". The controller hears
/// about the closed connection when it closes and once the running command is done,
/// so nothing that command claimed in between stays claimed.
#[tokio::test(flavor = "multi_thread")]
async fn only_running_commands_outlive_the_connection() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    send(&mut ws, "1", "commission_with_code", json!({"tag": "commission", "gate": "g"})).await;
    send(&mut ws, "2", "set_default_fabric_label", json!({"tag": "label"})).await;
    // Fifteen more fill the slots, so the last one waits for a slot, not a lane.
    for node in 1..=15 {
        send(&mut ws, "n", "device_command", json!({"node_id": node, "tag": "device", "gate": "g"})).await;
    }
    send(&mut ws, "18", "device_command", json!({"node_id": 16, "tag": "no slot"})).await;
    send(&mut ws, "3", "get_nodes", json!({"tag": "read"})).await; // all are accepted by now
    assert_eq!(next_json(&mut ws).await["message_id"], "3");
    until("the slots are full", || c.started().len() == 17).await;
    drop(ws);
    until("the connection is closed", || *c.closed.lock().unwrap() == 1).await;

    c.open("g");
    until("the running commands finish", || c.finished().len() == 17).await;
    until("they are reported", || *c.closed.lock().unwrap() == 17).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = c.started();
    assert!(!started.contains(&"label".into()) && !started.contains(&"no slot".into()), "{started:?}");
    assert_eq!(*c.closed.lock().unwrap(), 17);
}

/// A command with nothing to wait for is not "queued", even if the client hangs up
/// right behind it.
#[tokio::test]
async fn a_command_sent_just_before_closing_still_runs() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    // Unflushed, so that the server gets the command and the close frame together.
    let frame = json!({"message_id": "1", "command": "device_command", "args": {"node_id": 1, "tag": "last"}});
    ws.feed(Message::text(frame.to_string())).await.unwrap();
    ws.close(None).await.unwrap();
    until("the command finishes", || c.finished() == ["last"]).await;
}

#[tokio::test]
async fn shutdown_ends_a_connection_with_a_command_in_flight() {
    let c = GatedController::new();
    let (mut ws, shutdown) = connect(c.clone()).await;
    send(&mut ws, "slow", "commission_with_code", json!({"gate": "g", "tag": "slow"})).await;
    until("the slow command runs", || c.started().contains(&"slow".into())).await;
    shutdown.send(true).unwrap();
    assert_eq!(next_json(&mut ws).await["event"], "server_shutdown");
    assert!(matches!(next_message(&mut ws).await, Message::Close(_)));
}

/// The cap counts running commands only: a queue behind one stuck node must not
/// use it up, and at the cap the rest waits while pings are still answered.
#[tokio::test(flavor = "multi_thread")]
async fn in_flight_commands_are_capped_without_blocking_pings() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    for i in 0..100 {
        send(&mut ws, &format!("queued{i}"), "device_command", json!({"node_id": 1, "gate": "g"})).await;
    }
    send(&mut ws, "free", "device_command", json!({"node_id": 2})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "free");

    for node in 10..50 {
        send(&mut ws, &format!("n{node}"), "device_command", json!({"node_id": node, "gate": "g"})).await;
    }
    ws.send(Message::Ping(vec![1])).await.unwrap();
    assert_eq!(next_message(&mut ws).await, Message::Pong(vec![1]));
    // "free" plus the 16 that fit: one for node 1, fifteen others.
    until("the slots are full", || c.started().len() == 17).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(c.started().len(), 17);

    c.open("g");
    for _ in 0..140 { assert!(next_json(&mut ws).await.get("result").is_some()); }
}

#[tokio::test]
async fn too_many_pending_commands_are_refused_with_their_message_id() {
    let c = GatedController::new();
    let (mut ws, _s) = connect(c.clone()).await;
    for i in 0..1024 {
        send(&mut ws, &i.to_string(), "device_command", json!({"node_id": 1, "gate": "g"})).await;
    }
    send(&mut ws, "extra", "device_command", json!({"node_id": 2})).await;
    let reply = next_json(&mut ws).await;
    assert_eq!(reply["message_id"], "extra");
    assert_eq!(reply["error_code"], 0);
    c.open("g");
    for _ in 0..1024 { next_json(&mut ws).await; }
    send(&mut ws, "again", "device_command", json!({"node_id": 2})).await;
    assert_eq!(next_json(&mut ws).await["message_id"], "again");
}
