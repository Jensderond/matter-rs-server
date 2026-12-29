use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use matter_rs_controller::stub::StubController;
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

mod common;
use common::{spawn_server, spawn_server_allowing, spawn_server_multi, test_server_info};

async fn connect(addr: std::net::SocketAddr)
-> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    ws
}

async fn next_json(ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin)) -> Value {
    loop {
        match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => return serde_json::from_str(&t).unwrap(),
            _ => continue,
        }
    }
}

#[tokio::test]
async fn pushes_bare_server_info_on_connect() {
    let (addr, _s) = spawn_server(Arc::new(StubController::new(test_server_info()))).await;
    let mut ws = connect(addr).await;
    let hello = next_json(&mut ws).await;
    // Bare object: schema fields at top level, NO message_id envelope.
    assert_eq!(hello["schema_version"], 13);
    assert!(hello.get("message_id").is_none());
}

#[tokio::test]
async fn dispatches_commands_and_echoes_message_id() {
    let (addr, _s) = spawn_server(Arc::new(StubController::new(test_server_info()))).await;
    let mut ws = connect(addr).await;
    let _hello = next_json(&mut ws).await;

    ws.send(Message::text(r#"{"message_id":"abc","command":"get_nodes"}"#)).await.unwrap();
    let resp = next_json(&mut ws).await;
    assert_eq!(resp, json!({"message_id": "abc", "result": []}));

    ws.send(Message::text(r#"{"message_id":"x","command":"frobnicate"}"#)).await.unwrap();
    let resp = next_json(&mut ws).await;
    assert_eq!(resp["message_id"], "x");
    assert_eq!(resp["error_code"], 9);
}

#[tokio::test]
async fn malformed_json_gets_invalid_arguments_error() {
    let (addr, _s) = spawn_server(Arc::new(StubController::new(test_server_info()))).await;
    let mut ws = connect(addr).await;
    let _hello = next_json(&mut ws).await;

    ws.send(Message::text("{not json")).await.unwrap();
    let resp = next_json(&mut ws).await;
    assert_eq!(resp["error_code"], 8);
    assert_eq!(resp["message_id"], "");
}

#[tokio::test]
async fn opt_in_events_go_to_the_clients_that_used_their_command() {
    let stub = Arc::new(StubController::new(test_server_info()));
    let sender = stub.event_sender();
    let (addr, _s) = spawn_server(stub).await;
    let send = |event: &str, data: Value| {
        sender.send(matter_rs_wire::envelope::EventMessage { event: event.into(), data }).unwrap();
    };
    let (mut map, mut listener) = (connect(addr).await, connect(addr).await);
    for ws in [&mut map, &mut listener] { next_json(ws).await; }

    listener.send(Message::text(r#"{"message_id":"1","command":"start_listening"}"#)).await.unwrap();
    next_json(&mut listener).await;
    // The stub does not know the command. The client does, and that is what counts.
    map.send(Message::text(r#"{"message_id":"1","command":"get_network_topology"}"#)).await.unwrap();
    assert_eq!(next_json(&mut map).await["error_code"], 9);

    send("node_updated", json!(1));
    send("network_topology_updated", json!(2));
    send("thread_diagnostics_updated", json!(3));
    send("node_updated", json!(4));
    assert_eq!(next_json(&mut map).await["data"], 2);
    assert_eq!(next_json(&mut listener).await["data"], 1);
    assert_eq!(next_json(&mut listener).await["data"], 4);

    // Asking for one of them is not asking for the other, nor to listen.
    map.send(Message::text(r#"{"message_id":"2","command":"get_thread_border_routers"}"#)).await.unwrap();
    assert_eq!(next_json(&mut map).await["message_id"], "2");
    send("node_updated", json!(5));
    send("thread_diagnostics_updated", json!(6));
    assert_eq!(next_json(&mut map).await["data"], 6);
}

#[tokio::test]
async fn events_only_after_start_listening() {
    let stub = Arc::new(StubController::new(test_server_info()));
    let sender = stub.event_sender();
    let (addr, _s) = spawn_server(stub).await;
    let mut ws = connect(addr).await;
    let _hello = next_json(&mut ws).await;

    // Event before start_listening: must NOT be delivered.
    sender.send(matter_rs_wire::envelope::EventMessage { event: "node_added".into(), data: json!({"node_id": 5}) }).unwrap();

    ws.send(Message::text(r#"{"message_id":"1","command":"start_listening"}"#)).await.unwrap();
    let resp = next_json(&mut ws).await;
    assert_eq!(resp["message_id"], "1"); // the pre-listening event was dropped

    sender.send(matter_rs_wire::envelope::EventMessage { event: "node_updated".into(), data: json!({"node_id": 6}) }).unwrap();
    let ev = next_json(&mut ws).await;
    assert_eq!(ev, json!({"event": "node_updated", "data": {"node_id": 6}}));
}

#[tokio::test]
async fn shutdown_sends_server_shutdown_event_and_closes() {
    let stub = Arc::new(StubController::new(test_server_info()));
    let (addr, shutdown) = spawn_server(stub).await;
    let mut ws = connect(addr).await;
    let _hello = next_json(&mut ws).await;
    ws.send(Message::text(r#"{"message_id":"1","command":"start_listening"}"#)).await.unwrap();
    let _resp = next_json(&mut ws).await;

    shutdown.send(true).unwrap();
    let ev = next_json(&mut ws).await;
    assert_eq!(ev["event"], "server_shutdown");
    // Then the server closes the socket.
    loop {
        match ws.next().await {
            None | Some(Err(_)) => break,
            Some(Ok(Message::Close(_))) => break,
            Some(Ok(_)) => continue,
        }
    }
}

#[tokio::test]
async fn shutdown_reaches_a_connection_that_never_started_listening() {
    // ws.rs's docstring promises the shutdown frame "regardless of listening
    // state" — this connection never sends start_listening at all, so it
    // pins that the shutdown arm isn't accidentally gated on `listening`.
    let stub = Arc::new(StubController::new(test_server_info()));
    let (addr, shutdown) = spawn_server(stub).await;
    let mut ws = connect(addr).await;
    let _hello = next_json(&mut ws).await;

    shutdown.send(true).unwrap();
    let ev = next_json(&mut ws).await;
    assert_eq!(ev["event"], "server_shutdown");
    loop {
        match ws.next().await {
            None | Some(Err(_)) => break,
            Some(Ok(Message::Close(_))) => break,
            Some(Ok(_)) => continue,
        }
    }
}

#[tokio::test]
async fn two_listen_addresses_both_serve_health() {
    // Mirrors main.rs's per-`--listen-address` JoinSet loop: one router, two
    // independent listeners. Proves the multi-address path actually serves
    // both sockets, not just whichever one happens to be bound first.
    let stub = Arc::new(StubController::new(test_server_info()));
    let (addr_a, addr_b, _shutdown) = spawn_server_multi(stub).await;
    for addr in [addr_a, addr_b] {
        let body: Value = reqwest::get(format!("http://{addr}/health")).await.unwrap().json().await.unwrap();
        assert_eq!(body["node_count"], 0);
    }
}

/// Any web page opened on the LAN can reach this port, and browsers do not stop it
/// from opening a WebSocket. They do name the page, in a header scripts cannot set.
#[tokio::test]
async fn upgrades_from_a_foreign_web_origin_are_refused() {
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Error};
    let stub = Arc::new(StubController::new(test_server_info()));
    let (addr, _s) = spawn_server_allowing(stub, &["http://ha.local:8123"]).await;
    let upgrade = |origin: Option<String>| async move {
        let mut request = format!("ws://{addr}/ws").into_client_request().unwrap();
        if let Some(origin) = origin {
            request.headers_mut().insert("Origin", origin.parse().unwrap());
        }
        match tokio_tungstenite::connect_async(request).await {
            Ok((_, response)) => response.status().as_u16(),
            Err(Error::Http(response)) => response.status().as_u16(),
            Err(e) => panic!("{e}"),
        }
    };
    assert_eq!(upgrade(None).await, 101); // Home Assistant, and any other non-browser
    assert_eq!(upgrade(Some(format!("http://{addr}"))).await, 101);
    assert_eq!(upgrade(Some("http://ha.local:8123".into())).await, 101);
    assert_eq!(upgrade(Some("http://evil.example".into())).await, 403);
    assert_eq!(upgrade(Some("null".into())).await, 403);
}
