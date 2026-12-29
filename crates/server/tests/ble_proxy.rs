//! `/ble`, with scripted proxy clients on one side and scripted requests of the
//! stack on the other.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use matter_rs_stack::ble::{Advertisement, LinkWrite, ProxyLink, ProxyRequest};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

const SERVICE: &str = "0000FFF6-0000-1000-8000-00805F9B34FB";
const C1: &str = "18EE2EF5-263D-4559-959F-4F9C429F9D11";
const C2: &str = "18ee2ef5-263d-4559-959f-4f9c429f9d12";

struct Server {
    addr: SocketAddr,
    requests: mpsc::UnboundedSender<ProxyRequest>,
    stop: watch::Sender<bool>,
}

impl Server {
    async fn start() -> Self {
        let (requests, rx) = mpsc::unbounded_channel();
        let (stop, shutdown) = watch::channel(false);
        let origins: std::sync::Arc<[String]> = ["http://ha.local:8123".to_string()].into();
        let router = matter_rs_server::ble::router(rx, shutdown, origins);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { addr, requests, stop }
    }

    fn scan(&self) -> mpsc::UnboundedReceiver<Result<Advertisement, String>> {
        let (found, rx) = mpsc::unbounded_channel();
        assert!(self.requests.send(ProxyRequest::Scan { found }).is_ok());
        rx
    }

    fn connect(&self, address: &str) -> oneshot::Receiver<Result<ProxyLink, String>> {
        let (reply, rx) = oneshot::channel();
        assert!(self.requests.send(ProxyRequest::Connect { address: address.into(), reply }).is_ok());
        rx
    }

    async fn socket(&self) -> Client {
        Client(connect_async(format!("ws://{}/ble", self.addr)).await.unwrap().0)
    }

    /// A client that is past the handshake.
    async fn client(&self) -> Client {
        let mut client = self.socket().await;
        client.send(json!({"type": "hello", "version": 1})).await;
        assert_eq!(client.next().await, json!({"type": "hello_response", "version": 1}));
        client
    }
}

struct Client(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Client {
    async fn send(&mut self, message: Value) {
        self.0.send(Message::Text(message.to_string())).await.unwrap();
    }

    async fn message(&mut self) -> Message {
        let next = tokio::time::timeout(Duration::from_secs(5), self.0.next());
        next.await.expect("nothing arrived").expect("the socket ended").unwrap()
    }

    async fn next(&mut self) -> Value {
        match self.message().await {
            Message::Text(text) => serde_json::from_str(&text).unwrap(),
            other => panic!("expected JSON, got {other:?}"),
        }
    }

    async fn close_code(&mut self) -> u16 {
        match self.message().await {
            Message::Close(Some(frame)) => frame.code.into(),
            other => panic!("expected a close, got {other:?}"),
        }
    }

    /// Expect `command` and answer it; returns its arguments.
    async fn answer(&mut self, command: &str, result: Value) -> Value {
        let message = self.next().await;
        assert_eq!(message["command"], command, "{message}");
        self.send(json!({"id": message["id"], "success": true, "result": result})).await;
        message["args"].clone()
    }

    async fn report(&mut self, address: &str) {
        self.send(json!({"event": "device_discovered", "data": {
            "address": address, "name": null, "rssi": -60, "connectable": true,
            "service_data": {(SERVICE): "AAAP8f8AgAA="},
        }})).await;
    }

    /// Nothing more to read, which a pong proves.
    async fn assert_quiet(&mut self) {
        self.0.send(Message::Ping(vec![1])).await.unwrap();
        assert_eq!(self.message().await, Message::Pong(vec![1]));
    }

    /// Answer everything up to an open connection with handle 7.
    async fn accept_connection(&mut self, address: &str) {
        let args = self.answer("connect", json!({"connection_handle": 7, "mtu": 247})).await;
        assert_eq!(args, json!({"address": address}));
        let args = self.answer("discover_services", json!({"services": [{"uuid": "1800"}, {"uuid": SERVICE}]})).await;
        assert_eq!(args, json!({"connection_handle": 7}));
        let found = json!({"characteristics": [
            {"uuid": C1, "properties": ["write"]}, {"uuid": C2, "properties": ["indicate"]},
        ]});
        let args = self.answer("discover_characteristics", found).await;
        assert_eq!(args, json!({"connection_handle": 7, "service_uuid": SERVICE}));
    }
}

async fn found(scan: &mut mpsc::UnboundedReceiver<Result<Advertisement, String>>) -> Advertisement {
    let next = tokio::time::timeout(Duration::from_secs(5), scan.recv());
    next.await.expect("nothing found").unwrap().unwrap()
}

/// A server with one client, connected to `AA`.
async fn linked() -> (Server, Client, ProxyLink) {
    let server = Server::start().await;
    let mut client = server.client().await;
    let mut scan = server.scan();
    client.answer("start_scan", json!({})).await;
    client.report("AA").await;
    found(&mut scan).await;
    drop(scan);
    client.answer("stop_scan", json!({})).await;
    let link = server.connect("AA");
    client.accept_connection("AA").await;
    let link = link.await.unwrap().unwrap();
    (server, client, link)
}

#[tokio::test]
async fn without_the_flag_there_is_no_endpoint() {
    let (addr, _stop) = common::spawn_server(std::sync::Arc::new(
        matter_rs_controller::stub::StubController::new(common::test_server_info()),
    ))
    .await;
    assert!(connect_async(format!("ws://{addr}/ble")).await.unwrap_err().to_string().contains("404"));
}

#[tokio::test]
async fn a_foreign_origin_is_refused() {
    let server = Server::start().await;
    for (origin, allowed) in [("http://evil.example", false), ("http://ha.local:8123", true)] {
        let mut request = format!("ws://{}/ble", server.addr).into_client_request().unwrap();
        request.headers_mut().insert("origin", origin.parse().unwrap());
        let result = connect_async(request).await;
        assert_eq!(result.is_ok(), allowed, "{origin}");
        if let Err(e) = result {
            assert!(e.to_string().contains("403"), "{e}");
        }
    }
}

#[tokio::test]
async fn the_handshake_is_checked() {
    let server = Server::start().await;

    let mut other_version = server.socket().await;
    other_version.send(json!({"type": "hello", "version": 2})).await;
    assert_eq!(other_version.next().await, json!({
        "type": "hello_response", "version": 1, "error": "unsupported_version",
        "message": "Server supports protocol version 1, client sent version 2",
    }));
    assert_eq!(other_version.close_code().await, 4003);

    let mut rude = server.socket().await;
    rude.0.send(Message::Text("{".into())).await.unwrap(); // ignored
    rude.send(json!({"event": "device_discovered", "data": {}})).await;
    assert_eq!(rude.close_code().await, 4002);

    let mut silent = server.socket().await;
    let close = tokio::time::timeout(Duration::from_secs(12), silent.0.next()).await;
    assert!(matches!(close, Ok(Some(Ok(Message::Close(Some(f))))) if u16::from(f.code) == 4001));
}

#[tokio::test]
async fn a_scan_covers_every_client_and_ends_with_its_receiver() {
    let server = Server::start().await;
    let mut first = server.client().await;
    let mut scan = server.scan();
    let args = first.answer("start_scan", json!({})).await;
    assert_eq!(args, json!({"service_uuids": ["fff6"], "allow_duplicates": false}));
    let mut late = server.client().await;
    late.answer("start_scan", json!({})).await;

    // Not waiting to be commissioned, or not to be connected to.
    late.send(json!({"event": "device_discovered", "data": {"address": "no data"}})).await;
    late.send(json!({"event": "device_discovered", "data": {
        "address": "not connectable", "connectable": false, "service_data": {"fff6": "AAAP8f8AgAA="}}})).await;
    late.report("AA").await;
    let ad = found(&mut scan).await;
    assert_eq!((ad.address.as_str(), ad.service_data.len()), ("AA", 8));

    drop(scan);
    for client in [&mut first, &mut late] {
        let stop = client.next().await;
        assert_eq!((&stop["command"], stop.get("args")), (&json!("stop_scan"), None));
    }
}

/// Clients report a device once per scan, so the next one has to be a new one to
/// them even if it is asked for before the last is over.
#[tokio::test]
async fn a_scan_that_replaces_another_restarts_it() {
    let server = Server::start().await;
    let mut client = server.client().await;
    let old = server.scan();
    client.answer("start_scan", json!({})).await;
    let mut new = server.scan();
    client.answer("stop_scan", json!({})).await;
    client.answer("start_scan", json!({})).await;
    drop(old);
    client.assert_quiet().await;
    client.report("AA").await;
    assert_eq!(found(&mut new).await.address, "AA");
}

#[tokio::test]
async fn a_connection_carries_segments_and_indications() {
    let (_server, mut client, mut link) = linked().await;
    assert_eq!(link.mtu, 247);

    link.out.send(LinkWrite::Handshake(vec![0x65, 0x6c])).ok().unwrap();
    link.out.send(LinkWrite::Segment(vec![1, 2])).ok().unwrap();
    let args = client.answer("write_and_subscribe", json!({})).await;
    assert_eq!(args, json!({"connection_handle": 7, "write_uuid": C1, "write_value": "ZWw=",
        "write_response": true, "subscribe_uuid": C2}));
    assert_eq!(client.message().await, Message::Binary(vec![1, 0, 7, 1, 2]));

    client.0.send(Message::Binary(vec![2, 0, 7, 3, 4])).await.unwrap();
    client.0.send(Message::Binary(vec![2, 0, 8, 5])).await.unwrap(); // another connection
    client.send(json!({"event": "characteristic_notification", "data": {
        "connection_handle": 7, "characteristic_uuid": C2.to_uppercase(), "value": "Bgc="}})).await;
    assert_eq!(link.indications.recv().await.unwrap().unwrap(), [3, 4]);
    assert_eq!(link.indications.recv().await.unwrap().unwrap(), [6, 7]);

    drop(link);
    assert_eq!(client.answer("disconnect", json!({})).await, json!({"connection_handle": 7}));
    client.assert_quiet().await;
}

#[tokio::test]
async fn a_lost_connection_is_reported_and_not_disconnected_again() {
    let (_server, mut client, mut link) = linked().await;
    client.send(json!({"event": "disconnected", "data": {"connection_handle": 7, "reason": "timeout"}})).await;
    let reason = link.indications.recv().await.unwrap().unwrap_err();
    assert_eq!(reason, "the device disconnected: timeout");
    drop(link);
    client.assert_quiet().await;

    let (_server, client, mut link) = linked().await;
    drop(client);
    assert!(link.indications.recv().await.unwrap().unwrap_err().contains("client disconnected"));
}

#[tokio::test]
async fn failures_of_the_client_are_passed_on() {
    let (_server, mut client, mut link) = linked().await;
    link.out.send(LinkWrite::Handshake(vec![0x65])).ok().unwrap();
    let message = client.next().await;
    client.send(json!({"id": message["id"], "success": false, "error": "write_failed", "message": "no"})).await;
    let reason = link.indications.recv().await.unwrap().unwrap_err();
    assert_eq!(reason, "write_and_subscribe failed: write_failed: no");
    client.answer("disconnect", json!({})).await;
}

#[tokio::test]
async fn a_device_belongs_to_the_first_client_and_then_to_the_next() {
    let server = Server::start().await;
    let mut scan = server.scan(); // waits for the first client
    let mut first = server.client().await;
    first.answer("start_scan", json!({})).await;
    let mut second = server.client().await;
    second.answer("start_scan", json!({})).await;
    first.report("AA").await;
    found(&mut scan).await;
    second.report("AA").await;
    found(&mut scan).await;
    first.report("BB").await;
    found(&mut scan).await;

    let link = server.connect("AA");
    first.accept_connection("AA").await;
    let mut link = link.await.unwrap().unwrap();
    drop(first);
    assert!(link.indications.recv().await.unwrap().is_err());

    let link = server.connect("AA");
    second.accept_connection("AA").await;
    link.await.unwrap().unwrap();
    let error = server.connect("BB").await.unwrap().err().unwrap();
    assert_eq!(error, "No connected BLE proxy client owns peripheral BB");
}

#[tokio::test]
async fn a_connection_nobody_waits_for_is_given_up() {
    let server = Server::start().await;
    let mut client = server.client().await;
    let mut scan = server.scan();
    client.answer("start_scan", json!({})).await;
    client.report("AA").await;
    found(&mut scan).await;
    drop(server.connect("AA"));
    client.answer("connect", json!({"connection_handle": 7, "mtu": 23})).await;
    assert_eq!(client.answer("disconnect", json!({})).await, json!({"connection_handle": 7}));
}

#[tokio::test]
async fn a_device_without_the_matter_service_is_refused() {
    let server = Server::start().await;
    let mut client = server.client().await;
    let mut scan = server.scan();
    client.answer("start_scan", json!({})).await;
    client.report("AA").await;
    found(&mut scan).await;
    let link = server.connect("AA");
    client.answer("connect", json!({"connection_handle": 7, "mtu": 23})).await;
    client.answer("discover_services", json!({"services": [{"uuid": "1800"}]})).await;
    let error = link.await.unwrap().err().unwrap();
    assert_eq!(error, "Peripheral AA does not have Matter BLE service");
    client.answer("disconnect", json!({})).await;
}

#[tokio::test]
async fn clients_are_told_when_the_server_stops() {
    let server = Server::start().await;
    let mut client = server.client().await;
    server.stop.send(true).unwrap();
    assert!(matches!(client.message().await, Message::Close(_)));
}
