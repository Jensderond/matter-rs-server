//! `/ble`: other programs lend us their Bluetooth (`--ble-proxy`).
//!
//! The clients, Home Assistant with its adapters and ESPHome proxies among them,
//! connect to us; we tell them what to scan for and connect to. The protocol is
//! matterjs-server's (docs/ble-proxy-protocol.md there), and what it leaves open is
//! done as matterjs-server does it. The other side of this module is the stack,
//! which sends [`ProxyRequest`]s.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use base64::prelude::{Engine as _, BASE64_STANDARD};
use futures_util::{SinkExt, StreamExt};
use matter_rs_stack::ble::{Advertisement, LinkWrite, ProxyLink, ProxyRequest};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{interval_at, timeout, Instant, MissedTickBehavior};

const PROTOCOL_VERSION: u64 = 1;

const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);
const PING_INTERVAL: Duration = Duration::from_secs(15);
/// Of silence, after which a client is taken to be gone.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(45);
/// How long a scan waits for the first client. Home Assistant connects on its own.
const CLIENT_WAIT: Duration = Duration::from_secs(30);
/// How long a device can be connected to after it was last reported.
const DEVICE_TTL: Duration = Duration::from_secs(15 * 60);

/// The largest message a client has a reason to send is a list of services.
const MAX_MESSAGE_SIZE: usize = 256 * 1024;

const CLOSE_HANDSHAKE_TIMEOUT: u16 = 4001;
const CLOSE_EXPECTED_HELLO: u16 = 4002;
const CLOSE_UNSUPPORTED_VERSION: u16 = 4003;

const OP_WRITE: u8 = 1;
const OP_NOTIFICATION: u8 = 2;

const MATTER_SERVICE: &str = "0000fff6-0000-1000-8000-00805f9b34fb";
const C1: &str = "18ee2ef5-263d-4559-959f-4f9c429f9d11";
const C2: &str = "18ee2ef5-263d-4559-959f-4f9c429f9d12";

/// The connected clients, and what they see.
#[derive(Default)]
struct Hub {
    state: Mutex<HubState>,
    /// The number of clients.
    count: watch::Sender<usize>,
    next_id: AtomicU64,
}

#[derive(Default)]
struct HubState {
    clients: Vec<Arc<Client>>,
    /// By the address the clients use.
    devices: HashMap<String, Device>,
    scan: Option<Scan>,
    last_scan_end: Option<Instant>,
}

struct Device {
    /// The ids of the clients that reported it. It belongs to the first.
    seen_by: Vec<u64>,
    last_seen: Instant,
}

struct Scan {
    id: u64,
    found: mpsc::UnboundedSender<Result<Advertisement, String>>,
}

#[derive(Clone)]
struct BleState {
    hub: Arc<Hub>,
    shutdown: watch::Receiver<bool>,
    allowed_origins: Arc<[String]>,
}

/// The `/ble` endpoint, and the requests it is to carry out.
pub fn router(
    mut requests: mpsc::UnboundedReceiver<ProxyRequest>,
    shutdown: watch::Receiver<bool>,
    allowed_origins: Arc<[String]>,
) -> Router {
    let hub = Arc::new(Hub::default());
    let state = BleState { hub: hub.clone(), shutdown, allowed_origins };
    tokio::spawn(async move {
        while let Some(request) = requests.recv().await {
            let hub = hub.clone();
            match request {
                ProxyRequest::Scan { found } => tokio::spawn(async move { hub.scan(found).await }),
                ProxyRequest::Connect { address, reply } => {
                    tokio::spawn(async move { hub.connect(&address, reply).await })
                }
            };
        }
    });
    Router::new().route("/ble", get(upgrade)).with_state(state)
}

async fn upgrade(headers: HeaderMap, State(state): State<BleState>, ws: WebSocketUpgrade) -> Response {
    if !crate::origin::is_allowed(&headers, &state.allowed_origins) {
        tracing::warn!(
            "refused a BLE proxy connection from a web page at {:?}; see --allowed-origin if it is yours",
            headers.get(header::ORIGIN)
        );
        return (StatusCode::FORBIDDEN, "origin not allowed").into_response();
    }
    ws.max_message_size(MAX_MESSAGE_SIZE).on_upgrade(move |socket| serve_client(socket, state))
}

impl Hub {
    fn state(&self) -> MutexGuard<'_, HubState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn add(&self, client: Arc<Client>) {
        let mut state = self.state();
        if state.scan.is_some() {
            client.start_scan();
        }
        state.clients.push(client);
        self.count.send_replace(state.clients.len());
    }

    /// Its devices go to the next client that also reported them.
    fn remove(&self, id: u64) {
        let mut state = self.state();
        state.clients.retain(|c| c.id != id);
        state.devices.retain(|_, device| {
            device.seen_by.retain(|seer| *seer != id);
            !device.seen_by.is_empty()
        });
        self.count.send_replace(state.clients.len());
    }

    fn discovered(&self, client: u64, data: &Value) {
        let Some(address) = data["address"].as_str() else { return };
        let service_data = data["service_data"].as_object().and_then(|all| {
            let (_, value) = all.iter().find(|(uuid, _)| canonical_uuid(uuid) == MATTER_SERVICE)?;
            BASE64_STANDARD.decode(value.as_str()?).ok()
        });
        // Anything else is not a device that is waiting to be commissioned.
        let Some(service_data) = service_data.filter(|d| d.len() == 8) else { return };
        if data["connectable"] == json!(false) {
            return;
        }

        let mut state = self.state();
        let now = Instant::now();
        let device = state
            .devices
            .entry(address.to_string())
            .or_insert_with(|| Device { seen_by: Vec::new(), last_seen: now });
        device.last_seen = now;
        if !device.seen_by.contains(&client) {
            tracing::debug!("BLE proxy client {client} sees {address} (rssi {})", data["rssi"]);
            device.seen_by.push(client);
        }
        if let Some(scan) = &state.scan {
            let _ = scan.found.send(Ok(Advertisement { address: address.to_string(), service_data }));
        }
    }

    /// Scan with every client, also those yet to come, until `found` is closed.
    async fn scan(&self, found: mpsc::UnboundedSender<Result<Advertisement, String>>) {
        let mut count = self.count.subscribe();
        let connected = tokio::select! {
            connected = timeout(CLIENT_WAIT, count.wait_for(|n| *n > 0)) => connected.is_ok(),
            _ = found.closed() => return,
        };
        if !connected {
            let _ = found.send(Err(format!(
                "BLE proxy client did not connect within {}s - cannot start scan",
                CLIENT_WAIT.as_secs()
            )));
            return;
        }

        let id = self.next_id();
        {
            let mut state = self.state();
            let state = &mut *state;
            let scan_end = state.last_scan_end;
            state.devices.retain(|_, d| scan_end.max(Some(d.last_seen)).is_some_and(|t| t.elapsed() < DEVICE_TTL));
            // The stack scans one at a time, but may be ahead of us noticing that the
            // last one is over. Clients report a device once per scan, so restart.
            let replaces = state.scan.replace(Scan { id, found: found.clone() }).is_some();
            for client in &state.clients {
                if replaces {
                    client.stop_scan();
                }
                client.start_scan();
            }
        }

        found.closed().await;
        let mut state = self.state();
        if state.scan.as_ref().is_some_and(|scan| scan.id == id) {
            state.scan = None;
            state.last_scan_end = Some(Instant::now());
            for client in &state.clients {
                client.stop_scan();
            }
        }
    }

    async fn connect(&self, address: &str, reply: oneshot::Sender<Result<ProxyLink, String>>) {
        let owner = {
            let state = self.state();
            let owner = state.devices.get(address).and_then(|d| d.seen_by.first().copied());
            state.clients.iter().find(|c| Some(c.id) == owner).cloned()
        };
        let link = match owner {
            Some(client) => client.connect(address, &reply).await,
            None => Err(format!("No connected BLE proxy client owns peripheral {address}")),
        };
        // If nobody wants it any more, this drops the link, and so disconnects.
        let _ = reply.send(link);
    }
}

type Reply = oneshot::Sender<Result<Value, String>>;

/// One connected client.
struct Client {
    id: u64,
    out: mpsc::UnboundedSender<Message>,
    inner: Mutex<ClientState>,
}

#[derive(Default)]
struct ClientState {
    /// Set once the socket is gone, after which nothing is added to the maps.
    closed: bool,
    next_command: u16,
    pending: HashMap<u16, Reply>,
    /// Where indications go, by connection handle.
    links: HashMap<u16, mpsc::UnboundedSender<Result<Vec<u8>, String>>>,
}

impl Client {
    fn inner(&self) -> MutexGuard<'_, ClientState> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Send a command. The result is for whoever waits for it.
    fn send(&self, command: &str, args: Option<Value>) -> (u16, oneshot::Receiver<Result<Value, String>>) {
        let (reply, result) = oneshot::channel();
        let mut inner = self.inner();
        while inner.pending.contains_key(&inner.next_command) {
            inner.next_command = inner.next_command.wrapping_add(1);
        }
        let id = inner.next_command;
        inner.next_command = id.wrapping_add(1);
        let mut frame = json!({ "id": id, "command": command });
        if let Some(args) = args {
            frame["args"] = args;
        }
        if !inner.closed && self.out.send(Message::Text(frame.to_string().into())).is_ok() {
            inner.pending.insert(id, reply);
        }
        (id, result)
    }

    async fn command(&self, command: &str, args: Value) -> Result<Value, String> {
        let (id, result) = self.send(command, Some(args));
        match timeout(COMMAND_TIMEOUT, result).await {
            Ok(Ok(result)) => result.map_err(|e| format!("{command} failed: {e}")),
            Ok(Err(_)) => Err("the BLE proxy client disconnected".into()),
            Err(_) => {
                self.inner().pending.remove(&id);
                Err(format!("the BLE proxy client did not answer {command}"))
            }
        }
    }

    /// Send a command whose outcome changes nothing.
    fn notify(&self, command: &'static str, args: Option<Value>) {
        let (_, result) = self.send(command, args);
        let client = self.id;
        tokio::spawn(async move {
            match timeout(COMMAND_TIMEOUT, result).await {
                Ok(Ok(Err(e))) if e.starts_with("already_scanning") || e.starts_with("not_scanning") => {}
                Ok(Ok(Err(e))) => tracing::warn!("BLE proxy client {client}: {command} failed: {e}"),
                Err(_) => tracing::warn!("BLE proxy client {client} did not answer {command}"),
                Ok(_) => {}
            }
        });
    }

    fn start_scan(&self) {
        self.notify("start_scan", Some(json!({ "service_uuids": ["fff6"], "allow_duplicates": false })));
    }

    fn stop_scan(&self) {
        self.notify("stop_scan", None);
    }

    /// Connect, and find the Matter characteristics.
    async fn connect(
        self: &Arc<Self>,
        address: &str,
        reply: &oneshot::Sender<Result<ProxyLink, String>>,
    ) -> Result<ProxyLink, String> {
        let connected = self.command("connect", json!({ "address": address })).await?;
        let Some(handle) = handle_of(&connected) else {
            return Err("the BLE proxy client connected without a connection_handle".into());
        };
        let mtu = connected["mtu"].as_u64().and_then(|mtu| u16::try_from(mtu).ok()).unwrap_or(0);
        let (indications_tx, indications) = mpsc::unbounded_channel();
        let connection = Connection { client: self.clone(), handle };
        {
            let mut inner = self.inner();
            if inner.closed {
                return Err("the BLE proxy client disconnected".into());
            }
            inner.links.insert(handle, indications_tx.clone());
        }
        if reply.is_closed() {
            return Err("given up".into());
        }

        let services = self.command("discover_services", json!({ "connection_handle": handle })).await?;
        let service = uuids(&services["services"]).find(|uuid| canonical_uuid(uuid) == MATTER_SERVICE);
        let service =
            service.ok_or_else(|| format!("Peripheral {address} does not have Matter BLE service"))?;
        let args = json!({ "connection_handle": handle, "service_uuid": service });
        let found = self.command("discover_characteristics", args).await?;
        let find = |wanted| {
            uuids(&found["characteristics"]).find(|uuid| canonical_uuid(uuid) == wanted).map(String::from)
        };
        let (Some(c1), Some(c2)) = (find(C1), find(C2)) else {
            return Err(format!(
                "Peripheral {address} missing required Matter characteristics (C1/C2)"
            ));
        };

        let (out, writes) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            if let Err(e) = connection.carry(writes, &c1, &c2).await {
                let _ = indications_tx.send(Err(e));
            }
        });
        Ok(ProxyLink { mtu, out, indications })
    }

    fn received(&self, hub: &Hub, message: Message) {
        match message {
            Message::Text(text) => match serde_json::from_str::<Value>(&text) {
                Ok(message) if message["event"].is_string() => self.event(hub, &message),
                Ok(message) if message["id"].is_u64() => self.response(&message),
                Ok(_) => tracing::warn!("BLE proxy client {}: ignoring an unknown message", self.id),
                Err(e) => tracing::warn!("BLE proxy client {}: ignoring invalid JSON: {e}", self.id),
            },
            Message::Binary(frame) => match frame.as_ref() {
                [OP_NOTIFICATION, high, low, value @ ..] => {
                    self.indicate(u16::from_be_bytes([*high, *low]), value.to_vec());
                }
                _ => tracing::debug!("BLE proxy client {}: ignoring a binary frame", self.id),
            },
            _ => {}
        }
    }

    fn event(&self, hub: &Hub, message: &Value) {
        let data = &message["data"];
        match message["event"].as_str().unwrap_or_default() {
            "device_discovered" => hub.discovered(self.id, data),
            "characteristic_notification" => {
                let value = data["value"].as_str().and_then(|v| BASE64_STANDARD.decode(v).ok());
                let is_c2 = data["characteristic_uuid"].as_str().is_some_and(|u| canonical_uuid(u) == C2);
                if let (Some(handle), Some(value), true) = (handle_of(data), value, is_c2) {
                    self.indicate(handle, value);
                }
            }
            "disconnected" => {
                let link = handle_of(data).and_then(|handle| self.inner().links.remove(&handle));
                if let Some(link) = link {
                    let reason = data["reason"].as_str().unwrap_or("no reason given");
                    let _ = link.send(Err(format!("the device disconnected: {reason}")));
                }
            }
            "scan_stopped" => {
                tracing::warn!("BLE proxy client {} stopped scanning: {}", self.id, data["reason"]);
            }
            other => tracing::debug!("BLE proxy client {}: ignoring event {other}", self.id),
        }
    }

    fn indicate(&self, handle: u16, value: Vec<u8>) {
        if let Some(link) = self.inner().links.get(&handle) {
            let _ = link.send(Ok(value));
        }
    }

    fn response(&self, message: &Value) {
        let id = message["id"].as_u64().and_then(|id| u16::try_from(id).ok());
        let reply = id.and_then(|id| self.inner().pending.remove(&id));
        let result = if message["success"] == json!(true) {
            Ok(message["result"].clone())
        } else {
            let text = |key: &str| message[key].as_str().unwrap_or_default().to_string();
            Err(format!("{}: {}", text("error"), text("message")))
        };
        match (reply, result) {
            (Some(reply), result) => {
                let _ = reply.send(result);
            }
            // A `connect` we gave up on. Nobody else will hang up.
            (None, Ok(result)) => {
                if let Some(handle) = handle_of(&result) {
                    self.notify("disconnect", Some(json!({ "connection_handle": handle })));
                }
            }
            (None, Err(_)) => {}
        }
    }

    /// The socket is gone: fail everything that waits for it.
    fn close(&self) {
        let mut inner = self.inner();
        inner.closed = true;
        inner.pending.clear();
        for (_, link) in inner.links.drain() {
            let _ = link.send(Err("the BLE proxy client disconnected".into()));
        }
    }
}

/// A GATT connection of a client, which ends with this.
struct Connection {
    client: Arc<Client>,
    handle: u16,
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Not in there any more: it is the device that hung up.
        if self.client.inner().links.remove(&self.handle).is_some() {
            self.client.notify("disconnect", Some(json!({ "connection_handle": self.handle })));
        }
    }
}

impl Connection {
    /// Carry out `writes`, until they end.
    async fn carry(
        self,
        mut writes: mpsc::UnboundedReceiver<LinkWrite>,
        c1: &str,
        c2: &str,
    ) -> Result<(), String> {
        while let Some(write) = writes.recv().await {
            match write {
                LinkWrite::Handshake(request) => {
                    let args = json!({
                        "connection_handle": self.handle,
                        "write_uuid": c1,
                        "write_value": BASE64_STANDARD.encode(request),
                        "write_response": true,
                        "subscribe_uuid": c2,
                    });
                    self.client.command("write_and_subscribe", args).await?;
                }
                LinkWrite::Segment(segment) => {
                    let [high, low] = self.handle.to_be_bytes();
                    let mut frame = vec![OP_WRITE, high, low];
                    frame.extend(segment);
                    let _ = self.client.out.send(Message::Binary(frame.into()));
                }
            }
        }
        Ok(())
    }
}

/// Wait for a `hello` we can work with.
async fn handshake(socket: &mut WebSocket) -> Result<(), Option<(u16, &'static str)>> {
    loop {
        let text = match socket.recv().await {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(_)) => continue,
            Some(Err(_)) | None => return Err(None),
        };
        let Ok(message) = serde_json::from_str::<Value>(&text) else {
            tracing::warn!("ignoring invalid JSON from a BLE proxy client");
            continue;
        };
        if message["type"] != "hello" {
            return Err(Some((CLOSE_EXPECTED_HELLO, "Expected hello message")));
        }
        let mut response = json!({ "type": "hello_response", "version": PROTOCOL_VERSION });
        let supported = message["version"] == json!(PROTOCOL_VERSION);
        if !supported {
            response["error"] = json!("unsupported_version");
            response["message"] = json!(format!(
                "Server supports protocol version {PROTOCOL_VERSION}, client sent version {}",
                message["version"]
            ));
        }
        socket.send(Message::Text(response.to_string().into())).await.map_err(|_| None)?;
        return if supported {
            Ok(())
        } else {
            Err(Some((CLOSE_UNSUPPORTED_VERSION, "Unsupported protocol version")))
        };
    }
}

async fn serve_client(mut socket: WebSocket, state: BleState) {
    let BleState { hub, mut shutdown, .. } = state;
    let hello = tokio::select! {
        hello = timeout(HELLO_TIMEOUT, handshake(&mut socket)) => {
            hello.unwrap_or(Err(Some((CLOSE_HANDSHAKE_TIMEOUT, "Handshake timeout"))))
        }
        _ = shutdown.wait_for(|stop| *stop) => Err(None),
    };
    if let Err(close) = hello {
        if let Some((code, reason)) = close {
            tracing::warn!("closing a BLE proxy connection: {reason}");
            let _ = socket.send(Message::Close(Some(CloseFrame { code, reason: reason.into() }))).await;
        }
        return;
    }

    let (out, mut outgoing) = mpsc::unbounded_channel();
    let client = Arc::new(Client { id: hub.next_id(), out, inner: Mutex::default() });
    // Runs on every way out, panics included.
    struct Leave(Arc<Hub>, Arc<Client>);
    impl Drop for Leave {
        fn drop(&mut self) {
            self.0.remove(self.1.id);
            self.1.close();
            tracing::info!("BLE proxy client {} disconnected", self.1.id);
        }
    }
    let _leave = Leave(hub.clone(), client.clone());
    tracing::info!("BLE proxy client {} connected", client.id);
    hub.add(client.clone());

    let (mut sink, mut stream) = socket.split();
    // Apart, so that a client that takes nothing in is still found to be silent.
    let write = async {
        let mut ping = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let message = tokio::select! {
                Some(message) = outgoing.recv() => message,
                _ = ping.tick() => Message::Ping(Default::default()),
            };
            if sink.send(message).await.is_err() {
                return;
            }
        }
    };
    let read = async {
        loop {
            match timeout(CLIENT_TIMEOUT, stream.next()).await {
                Ok(Some(Ok(message))) => client.received(&hub, message),
                Ok(_) => return,
                Err(_) => {
                    tracing::warn!("BLE proxy client {} stopped answering", client.id);
                    return;
                }
            }
        }
    };
    let stop = tokio::select! {
        () = write => false,
        () = read => false,
        _ = shutdown.wait_for(|stop| *stop) => true,
    };
    if stop {
        let _ = sink.send(Message::Close(None)).await;
    }
}

fn handle_of(data: &Value) -> Option<u16> {
    data["connection_handle"].as_u64().and_then(|handle| u16::try_from(handle).ok())
}

fn uuids(list: &Value) -> impl Iterator<Item = &str> {
    list.as_array().into_iter().flatten().filter_map(|entry| entry["uuid"].as_str())
}

/// Lowercase with dashes, from any of the spellings in use: short (`fff6`), without
/// dashes, or complete.
fn canonical_uuid(uuid: &str) -> String {
    let hex: String = uuid.chars().filter(|c| *c != '-').collect::<String>().to_ascii_lowercase();
    if !hex.is_ascii() || !matches!(hex.len(), 4 | 8 | 32) {
        return hex;
    }
    if hex.len() < 32 {
        return format!("{hex:0>8}-0000-1000-8000-00805f9b34fb");
    }
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuids_are_compared_whatever_their_spelling() {
        for spelling in ["fff6", "FFF6", "0000fff6", "0000FFF6-0000-1000-8000-00805F9B34FB",
            "0000fff600001000800000805f9b34fb"] {
            assert_eq!(canonical_uuid(spelling), MATTER_SERVICE, "{spelling}");
        }
        assert_eq!(canonical_uuid(&C1.to_uppercase().replace('-', "")), C1);
        assert_ne!(canonical_uuid("fff"), MATTER_SERVICE);
    }
}
