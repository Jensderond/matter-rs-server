//! WebSocket connection actor.
//!
//! Protocol (matches python-matter-server / node-server clients):
//! 1. On connect, push the bare `ServerInfoMessage` JSON (no envelope).
//! 2. For each inbound text frame, parse a `CommandMessage` and dispatch it
//!    to the `Controller`, replying with a `SuccessResult` or `ErrorResult`.
//! 3. Malformed JSON (or a message missing required fields) yields an
//!    `ErrorResult` with `message_id: ""` and `error_code: 8`
//!    (`ServerErrorCode::InvalidArguments`) — provisional; plan 3 verifies
//!    this against Node fixtures.
//! 4. `start_listening` additionally flips the connection into listening
//!    mode; controller events are forwarded as `{"event","data"}` frames
//!    only while listening, dropped otherwise. The subscription begins right
//!    *before* `start_listening` takes its node snapshot: older events are in
//!    the snapshot already, and whatever lands while it is being built is sent
//!    after the reply. A client may see such a change twice, but never miss it.
//!    The exception is [`opt_in_event`]: those events go to the connections that
//!    used the matching command, listening or not. A client from before they
//!    existed may not survive an event it does not know.
//! 5. Commands run concurrently: anything that may wait on a device gets its own
//!    task, so one offline node cannot hold up the other commands, the events,
//!    the pings or the shutdown of a connection (Home Assistant uses exactly
//!    one). Replies carry their own `message_id` and may come back in any order.
//!    See [`schedule`] for what is still ordered, and why. When the client
//!    disconnects, running commands finish and commands still waiting for their
//!    turn are dropped.
//! 6. A `true` on the shared shutdown watch (or the sender being dropped)
//!    sends a `{"event":"server_shutdown","data":null}` frame and closes
//!    the connection, regardless of listening state.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{ConnectInfo, Extension, State, WebSocketUpgrade};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{FutureExt, SinkExt};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::sync::{broadcast, mpsc, oneshot, Semaphore};
use tokio::time::{Instant, MissedTickBehavior};

use matter_rs_controller::api::{ConnId, Controller};
use matter_rs_wire::envelope::{CommandMessage, ErrorResult, EventMessage, SuccessResult};
use matter_rs_wire::error::ServerErrorCode;

use crate::http::AppState;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Commands of one connection that may be talking to devices at the same time;
/// the rest wait for a free slot. A quarter of rs-matter's session table
/// (`max-sessions-64` in `crates/stack`), because every unreachable node a
/// command tries to resolve claims a session next to the ones the supervisors
/// already hold.
const MAX_IN_FLIGHT: usize = 16;

/// Commands of one connection that may be unanswered, running or waiting. Beyond
/// this a command is refused with an error reply. Refused rather than left
/// unread: pings and the close frame arrive on the same stream, behind the
/// commands, so a server that stops reading also stops answering those.
const MAX_PENDING: usize = 1024;

pub async fn ws_upgrade(
    headers: HeaderMap, peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    State(state): State<AppState>, ws: WebSocketUpgrade,
) -> Response {
    if !crate::origin::is_allowed(&headers, &state.allowed_origins) {
        tracing::warn!(
            "refused a WebSocket connection from a web page at {:?}; see --allowed-origin if it is yours",
            headers.get(header::ORIGIN)
        );
        return (StatusCode::FORBIDDEN, "origin not allowed").into_response();
    }
    let peer = peer.map(|Extension(info)| info.0.ip());
    ws.on_upgrade(move |socket| handle_connection(socket, state, peer))
}

/// How often to ping a client. Without traffic a proxy closes the connection, some of
/// them after a minute.
const PING_INTERVAL: Duration = Duration::from_secs(30);

/// How many pings may go unanswered before the client counts as gone.
const MAX_UNANSWERED_PINGS: u32 = 3;

async fn handle_connection(mut socket: WebSocket, state: AppState, peer: Option<IpAddr>) {
    let conn = ConnId(NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed));

    // Guard: connection_closed fires on every exit path, including panics.
    struct CloseGuard {
        controller: Arc<dyn Controller>,
        conn: ConnId,
    }
    impl Drop for CloseGuard {
        fn drop(&mut self) {
            self.controller.connection_closed(self.conn);
        }
    }
    let _close_guard = CloseGuard { controller: state.controller.clone(), conn };
    state.controller.connection_opened(conn, peer);

    // 1. Unsolicited, bare server_info (matterjs-server behavior).
    let info = state.controller.server_info();
    if socket
        .send(Message::Text(serde_json::to_string(&info).unwrap().into()))
        .await
        .is_err()
    {
        return;
    }

    let mut events = state.controller.subscribe_events();
    let mut shutdown = state.shutdown.clone();
    let mut listening = false;
    let mut opted_in: HashSet<&'static str> = HashSet::new();
    // Declared after `_close_guard`, so dropped before it: `Commands::spawn`
    // relies on the receiver being gone by the time `connection_closed` runs.
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<String>();
    let mut commands = Commands::new(state.controller.clone(), conn, reply_tx);

    let mut ping = tokio::time::interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
    // After a suspended machine wakes up, one ping is enough.
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut unanswered_pings = 0;

    loop {
        tokio::select! {
            msg = socket.recv() => {
                let Some(Ok(msg)) = msg else { return };
                // Not only a pong: any message shows that the client is there.
                unanswered_pings = 0;
                let Message::Text(text) = msg else { continue };
                let cmd: CommandMessage = match serde_json::from_str(&text) {
                    Ok(cmd) => cmd,
                    Err(e) => {
                        let frame = error_frame(String::new(), ServerErrorCode::InvalidArguments, e.to_string());
                        if socket.send(Message::Text(frame.into())).await.is_err() { return; }
                        continue;
                    }
                };
                // Even when the command fails: it is the client that shows it knows them.
                opted_in.extend(opt_in_event(&cmd.command));
                // Opted-in events the switch to a new receiver would lose.
                let mut held_back = Vec::new();
                let frame = match schedule(&cmd) {
                    Schedule::Inline => {
                        let starts_listening = cmd.command == "start_listening" && !listening;
                        if starts_listening {
                            // Before the snapshot, not after it: discarding events
                            // afterwards loses the ones newer than the snapshot, and a
                            // lost `node_updated` leaves that node unavailable in HA
                            // until its next change. The controller updates its
                            // registry before it publishes, so everything the old
                            // receiver still held is in the snapshot.
                            let mut old = std::mem::replace(&mut events, state.controller.subscribe_events());
                            held_back.extend(std::iter::from_fn(|| old.try_recv().ok())
                                .filter(|ev| opted_in.contains(ev.event.as_str())));
                        }
                        let (frame, ok) = execute(&*state.controller, conn, cmd).await;
                        if listening && !forward_pending(&mut socket, &mut events, &opted_in).await { return; }
                        listening |= starts_listening && ok;
                        Some(frame)
                    }
                    Schedule::Ordered(lane) => commands.spawn(cmd, Some(lane)),
                    Schedule::Concurrent => commands.spawn(cmd, None),
                };
                if let Some(frame) = frame {
                    if socket.send(Message::Text(frame.into())).await.is_err() { return; }
                }
                for ev in held_back {
                    let frame = serde_json::to_string(&ev).unwrap();
                    if socket.send(Message::Text(frame.into())).await.is_err() { return; }
                }
            }
            // `commands` keeps a sender, so this never yields `None`.
            Some(frame) = replies.recv() => {
                commands.pending -= 1;
                if listening && !forward_pending(&mut socket, &mut events, &opted_in).await { return; }
                if socket.send(Message::Text(frame.into())).await.is_err() { return; }
            }
            ev = events.recv() => {
                match ev {
                    Ok(ev) if is_wanted(&ev.event, listening, &opted_in) => {
                        let frame = serde_json::to_string(&ev).unwrap();
                        if socket.send(Message::Text(frame.into())).await.is_err() { return; }
                    }
                    Ok(_) => {}                       // not for this client: drop
                    // The consumer (this connection) fell behind the broadcast buffer
                    // and lost `n` events. That is a real gap in what the client sees,
                    // so it earns a warning even though we keep serving — there is no
                    // way to recover the lost events, only to flag that it happened.
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!("connection dropped {n} events (slow consumer)");
                    }
                    // The controller owns the sender for its lifetime (see
                    // `subscribe_events`), so `Closed` only happens at shutdown, which
                    // the watch-channel arm below already handles. Silent on purpose.
                    Err(RecvError::Closed) => {}
                }
            }
            _ = ping.tick() => {
                if unanswered_pings >= MAX_UNANSWERED_PINGS {
                    tracing::info!(
                        "closing a connection: no pong or message for {MAX_UNANSWERED_PINGS} keepalive pings");
                    return;
                }
                unanswered_pings += 1;
                if socket.send(Message::Ping(Default::default())).await.is_err() { return; }
            }
            res = shutdown.changed() => {
                // A dropped sender (Err) is treated as shutdown too — otherwise
                // changed() returns Err instantly forever and this arm busy-loops.
                if res.is_err() || *shutdown.borrow() {
                    let bye = serde_json::json!({"event": "server_shutdown", "data": null});
                    let _ = socket.send(Message::Text(bye.to_string().into())).await;
                    let _ = socket.close().await;
                    return;
                }
            }
        }
    }
}

/// Sends the events that are waiting, ahead of a reply: what a command changed reaches
/// the client before the command's result, as with matterjs-server. False when the
/// client is gone.
async fn forward_pending(
    socket: &mut WebSocket, events: &mut broadcast::Receiver<EventMessage>, opted_in: &HashSet<&str>,
) -> bool {
    // No more than are waiting now, or a busy sender could hold up the reply.
    for _ in 0..events.len() {
        match events.try_recv() {
            Ok(ev) if is_wanted(&ev.event, true, opted_in) => {
                let frame = serde_json::to_string(&ev).unwrap();
                if socket.send(Message::Text(frame.into())).await.is_err() { return false; }
            }
            Ok(_) => {}
            Err(TryRecvError::Lagged(n)) => tracing::warn!("connection dropped {n} events (slow consumer)"),
            Err(_) => break,
        }
    }
    true
}

const OPT_IN_EVENTS: &[&str] = &["network_topology_updated", "thread_diagnostics_updated"];

/// The event a connection receives from now on because it used this command.
fn opt_in_event(command: &str) -> Option<&'static str> {
    match command {
        "get_network_topology" => Some("network_topology_updated"),
        "get_thread_diagnostics" | "get_thread_border_routers" => Some("thread_diagnostics_updated"),
        _ => None,
    }
}

fn is_wanted(event: &str, listening: bool, opted_in: &HashSet<&str>) -> bool {
    if OPT_IN_EVENTS.contains(&event) { opted_in.contains(event) } else { listening }
}

/// How a command runs relative to the others on its connection.
#[derive(Debug, PartialEq, Eq)]
enum Schedule {
    /// In the connection loop, answered before the next frame is read.
    Inline,
    /// In its own task, after every earlier command in the same lane has finished.
    Ordered(Lane),
    /// In its own task, ordered against nothing.
    Concurrent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Lane {
    Node(u64),
    Fabric,
}

/// What stays ordered now that commands overlap.
///
/// Node starts every command as its frame arrives and orders nothing after that.
/// JavaScript gives it one guarantee for free, though: each handler runs up to its
/// first await before the next one starts, so commands at least *begin* in arrival
/// order. Tasks on tokio's thread pool do not even do that, hence:
///
/// - **Inline**: commands that answer from memory or our own config and never
///   wait on a device. `start_listening` has to be here (its reply must precede
///   every event frame, because HA takes the next frame for that reply), and so do
///   the credential writes: two of them must land in the order sent, and
///   `set_wifi_credentials` before the `commission_with_code` that follows it.
/// - **One lane per node**: an "on" and an "off" sent back to back would otherwise
///   race to the device and leave it in either state. An interview belongs here as
///   well: it replaces the cached attributes with what it read, so a command
///   overlapping it could have its result overwritten by an older value. A slow
///   node still delays its own commands, but nobody else's.
/// - **One lane for the fabric**: commissioning stamps the current fabric label on
///   the new device, so a label change sent before it has to be finished.
///
/// Anything else, unknown names included, is `Concurrent`: forgetting to list a
/// new command here costs ordering, never a blocked connection.
fn schedule(cmd: &CommandMessage) -> Schedule {
    match cmd.command.as_str() {
        "start_listening" | "server_info" | "get_nodes" | "get_node" | "diagnostics"
        | "set_wifi_credentials" | "set_thread_dataset" | "remove_wifi_credentials"
        | "remove_thread_dataset" | "get_all_credentials" | "get_fabric_label"
        | "get_loglevel" | "set_loglevel" | "import_test_node"
        | "parse_onboarding_payload" => Schedule::Inline,

        "device_command" | "batched_device_commands" | "read_attribute" | "read"
        | "write_attribute" | "write_atomic_attribute" | "interview_node"
        | "remove_node" | "open_commissioning_window" | "get_matter_fabrics"
        | "remove_matter_fabric" | "set_acl_entry" | "set_node_binding" => {
            match cmd.args.get("node_id").and_then(serde_json::Value::as_u64) {
                Some(node_id) => Schedule::Ordered(Lane::Node(node_id)),
                // No usable node id: the handler answers with an argument error.
                None => Schedule::Concurrent,
            }
        }

        "set_default_fabric_label" | "commission_with_code" | "commission_on_network" => {
            Schedule::Ordered(Lane::Fabric)
        }

        _ => Schedule::Concurrent,
    }
}

/// The commands of one connection that run in their own task.
struct Commands {
    controller: Arc<dyn Controller>,
    conn: ConnId,
    replies: mpsc::UnboundedSender<String>,
    /// Spawned and not yet answered. Counted by the connection loop, which sees
    /// exactly one reply per task (`execute` also answers for a panic).
    pending: usize,
    slots: Arc<Semaphore>,
    /// Per lane, resolves when the last command that joined it is finished.
    lanes: HashMap<Lane, oneshot::Receiver<()>>,
}

impl Commands {
    fn new(controller: Arc<dyn Controller>, conn: ConnId, replies: mpsc::UnboundedSender<String>) -> Self {
        Self {
            controller, conn, replies, pending: 0,
            slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT)), lanes: HashMap::new(),
        }
    }

    /// Starts `cmd` in a detached task that sends its reply to the connection
    /// loop. Detached on purpose: a client that disconnects must not cancel a
    /// running command, least of all a commissioning halfway through. One that is
    /// still queued by then is skipped. Returns a frame only when the command is
    /// refused instead.
    fn spawn(&mut self, cmd: CommandMessage, lane: Option<Lane>) -> Option<String> {
        if self.pending >= MAX_PENDING {
            tracing::warn!("refusing {}: {MAX_PENDING} commands are already pending on this connection", cmd.command);
            return Some(error_frame(cmd.message_id, ServerErrorCode::UnknownError,
                format!("too many commands pending on this connection (limit {MAX_PENDING})")));
        }
        self.pending += 1;

        // Never sent on: the receiver resolves when the task drops `done`, which
        // it also does when it unwinds.
        let (done, finished) = oneshot::channel::<()>();
        let previous = lane.and_then(|lane| {
            // Forget idle lanes, or the map would keep one entry per node id a
            // client ever sent.
            self.lanes.retain(|_, last| matches!(last.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
            self.lanes.insert(lane, finished)
        });
        let (controller, conn) = (self.controller.clone(), self.conn);
        let (replies, slots) = (self.replies.clone(), self.slots.clone());
        // Taken here, not in the task, when there is nothing to wait for: such a
        // command counts as started, also if the client sends it and hangs up
        // before the task gets to run.
        let free_slot = if previous.is_none() { slots.clone().try_acquire_owned().ok() } else { None };
        tokio::spawn(async move {
            let _done = done;
            let mut slot = free_slot;
            if slot.is_none() {
                if let Some(previous) = previous {
                    let _ = previous.await;
                }
                // Only after its turn has come: a queue of commands for one offline
                // node must not occupy the slots the other nodes need. The semaphore
                // is never closed, so this cannot fail.
                slot = slots.acquire_owned().await.ok();
                // Lanes are per connection, so after a reconnect this queue would run
                // beside the new one: a stale "off" could overtake the "on" that
                // replaced it. Nothing to release either, a command that never ran
                // has claimed nothing.
                if replies.is_closed() {
                    tracing::debug!("skipping queued {}: its connection is gone", cmd.command);
                    return;
                }
            }
            let _slot = slot;
            let (frame, _ok) = execute(&*controller, conn, cmd).await;
            if replies.send(frame).is_err() {
                // The connection closed first. `connection_closed` already ran, so
                // whatever this command claimed for the connection since then (the
                // fabric label) would stay claimed forever.
                controller.connection_closed(conn);
            }
        });
        None
    }
}

/// Runs one command to its reply frame, and whether it succeeded. A panicking
/// handler is answered like any other failure: the client awaits a reply for this
/// `message_id` without a timeout, so silence would hang it.
async fn execute(controller: &dyn Controller, conn: ConnId, cmd: CommandMessage) -> (String, bool) {
    // `AssertUnwindSafe`: the controller stays usable after a panic by design,
    // see `matter_rs_controller::lock`.
    match AssertUnwindSafe(controller.handle_command(conn, &cmd)).catch_unwind().await {
        Ok(Ok(result)) => {
            (serde_json::to_string(&SuccessResult { message_id: cmd.message_id, result }).unwrap(), true)
        }
        Ok(Err(e)) => {
            let reply = ErrorResult { extra: e.extra, ..ErrorResult::new(cmd.message_id, e.code, e.details) };
            (serde_json::to_string(&reply).unwrap(), false)
        }
        Err(_) => {
            tracing::error!("command {} panicked", cmd.command);
            let details = format!("internal error while handling {}", cmd.command);
            (error_frame(cmd.message_id, ServerErrorCode::UnknownError, details), false)
        }
    }
}

fn error_frame(message_id: String, code: ServerErrorCode, details: String) -> String {
    serde_json::to_string(&ErrorResult::new(message_id, code, details)).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schedule_of(command: &str, args: serde_json::Value) -> Schedule {
        schedule(&serde_json::from_value(json!({"message_id": "1", "command": command, "args": args})).unwrap())
    }

    #[test]
    fn opt_in_events_go_to_who_asked_for_them_only() {
        let opted_in: HashSet<_> = opt_in_event("get_thread_border_routers").into_iter().collect();
        assert!(is_wanted("thread_diagnostics_updated", false, &opted_in));
        assert!(!is_wanted("network_topology_updated", true, &opted_in));
        assert!(is_wanted("node_updated", true, &opted_in));
        assert!(!is_wanted("node_updated", false, &opted_in));
        assert!(["get_network_topology", "get_thread_diagnostics"].iter()
            .all(|c| OPT_IN_EVENTS.contains(&opt_in_event(c).unwrap())));
        assert_eq!(opt_in_event("start_listening"), None);
    }

    #[test]
    fn commands_are_ordered_only_where_the_order_matters() {
        for name in ["start_listening", "set_wifi_credentials", "set_thread_dataset", "get_nodes"] {
            assert_eq!(schedule_of(name, json!({})), Schedule::Inline, "{name}");
        }
        for name in ["device_command", "write_attribute", "interview_node", "remove_node"] {
            assert_eq!(schedule_of(name, json!({"node_id": 5})), Schedule::Ordered(Lane::Node(5)), "{name}");
        }
        for name in ["set_default_fabric_label", "commission_with_code", "commission_on_network"] {
            assert_eq!(schedule_of(name, json!({})), Schedule::Ordered(Lane::Fabric), "{name}");
        }
        // `ping_node` runs for seconds against an address, not a session, so it
        // must not hold up the node's commands.
        assert_eq!(schedule_of("ping_node", json!({"node_id": 5})), Schedule::Concurrent);
        assert_eq!(schedule_of("device_command", json!({"node_id": "x"})), Schedule::Concurrent);
        assert_eq!(schedule_of("frobnicate", json!({})), Schedule::Concurrent);
    }
}
