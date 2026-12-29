use matter_rs_wire::envelope::{CommandMessage, ErrorExtra, EventMessage};
use matter_rs_wire::error::ServerErrorCode;
use matter_rs_wire::server_info::ServerInfoMessage;

/// Identifies one WS connection for the lifetime of the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnId(pub u64);

#[derive(Debug)]
pub struct CommandError {
    pub code: ServerErrorCode,
    pub details: String,
    pub extra: ErrorExtra,
}

impl CommandError {
    pub fn new(code: ServerErrorCode, details: impl Into<String>) -> Self {
        Self { code, details: details.into(), extra: ErrorExtra::default() }
    }
}

#[async_trait::async_trait]
pub trait Controller: Send + Sync + 'static {
    fn server_info(&self) -> ServerInfoMessage;
    fn node_count(&self) -> usize;
    async fn handle_command(&self, conn: ConnId, cmd: &CommandMessage) -> Result<serde_json::Value, CommandError>;
    /// Called when a connection opens, with the address it comes from if known.
    /// Default no-op.
    fn connection_opened(&self, _conn: ConnId, _peer: Option<std::net::IpAddr>) {}
    /// Called when a connection closes (any reason), and again after each of its
    /// commands that was still running at that point, so it must be idempotent.
    /// Default no-op.
    fn connection_closed(&self, _conn: ConnId) {}
    /// The firmware updates service, for `POST /ota-upload`. `None` when disabled.
    fn ota(&self) -> Option<std::sync::Arc<crate::ota::Ota>> { None }
    /// Subscribes to the controller's event broadcast stream.
    ///
    /// Implementations must own their broadcast `Sender` for the entire
    /// lifetime of the `Controller`. If the sender is dropped or replaced
    /// while connections still hold receivers from this method, those
    /// receivers see `Err(Closed)` on every subsequent `recv()`, and the
    /// server's event-handling arm degrades (silently stops delivering
    /// events) for the life of the connection.
    fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<EventMessage>;
}
