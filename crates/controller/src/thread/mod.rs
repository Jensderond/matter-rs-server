//! Thread diagnostics: what a border router knows about every device on its mesh, as
//! opposed to what our own nodes say about their neighbors ([`crate::topology`]).
//!
//! There are two ways to ask a border router. One is its OpenThread REST API
//! ([`rest`]), which is what this does. The other is MeshCoP over DTLS, which needs the
//! Thread credentials and is not implemented: a network without a REST API is answered
//! with `no_credentials`, as matterjs-server does when it has neither.

mod nodes;
mod rest;
pub mod diagnostics;

use std::sync::{Arc, OnceLock};

use matter_rs_wire::envelope::EventMessage;
use tokio::sync::broadcast;

use crate::border_routers::BorderRouters;
use crate::registry::Registry;
use crate::stack_api::Stack;
use crate::storage::Storage;
use crate::test_nodes::TestNodes;
use crate::topology::NetworkTopology;
use diagnostics::ThreadDiagnostics;

/// What the controller knows about the networks its nodes are on.
pub struct NetworkServices {
    pub border_routers: Arc<BorderRouters>,
    pub topology: Arc<NetworkTopology>,
    /// Absent with `--disable-thread-diagnostics`.
    pub diagnostics: OnceLock<Arc<ThreadDiagnostics>>,
}

impl NetworkServices {
    pub fn new(
        registry: Arc<Registry>, test_nodes: Arc<TestNodes>, stack: Arc<dyn Stack>, storage: Arc<Storage>,
        events: broadcast::Sender<EventMessage>,
    ) -> Self {
        let border_routers = Arc::new(BorderRouters::default());
        let topology = NetworkTopology::new(registry, test_nodes, stack, storage, events, border_routers.clone());
        Self { border_routers, topology, diagnostics: OnceLock::new() }
    }

    pub fn enable_diagnostics(&self, events: broadcast::Sender<EventMessage>, rest_port: u16) {
        self.diagnostics.get_or_init(|| {
            self.topology.poll_thread_tables();
            ThreadDiagnostics::start(self.border_routers.clone(), events, rest_port)
        });
    }
}
