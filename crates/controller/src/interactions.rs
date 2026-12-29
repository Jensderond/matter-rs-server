//! What the commands with full control over a Matter request ask of the stack, and
//! what they get back: `read`, `write_attribute`, `write_atomic_attribute`,
//! `batched_device_commands` and `parse_onboarding_payload`. Plain data, like the
//! rest of [`crate::stack_api`].

use serde_json::Value;

use crate::stack_api::{AttributePathSpec, DeviceStatus, NodeEventData};

/// One event path; None = wildcard on that segment.
#[derive(Debug, Clone, Copy)]
pub struct EventPathSpec {
    pub endpoint: Option<u16>,
    pub cluster: Option<u32>,
    pub event: Option<u32>,
}

/// Leaves a cluster out of the answer while it still has this data version.
#[derive(Debug, Clone, Copy)]
pub struct DataVersionFilter {
    pub endpoint: u16,
    pub cluster: u32,
    pub data_version: u32,
}

#[derive(Debug, Clone)]
pub struct ReadRequest {
    pub node_id: u64,
    pub attributes: Vec<AttributePathSpec>,
    pub events: Vec<EventPathSpec>,
    /// The number of the first event to report.
    pub event_min: Option<u64>,
    pub fabric_filtered: bool,
    pub data_version_filters: Vec<DataVersionFilter>,
}

/// The paths in here are as on the wire: "endpoint/cluster/attribute", with "*" for
/// a part the device left out.
#[derive(Debug, Clone, Default)]
pub struct ReadReport {
    pub attributes: Vec<(String, Value)>,
    pub events: Vec<NodeEventData>,
    /// The paths the device answered with a status instead of a value.
    pub attribute_status: Vec<(String, DeviceStatus)>,
    pub event_status: Vec<(String, DeviceStatus)>,
    /// Per "endpoint/cluster".
    pub data_versions: Vec<(String, u32)>,
}

#[derive(Debug, Clone)]
pub struct WriteRequest {
    pub node_id: u64,
    /// None = every endpoint with the cluster.
    pub endpoint: Option<u16>,
    pub cluster: u32,
    pub attribute: u32,
    pub value: Value,
    pub timed_ms: Option<u16>,
    /// The device refuses the write once the cluster no longer has this version.
    pub data_version: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteStatus {
    pub endpoint: u16,
    pub status: DeviceStatus,
}

#[derive(Debug, Clone)]
pub struct BatchedCommand {
    pub endpoint: u16,
    pub cluster: u32,
    pub command_name: String,
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub struct BatchRequest {
    pub node_id: u64,
    pub commands: Vec<BatchedCommand>,
    pub timed_ms: Option<u16>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CommandResult {
    pub status: DeviceStatus,
    /// Name-based JSON, for a command that answers with more than a status.
    pub response: Option<Value>,
}

/// A decoded pairing code. The vendor and product ids are only there when the code
/// states them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OnboardingPayload {
    /// One entry per device: a QR code can hold several.
    Qr(Vec<QrPayload>),
    Manual { short_discriminator: u8, passcode: u32, vendor_id: Option<u16>, product_id: Option<u16> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QrPayload {
    pub version: u8,
    pub vendor_id: Option<u16>,
    pub product_id: Option<u16>,
    pub flow_type: u8,
    pub discovery_capabilities: u8,
    pub discriminator: u16,
    pub passcode: u32,
}
