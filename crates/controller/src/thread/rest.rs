//! The REST API of an OpenThread border router: plain HTTP on the LAN, usually on port
//! 8081.
//!
//! There are two generations. The old one has a single `GET /diagnostics`. Since 2024
//! it is a matter of tasks: have it look for devices, ask each of them for its
//! diagnostics, and read what came in.
//!
//! Whatever answers here is not trusted: it is found over mDNS, where anything can
//! announce itself. So responses are limited in size and time, redirects are not
//! followed, and nothing is changed on a host until it has identified itself as a
//! border router of the network we are after ([`Rest::probe`]).
//!
//! The requests follow `OtbrRestClient.ts` and `OtbrRestDiagnosticSource.ts` of
//! `@matter/thread-br-client` (Apache-2.0, Matter.js Authors).

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use reqwest::{header, Method, StatusCode};
use serde_json::{json, Value};
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::nodes::{normalize_keys, translate};
use crate::border_routers::is_ext_pan_id;

const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// A large mesh takes a few hundred kilobytes.
const MAX_BODY: usize = 8 * 1024 * 1024;
/// For the description a border router gives of itself.
const MAX_NODE_BODY: usize = 64 * 1024;

/// Devices asked for their diagnostics, and how many at the same time. Thread itself
/// does not go beyond 32 routers with 511 children each; no home comes near that.
const MAX_DEVICES: usize = 512;
const CONCURRENCY: usize = 4;
const ATTEMPTS: usize = 3;

const POLL_INTERVAL: Duration = Duration::from_millis(500);
const DISCOVER_TIMEOUT: Duration = Duration::from_secs(20);
const DIAGNOSTIC_TIMEOUT: Duration = Duration::from_secs(15);

const JSON: &str = "application/json";
const JSON_API: &str = "application/vnd.api+json";

/// What to ask of each device.
const TYPES: &[&str] = &[
    "extAddress", "rloc16", "leaderData", "ipv6Addresses", "macCounters", "childTable", "route", "eui64",
    "version", "vendorName", "vendorModel", "vendorSwVersion", "threadStackVersion", "mleCounters",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestError {
    Unreachable(String),
    /// It answers, but not with what we need.
    Protocol(String),
}

type Result<T> = std::result::Result<T, RestError>;

fn protocol<T>(message: String) -> Result<T> { Err(RestError::Protocol(message)) }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Api {
    Tasks,
    Snapshot,
}

/// A border router that proved to have the REST API, with diagnostics on it.
#[derive(Debug, Clone)]
pub struct Rest {
    client: reqwest::Client,
    address: SocketAddr,
    api: Api,
}

/// One client for all border routers. A proxy from the environment is of no use on the
/// LAN, and a redirect could point anywhere.
pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(REQUEST_TIMEOUT)
        .build()
        .expect("an HTTP client without TLS always builds")
}

impl Rest {
    /// Whether there is a border router of this network at `address` that serves
    /// diagnostics.
    pub async fn probe(client: &reqwest::Client, address: SocketAddr, ext_pan_id: &str) -> Result<Self> {
        let mut rest = Self { client: client.clone(), address, api: Api::Tasks };
        let request = rest.request(Method::GET, "/node", JSON).timeout(PROBE_TIMEOUT);
        let node = json(request, MAX_NODE_BODY).await?;
        let is_otbr = node.get("networkName").is_some_and(Value::is_string);
        match node.get("extPanId").and_then(Value::as_str) {
            Some(xp) if is_otbr && xp.eq_ignore_ascii_case(ext_pan_id) => {}
            Some(xp) if is_otbr => return protocol(format!("{address} is on network {xp:?}")),
            _ => return protocol(format!("{address} is not an OpenThread border router")),
        }
        for (api, path) in [(Api::Tasks, "/api/diagnostics"), (Api::Snapshot, "/diagnostics")] {
            // The status says enough; the body can be large.
            let request = rest.request(Method::GET, path, JSON).timeout(PROBE_TIMEOUT);
            if send(request).await?.status().is_success() {
                rest.api = api;
                return Ok(rest);
            }
        }
        protocol(format!("{address} has no diagnostics on its REST API"))
    }

    pub fn address(&self) -> SocketAddr { self.address }

    /// The diagnostics of all devices on the mesh, one entry per device.
    pub async fn collect(&self) -> Result<Vec<Value>> {
        let entries = match self.api {
            Api::Tasks => self.run_tasks().await?,
            Api::Snapshot => match self.get("/diagnostics").await? {
                Value::Array(entries) => entries,
                _ => return protocol("/diagnostics did not return a list".into()),
            },
        };
        let mut seen = HashSet::new();
        Ok(entries.iter().filter_map(translate)
            .filter(|n| n.get("rloc16").and_then(Value::as_u64).is_none_or(|rloc16| seen.insert(rloc16)))
            .collect())
    }

    async fn run_tasks(&self) -> Result<Vec<Value>> {
        // Without this the results of an earlier round come along. They would only
        // be duplicates, so it is not worth failing over.
        let clear = self.request(Method::DELETE, "/api/diagnostics", JSON);
        match send(clear).await {
            Ok(r) if r.status().is_success() => {}
            Ok(r) => tracing::debug!("{} did not clear its diagnostics: {}", self.address, r.status()),
            Err(e) => tracing::debug!("{} did not clear its diagnostics: {e:?}", self.address),
        }

        let discover = json!({"maxAge": 30, "maxRetries": 5, "deviceCount": 64, "timeout": 15});
        let status = self.task("updateDeviceCollectionTask", discover, DISCOVER_TIMEOUT).await?;
        if status != "completed" {
            tracing::debug!("{} ended its search for devices with {status:?}", self.address);
        }

        let devices = list(self.get("/api/devices").await?, "/api/devices")?;
        let mut queue = devices.iter()
            .filter_map(|d| d.get("extAddress")?.as_str())
            .filter(|a| is_ext_pan_id(a)) // the same format
            .take(MAX_DEVICES);
        let mut running = JoinSet::new();
        loop {
            while running.len() < CONCURRENCY {
                let Some(device) = queue.next() else { break };
                let (this, device) = (self.clone(), device.to_string());
                running.spawn(async move { this.query_device(&device).await });
            }
            if running.join_next().await.is_none() { break; }
        }
        list(self.get("/api/diagnostics").await?, "/api/diagnostics")
    }

    /// A device that does not answer, asleep or gone, is missing from the result.
    async fn query_device(&self, device: &str) {
        for attempt in 1..=ATTEMPTS {
            let query = json!({"destination": device, "types": TYPES, "timeout": 10});
            match self.task("getNetworkDiagnosticTask", query, DIAGNOSTIC_TIMEOUT).await {
                Ok(status) if status == "completed" => return,
                outcome => tracing::debug!("attempt {attempt} to query Thread device {device}: {outcome:?}"),
            }
        }
    }

    /// Runs a task on the border router to its end, and returns how it ended.
    async fn task(&self, kind: &str, attributes: Value, timeout: Duration) -> Result<String> {
        let body = json!({"data": [{"type": kind, "attributes": attributes}]});
        let request = self.request(Method::POST, "/api/actions", JSON_API)
            .header(header::CONTENT_TYPE, JSON_API)
            .body(body.to_string());
        let created = json(request, MAX_BODY).await?;
        let id = created.pointer("/data/0/id").and_then(Value::as_str)
            // It becomes part of a path.
            .filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
        let Some(id) = id else { return protocol(format!("{kind} got no usable id")) };

        let path = format!("/api/actions/{id}");
        let deadline = Instant::now() + timeout;
        loop {
            let task = json(self.request(Method::GET, &path, JSON_API), MAX_BODY).await?;
            match task.pointer("/data/attributes/status").and_then(Value::as_str) {
                Some(status @ ("completed" | "stopped" | "failed")) => return Ok(status.to_string()),
                Some(_) if Instant::now() < deadline => tokio::time::sleep(POLL_INTERVAL).await,
                Some(status) => return protocol(format!("{kind} is still {status:?} after {timeout:?}")),
                None => return protocol(format!("{kind} has no status")),
            }
        }
    }

    fn request(&self, method: Method, path: &str, accept: &str) -> reqwest::RequestBuilder {
        // Displaying a socket address puts the brackets around IPv6.
        self.client.request(method, format!("http://{}{path}", self.address)).header(header::ACCEPT, accept)
    }

    async fn get(&self, path: &str) -> Result<Value> {
        json(self.request(Method::GET, path, JSON), MAX_BODY).await
    }
}

async fn send(request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
    request.send().await.map_err(|e| RestError::Unreachable(e.to_string()))
}

/// The timeout of the request covers the body as well.
async fn json(request: reqwest::RequestBuilder, max_size: usize) -> Result<Value> {
    let mut response = send(request).await?;
    let path = response.url().path().to_string();
    if !response.status().is_success() {
        return protocol(format!("{path} answered {}", response.status()));
    }
    if response.status() == StatusCode::NO_CONTENT { return Ok(Value::Null); }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|e| RestError::Unreachable(e.to_string()))? {
        if body.len() + chunk.len() > max_size {
            return protocol(format!("{path} answered with more than {max_size} bytes"));
        }
        body.extend_from_slice(&chunk);
    }
    match serde_json::from_slice(&body) {
        Ok(value) => Ok(normalize_keys(value)),
        Err(e) => protocol(format!("{path} did not answer with JSON: {e}")),
    }
}

/// A plain list, or one wrapped the JSON:API way.
fn list(mut body: Value, path: &str) -> Result<Vec<Value>> {
    let body = if body.is_object() { body["data"].take() } else { body };
    match body {
        Value::Array(items) => Ok(items),
        _ => protocol(format!("{path} did not return a list")),
    }
}
