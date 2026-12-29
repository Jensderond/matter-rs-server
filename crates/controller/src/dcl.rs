//! Client of the Distributed Compliance Ledger (DCL), the CSA's public registry
//! of vendors, products and firmware releases.
//!
//! Nothing here runs on its own: every request is the consequence of a command,
//! and the HTTP client is only built for the first one.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::Value;

use crate::lock::lock;

pub const MAIN_NET_URL: &str = "https://on.dcl.csa-iot.org";
pub const TEST_NET_URL: &str = "https://on.test-net.dcl.csa-iot.org";

/// Same as matter.js. A ledger that needs longer is as good as down.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Far above any single record; only stops a broken answer from filling memory.
const MAX_ANSWER: usize = 1024 * 1024;

/// How long a vendor lookup is remembered, also when the ledger has no such vendor.
const VENDOR_TTL: Duration = Duration::from_secs(24 * 3600);

/// How long vendor lookups are skipped after the ledger could not be reached.
const VENDOR_RETRY: Duration = Duration::from_secs(600);

#[derive(Debug, Clone)]
pub struct DclOptions {
    pub main_url: String,
    /// `None` unless `--enable-test-net-dcl` is given.
    pub test_url: Option<String>,
    /// `--dcl-offline`: never send a request.
    pub offline: bool,
}

impl Default for DclOptions {
    fn default() -> Self {
        Self { main_url: MAIN_NET_URL.into(), test_url: None, offline: false }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ledger {
    Main,
    Test,
}

/// A firmware release a ledger offers for one product.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerUpdate {
    pub ledger: Ledger,
    pub version: u32,
    pub version_string: String,
    pub url: String,
    /// Size of the image file, when the vendor filled it in.
    pub size: Option<u64>,
    /// Checksum of the image file, and the IANA id of its algorithm.
    pub checksum: Vec<u8>,
    pub checksum_type: u64,
    pub release_notes_url: Option<String>,
}

pub struct Dcl {
    options: DclOptions,
    http: OnceLock<reqwest::Client>,
    vendors: Mutex<HashMap<u16, (Instant, Option<String>)>>,
    vendors_down: Mutex<Option<Instant>>,
}

impl Dcl {
    pub fn new(options: DclOptions) -> Self {
        Self {
            options,
            http: OnceLock::new(),
            vendors: Mutex::new(HashMap::new()),
            vendors_down: Mutex::new(None),
        }
    }

    pub fn offline(&self) -> bool { self.options.offline }
    pub fn test_net(&self) -> bool { self.options.test_url.is_some() }

    pub(crate) fn http(&self) -> &reqwest::Client {
        self.http.get_or_init(|| {
            reqwest::Client::builder()
                .connect_timeout(REQUEST_TIMEOUT)
                // Requests come in short bursts, so do not hold on to connections.
                .pool_idle_timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_default()
        })
    }

    /// The names of these vendors, as far as the ledger knows them. A ledger that
    /// cannot be reached costs names, never the command.
    pub async fn vendor_names(&self, ids: &[u16]) -> HashMap<u16, String> {
        let mut names = HashMap::new();
        for &id in ids {
            let known = lock(&self.vendors).get(&id)
                .filter(|(at, _)| at.elapsed() < VENDOR_TTL)
                .map(|(_, name)| name.clone());
            let name = match known {
                Some(name) => name,
                None if self.vendors_unreachable() => None,
                None => match self.vendor_name(id).await {
                    Ok(name) => {
                        lock(&self.vendors).insert(id, (Instant::now(), name.clone()));
                        name
                    }
                    Err(e) => {
                        tracing::info!("could not look up vendor {id} in the DCL: {e}");
                        *lock(&self.vendors_down) = Some(Instant::now());
                        None
                    }
                },
            };
            if let Some(name) = name { names.insert(id, name); }
        }
        names
    }

    fn vendors_unreachable(&self) -> bool {
        self.options.offline
            || lock(&self.vendors_down).is_some_and(|at| at.elapsed() < VENDOR_RETRY)
    }

    async fn vendor_name(&self, id: u16) -> Result<Option<String>, String> {
        let answer = self.get(&self.options.main_url, &format!("/dcl/vendorinfo/vendors/{id}")).await?;
        Ok(answer
            .and_then(|v| v["vendorInfo"]["vendorName"].as_str().map(str::to_string))
            .filter(|name| !name.is_empty()))
    }

    /// The highest version the ledgers offer to a device that runs `current`, or
    /// exactly `target` when given. An error only when no ledger could answer.
    pub async fn find_update(
        &self, vid: u16, pid: u16, current: u32, target: Option<u32>,
    ) -> Result<Option<LedgerUpdate>, String> {
        if self.options.offline {
            return Ok(None);
        }
        let ledgers = [Some((Ledger::Main, &self.options.main_url)),
                       self.options.test_url.as_ref().map(|url| (Ledger::Test, url))];
        let mut best: Option<LedgerUpdate> = None;
        let mut failure = None;
        let mut answered = false;
        for (ledger, url) in ledgers.into_iter().flatten() {
            match self.find_update_on(ledger, url, vid, pid, current, target).await {
                Ok(found) => {
                    answered = true;
                    if let Some(found) = found {
                        // The main ledger wins a tie: it is asked first.
                        if best.as_ref().is_none_or(|b| found.version > b.version) { best = Some(found); }
                    }
                }
                Err(e) => {
                    tracing::info!("could not query {ledger:?} DCL for {vid:#06x}/{pid:#06x}: {e}");
                    failure = Some(e);
                }
            }
        }
        match failure {
            Some(e) if !answered => Err(e),
            _ => Ok(best),
        }
    }

    async fn find_update_on(
        &self, ledger: Ledger, url: &str, vid: u16, pid: u16, current: u32, target: Option<u32>,
    ) -> Result<Option<LedgerUpdate>, String> {
        let path = format!("/dcl/model/versions/{vid}/{pid}");
        let Some(list) = self.get(url, &path).await? else { return Ok(None) };
        let mut versions: Vec<u32> = list["modelVersions"]["softwareVersions"].as_array()
            .map(|a| a.iter().filter_map(|v| number(v)?.try_into().ok()).collect())
            .unwrap_or_default();
        versions.retain(|&v| v > current && target.is_none_or(|t| v == t));
        versions.sort_unstable_by(|a, b| b.cmp(a));
        versions.dedup();
        for version in versions {
            let Some(answer) = self.get(url, &format!("{path}/{version}")).await? else { continue };
            // Images must come over TLS, as in matter.js. Only a ledger that is
            // itself read without it, a test server, may point to such an image.
            let plain_ok = url.starts_with("http://");
            match parse_release(ledger, &answer["modelVersion"], vid, pid, version, current, plain_ok) {
                Ok(found) => return Ok(Some(found)),
                Err(why) => tracing::debug!("{vid:#06x}/{pid:#06x} version {version} is not usable: {why}"),
            }
        }
        Ok(None)
    }

    /// `None` when the ledger has no such record.
    async fn get(&self, base: &str, path: &str) -> Result<Option<Value>, String> {
        let request = async {
            let mut response = self.http().get(format!("{}{path}", base.trim_end_matches('/')))
                .send().await.map_err(describe)?;
            let status = response.status();
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(describe)? {
                if body.len() + chunk.len() > MAX_ANSWER {
                    return Err("the answer is too large".to_string());
                }
                body.extend_from_slice(&chunk);
            }
            let json = serde_json::from_slice::<Value>(&body);
            if !status.is_success() {
                // Code 5 is gRPC's NotFound, which the ledger puts behind its REST API.
                return match json {
                    Ok(v) if v["code"] == 5 => Ok(None),
                    _ => Err(format!("HTTP {status}")),
                };
            }
            json.map(Some).map_err(|e| format!("not JSON: {e}"))
        };
        tokio::time::timeout(REQUEST_TIMEOUT, request).await
            .unwrap_or_else(|_| Err("no answer in time".to_string()))
    }
}

/// An HTTP error with its causes; reqwest itself only prints the outermost.
pub(crate) fn describe(e: reqwest::Error) -> String {
    let mut text = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(cause) = source {
        text.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    text
}

/// The ledger's JSON writes 64-bit numbers as strings.
fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

fn parse_release(
    ledger: Ledger, v: &Value, vid: u16, pid: u16, version: u32, current: u32, plain_ok: bool,
) -> Result<LedgerUpdate, &'static str> {
    let is = |key: &str, expected: u64| number(&v[key]) == Some(expected);
    if !is("vid", vid.into()) || !is("pid", pid.into()) || !is("softwareVersion", version.into()) {
        return Err("the record is about something else");
    }
    if v["softwareVersionValid"] == false {
        return Err("the vendor withdrew it");
    }
    let text = |key: &str| v[key].as_str().filter(|s| !s.is_empty()).map(str::to_string);
    let url = text("otaUrl").ok_or("it has no image")?;
    if !(url.starts_with("https://") || plain_ok && url.starts_with("http://")) {
        return Err("the image URL is not https");
    }
    let min = number(&v["minApplicableSoftwareVersion"]).unwrap_or(0);
    let max = number(&v["maxApplicableSoftwareVersion"]).unwrap_or(u64::from(version) - 1);
    if !(min..=max).contains(&current.into()) {
        return Err("it is not for the version the device runs");
    }
    let checksum = text("otaChecksum")
        .and_then(|c| base64::engine::general_purpose::STANDARD.decode(c).ok())
        .ok_or("it has no checksum")?;
    Ok(LedgerUpdate {
        ledger,
        version,
        version_string: text("softwareVersionString").unwrap_or_else(|| version.to_string()),
        url,
        size: number(&v["otaFileSize"]).filter(|&n| n > 0),
        checksum,
        checksum_type: number(&v["otaChecksumType"]).unwrap_or(0),
        release_notes_url: text("releaseNotesUrl"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ota::test_server::{ledger, release, serve};
    use serde_json::json;

    fn dcl(main_url: String, test_url: Option<String>) -> Dcl {
        Dcl::new(DclOptions { main_url, test_url, offline: false })
    }

    #[test]
    fn a_release_is_only_usable_when_it_is_complete_and_meant_for_the_device() {
        let good = release(5, "https://example.com/5.ota", b"image");
        let parse = |v: &Value, current| parse_release(Ledger::Main, v, 0xFFF1, 0x8000, 5, current, false);
        let found = parse(&good, 1).unwrap();
        assert_eq!((found.version, found.version_string.as_str(), found.size), (5, "5.0", Some(5)));

        for (key, value) in [
            ("vid", json!(1)), ("softwareVersion", json!(6)), ("softwareVersionValid", json!(false)),
            ("otaUrl", json!("")), ("otaUrl", json!("http://example.com/5.ota")),
            ("otaChecksum", json!("")), ("minApplicableSoftwareVersion", json!(2)),
            ("maxApplicableSoftwareVersion", json!(0)),
        ] {
            let mut bad = good.clone();
            bad[key] = value;
            assert!(parse(&bad, 1).is_err(), "{key}");
        }
    }

    #[tokio::test]
    async fn picks_the_highest_usable_version() {
        let mut withdrawn = release(9, "http://x/9", b"");
        withdrawn["softwareVersionValid"] = json!(false);
        let url = serve(ledger(&[release(3, "http://x/3", b""), release(5, "http://x/5", b""), withdrawn])).await;
        let d = dcl(url, None);
        assert_eq!(d.find_update(0xFFF1, 0x8000, 1, None).await.unwrap().unwrap().version, 5);
        assert_eq!(d.find_update(0xFFF1, 0x8000, 1, Some(3)).await.unwrap().unwrap().version, 3);
        assert_eq!(d.find_update(0xFFF1, 0x8000, 1, Some(9)).await.unwrap(), None);
        assert_eq!(d.find_update(0xFFF1, 0x8000, 5, None).await.unwrap(), None);
        // A product the ledger does not know is an answer, not a failure.
        assert_eq!(d.find_update(0xFFF1, 0x8001, 1, None).await.unwrap(), None);
    }

    #[tokio::test]
    async fn one_ledger_can_be_down_but_not_all() {
        let up = serve(ledger(&[release(3, "http://x/3", b"")])).await;
        let down = "http://127.0.0.1:1".to_string();
        let found = dcl(down.clone(), Some(up)).find_update(0xFFF1, 0x8000, 1, None).await.unwrap().unwrap();
        assert_eq!(found.ledger, Ledger::Test);
        assert!(dcl(down, None).find_update(0xFFF1, 0x8000, 1, None).await.is_err());
    }

    #[tokio::test]
    async fn vendor_names_are_cached_and_fail_soft() {
        let mut routes = HashMap::new();
        routes.insert("/dcl/vendorinfo/vendors/39321".to_string(),
            json!({"vendorInfo": {"vendorID": 39321, "vendorName": "Acme"}}).to_string().into_bytes());
        let d = dcl(serve(routes).await, None);
        assert_eq!(d.vendor_names(&[39321, 39322]).await, HashMap::from([(39321, "Acme".to_string())]));
        // Unknown to the ledger is remembered as well.
        assert!(lock(&d.vendors).get(&39322).unwrap().1.is_none());

        let d = dcl("http://127.0.0.1:1".into(), None);
        assert!(d.vendor_names(&[39321, 39322]).await.is_empty());
        assert!(d.vendors_unreachable());
    }
}
