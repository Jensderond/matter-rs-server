//! Firmware uploads by a client: `initiate_ota_upload` hands out a ticket, which
//! is good for one `POST /ota-upload/<id>` from the same address within a minute.
//!
//! The WebSocket API has no authentication, but it does refuse web pages of other
//! origins. The ticket extends that to the POST, for which a browser asks nobody.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use matter_rs_wire::error::ServerErrorCode::OtaUploadError;

use crate::api::{CommandError, ConnId};
use crate::commands::err;
use crate::lock::lock;

/// Window for the POST to start. The transfer itself is bounded by its size.
const TICKET_TTL: Duration = Duration::from_secs(60);

struct Ticket {
    expires_at: Instant,
    used: bool,
    peer: Option<IpAddr>,
}

pub struct Uploads {
    /// Holds the files being received and nothing else.
    staging: PathBuf,
    max_in_flight: usize,
    max_size: u64,
    /// Issued or receiving; each holds a slot.
    tickets: Mutex<HashMap<String, Ticket>>,
    /// The address each WebSocket connection comes from.
    peers: Mutex<HashMap<ConnId, IpAddr>>,
}

/// A ticket that has been handed in. Dropping it, which also happens when the
/// client disconnects halfway, frees the slot and deletes the file.
pub struct Upload {
    uploads: Arc<Uploads>,
    id: String,
    pub path: PathBuf,
}

impl Drop for Upload {
    fn drop(&mut self) {
        lock(&self.uploads.tickets).remove(&self.id);
        // Gone already when the image was stored, or never created.
        let _ = std::fs::remove_file(&self.path);
    }
}

impl Uploads {
    pub fn new(staging: PathBuf, max_in_flight: usize, max_size: u64) -> Self {
        Self {
            staging, max_in_flight, max_size,
            tickets: Mutex::new(HashMap::new()),
            peers: Mutex::new(HashMap::new()),
        }
    }

    pub fn max_size(&self) -> u64 { self.max_size }

    pub(crate) fn connection_opened(&self, conn: ConnId, peer: IpAddr) {
        lock(&self.peers).insert(conn, peer);
    }
    pub(crate) fn connection_closed(&self, conn: ConnId) { lock(&self.peers).remove(&conn); }

    pub(crate) fn initiate(&self, conn: ConnId) -> Result<Value, CommandError> {
        prepare_dir(&self.staging).map_err(|e| {
            tracing::warn!("OTA upload staging directory {} is not usable: {e}", self.staging.display());
            err(OtaUploadError, "OTA upload staging directory is not usable")
        })?;
        let peer = lock(&self.peers).get(&conn).copied();
        let mut tickets = lock(&self.tickets);
        let now = Instant::now();
        tickets.retain(|_, t| t.used || t.expires_at > now);
        if tickets.len() >= self.max_in_flight {
            return Err(err(OtaUploadError, format!(
                "Too many OTA uploads in flight (limit {}); retry once one completes", self.max_in_flight)));
        }
        let id = super::hex(&rand::random::<[u8; 16]>());
        tickets.insert(id.clone(), Ticket { expires_at: now + TICKET_TTL, used: false, peer: peer.map(bucket) });
        Ok(json!({"upload_id": id, "expires_in": TICKET_TTL.as_secs(), "max_size": self.max_size}))
    }

    /// Exchanges a ticket for the path to write to.
    pub fn claim(self: &Arc<Self>, id: &str, peer: Option<IpAddr>) -> Result<Upload, CommandError> {
        let refuse = |why: &str| Err(err(OtaUploadError, why));
        let mut tickets = lock(&self.tickets);
        let Some(ticket) = tickets.get_mut(id) else { return refuse("Unknown OTA upload id") };
        if ticket.used {
            return refuse("OTA upload id has already been used");
        }
        if ticket.expires_at <= Instant::now() {
            tickets.remove(id);
            return refuse("OTA upload id expired before the upload started");
        }
        if ticket.peer != peer.map(bucket) {
            return refuse("OTA upload id was issued to a different client");
        }
        ticket.used = true;
        // Safe as a file name: only ids made by `initiate` are in the map.
        Ok(Upload { uploads: self.clone(), id: id.to_string(), path: self.staging.join(format!("{id}.ota")) })
    }

    /// Deletes what a process that died halfway an upload left behind. Blocking.
    pub(crate) fn clean_up(&self) {
        let Ok(entries) = std::fs::read_dir(&self.staging) else { return };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let ours = name.to_str().and_then(|n| n.strip_suffix(".ota")).is_some_and(is_upload_id);
            if ours {
                match std::fs::remove_file(entry.path()) {
                    Ok(()) => tracing::info!("removed the unfinished OTA upload {name:?}"),
                    Err(e) => tracing::warn!("could not remove the unfinished OTA upload {name:?}: {e}"),
                }
            }
        }
    }
}

/// The form of the ids `initiate` makes.
pub fn is_upload_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `localhost` may resolve to another address family for the POST than it did for
/// the WebSocket, so all of loopback counts as one client.
fn bucket(ip: IpAddr) -> IpAddr {
    let ip = ip.to_canonical();
    if ip.is_loopback() { IpAddr::from([127, 0, 0, 1]) } else { ip }
}

/// Creates `dir` for this user only. A path that already is something else, such as
/// a link into another user's directory, is refused. Blocking.
pub(crate) fn prepare_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    if !std::fs::symlink_metadata(dir)?.is_dir() {
        return Err(std::io::Error::other("it is not a directory"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const HERE: Option<IpAddr> = Some(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));

    fn uploads(dir: &tempfile::TempDir) -> Arc<Uploads> {
        let u = Arc::new(Uploads::new(dir.path().join("ota-uploads"), 2, 100));
        u.connection_opened(ConnId(1), HERE.unwrap());
        u
    }

    fn ticket(u: &Uploads) -> String {
        u.initiate(ConnId(1)).unwrap()["upload_id"].as_str().unwrap().to_string()
    }

    fn refusal(r: Result<Upload, CommandError>) -> String {
        match r {
            Ok(_) => panic!("the ticket was accepted"),
            Err(e) => {
                assert_eq!(e.code.code(), 101);
                e.details
            }
        }
    }

    #[test]
    fn a_ticket_is_good_for_one_upload_by_the_client_that_asked() {
        let dir = tempfile::tempdir().unwrap();
        let u = uploads(&dir);
        let t = u.initiate(ConnId(1)).unwrap();
        assert_eq!((&t["expires_in"], &t["max_size"]), (&json!(60), &json!(100)));
        let id = t["upload_id"].as_str().unwrap();
        assert!(is_upload_id(id));

        assert_eq!(refusal(u.claim(&"0".repeat(32), HERE)), "Unknown OTA upload id");
        assert_eq!(refusal(u.claim(id, Some([10, 0, 0, 1].into()))), "OTA upload id was issued to a different client");
        assert_eq!(refusal(u.claim(id, None)), "OTA upload id was issued to a different client");
        // The other loopback address is the same client.
        let upload = u.claim(id, Some(std::net::Ipv6Addr::LOCALHOST.into())).unwrap();
        assert_eq!(refusal(u.claim(id, HERE)), "OTA upload id has already been used");

        std::fs::write(&upload.path, b"half").unwrap();
        let path = upload.path.clone();
        drop(upload);
        assert!(!path.exists());
        assert_eq!(refusal(u.claim(id, HERE)), "Unknown OTA upload id");
    }

    #[test]
    fn an_expired_ticket_is_refused_and_frees_its_slot() {
        let dir = tempfile::tempdir().unwrap();
        let u = uploads(&dir);
        let expire = |id: &str| lock(&u.tickets).get_mut(id).unwrap().expires_at = Instant::now();
        let (a, b) = (ticket(&u), ticket(&u));
        let full = u.initiate(ConnId(1)).unwrap_err();
        assert_eq!(full.details, "Too many OTA uploads in flight (limit 2); retry once one completes");
        expire(&a);
        assert_eq!(refusal(u.claim(&a, HERE)), "OTA upload id expired before the upload started");
        let c = ticket(&u);
        // A running upload keeps its slot past the ticket's own expiry.
        let _running = u.claim(&b, HERE).unwrap();
        expire(&b);
        expire(&c);
        ticket(&u);
        assert!(u.initiate(ConnId(1)).is_err());
    }

    #[test]
    fn only_unfinished_uploads_are_cleaned_up() {
        let dir = tempfile::tempdir().unwrap();
        let u = uploads(&dir);
        prepare_dir(&u.staging).unwrap();
        let left = u.staging.join(format!("{}.ota", "a".repeat(32)));
        let other = u.staging.join("firmware.ota");
        for f in [&left, &other] { std::fs::write(f, b"x").unwrap(); }
        u.clean_up();
        assert!(!left.exists() && other.exists());
    }

    #[test]
    fn a_staging_directory_that_is_a_link_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let u = uploads(&dir);
        std::os::unix::fs::symlink(elsewhere.path(), &u.staging).unwrap();
        assert_eq!(u.initiate(ConnId(1)).unwrap_err().details, "OTA upload staging directory is not usable");
    }
}
