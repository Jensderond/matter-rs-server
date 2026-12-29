//! Which node may fetch which firmware image right now.
//!
//! The controller puts an offer here when a client asks for an update; the OTA
//! provider on the stack thread (`crates/stack/src/hosted.rs`) answers the devices
//! from it. Shared memory rather than another `Stack` call, because the devices
//! are the ones asking. Nothing is stored: after a restart the update has to be
//! started again.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::lock::lock;
use crate::ota::image::ImageInfo;

/// A device may take its time (a sleepy one, a random delay of up to ten minutes
/// that the spec asks for), but an update nobody remembers must not start.
const OFFER_TTL: Duration = Duration::from_secs(24 * 3600);

/// A download without a read for this long has been given up by the device.
const TRANSFER_IDLE: Duration = Duration::from_secs(60);

/// What the device is told about the image it may fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offered {
    pub version: u32,
    pub version_string: String,
    /// Names the image in the download. Random, as any device on the network may
    /// open a download: only the device that was told can name it.
    pub designator: String,
    pub token: [u8; 16],
}

struct Offer {
    vid: u16,
    pid: u16,
    offered: Offered,
    /// Kept open, so replacing the file in the store does not disturb a download.
    file: Arc<File>,
    size: u64,
    since: Instant,
    last_read: Option<Instant>,
}

/// At most one offer per node.
#[derive(Default)]
pub struct Offers(Mutex<HashMap<u64, Offer>>);

impl Offers {
    /// Replaces an earlier offer to this node.
    pub fn put(&self, node_id: u64, info: &ImageInfo, image: &Path) -> io::Result<()> {
        let file = File::open(image)?;
        let token: [u8; 16] = rand::random();
        let offer = Offer {
            vid: info.vid,
            pid: info.pid,
            offered: Offered {
                version: info.version,
                version_string: info.version_string.clone(),
                designator: super::hex(&token),
                token,
            },
            size: file.metadata()?.len(),
            file: Arc::new(file),
            since: Instant::now(),
            last_read: None,
        };
        let mut offers = lock(&self.0);
        offers.retain(|_, o| o.since.elapsed() < OFFER_TTL);
        offers.insert(node_id, offer);
        Ok(())
    }

    /// The version this node is downloading at the moment.
    pub fn downloading(&self, node_id: u64) -> Option<u32> {
        lock(&self.0).get(&node_id)
            .filter(|o| o.last_read.is_some_and(|at| at.elapsed() < TRANSFER_IDLE))
            .map(|o| o.offered.version)
    }

    /// The answer to a device asking for an update.
    pub fn query(&self, node_id: u64, vid: u16, pid: u16, current: u32) -> Option<Offered> {
        let mut offers = lock(&self.0);
        let offer = offers.get(&node_id)?;
        if offer.since.elapsed() >= OFFER_TTL || current >= offer.offered.version {
            offers.remove(&node_id);
            return None;
        }
        ((offer.vid, offer.pid) == (vid, pid)).then(|| offer.offered.clone())
    }

    pub fn size(&self, designator: &[u8]) -> Option<u64> {
        lock(&self.0).values().find(|o| o.offered.designator.as_bytes() == designator).map(|o| o.size)
    }

    /// Reads a block for a download; `Ok(0)` at the end of the image.
    pub fn read(&self, designator: &[u8], offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let file = {
            let mut offers = lock(&self.0);
            let offer = offers.values_mut().find(|o| o.offered.designator.as_bytes() == designator)
                .ok_or(io::ErrorKind::NotFound)?;
            offer.last_read = Some(Instant::now());
            offer.file.clone()
        };
        file.read_at(buf, offset)
    }

    /// Whether the node may install what it downloaded.
    pub fn may_apply(&self, node_id: u64, token: &[u8]) -> bool {
        let mut offers = lock(&self.0);
        match offers.get_mut(&node_id).filter(|o| o.offered.token == token) {
            Some(offer) => {
                offer.last_read = None;
                true
            }
            None => false,
        }
    }

    /// The node reports that it runs the new version.
    pub fn applied(&self, node_id: u64, token: &[u8]) {
        let mut offers = lock(&self.0);
        if offers.get(&node_id).is_some_and(|o| o.offered.token == token) {
            offers.remove(&node_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_node_that_was_offered_the_image_gets_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        std::fs::write(&path, b"0123456789").unwrap();
        let info = ImageInfo {
            vid: 1, pid: 2, version: 5, version_string: "5.0".into(),
            min_applicable: None, max_applicable: None, release_notes_url: None,
        };
        let offers = Offers::default();
        offers.put(7, &info, &path).unwrap();
        // An image that is replaced in the store stays readable for this offer.
        std::fs::remove_file(&path).unwrap();

        assert_eq!(offers.query(8, 1, 2, 1), None);
        assert_eq!(offers.query(7, 1, 3, 1), None);
        let offered = offers.query(7, 1, 2, 1).unwrap();
        let fd = offered.designator.as_bytes();
        assert_eq!(offers.size(fd), Some(10));
        assert_eq!(offers.size(b"../image"), None);

        assert_eq!(offers.downloading(7), None);
        let mut buf = [0; 4];
        assert_eq!(offers.read(fd, 8, &mut buf).unwrap(), 2);
        assert_eq!(&buf[..2], b"89");
        assert_eq!(offers.read(fd, 10, &mut buf).unwrap(), 0);
        assert!(offers.read(b"other", 0, &mut buf).is_err());
        assert_eq!(offers.downloading(7), Some(5));

        assert!(!offers.may_apply(8, &offered.token));
        assert!(!offers.may_apply(7, b"wrong"));
        assert!(offers.may_apply(7, &offered.token));
        assert_eq!(offers.downloading(7), None);
        offers.applied(7, &offered.token);
        assert_eq!(offers.query(7, 1, 2, 1), None);
    }

    #[test]
    fn a_node_that_runs_the_version_already_ends_the_offer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        std::fs::write(&path, b"x").unwrap();
        let info = ImageInfo {
            vid: 1, pid: 2, version: 5, version_string: "5.0".into(),
            min_applicable: None, max_applicable: None, release_notes_url: None,
        };
        let offers = Offers::default();
        offers.put(7, &info, &path).unwrap();
        assert_eq!(offers.query(7, 1, 2, 5), None);
        assert_eq!(offers.query(7, 1, 2, 1), None);
    }
}
