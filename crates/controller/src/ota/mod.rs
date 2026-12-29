//! Firmware updates: which update a device can get, and the images themselves.
//!
//! An update goes like this. `check_node_update` compares the version a device
//! runs with the images in our own store and the releases in the DCL. `update_node`
//! gets the image, verifies it, puts it in [`offers`] and tells the device that
//! this controller is an OTA provider. From there the device is in charge: it asks
//! the provider (`crates/stack/src/hosted.rs`) for the image, downloads it, installs
//! it and reports back. Its progress reaches the client as attribute updates of the
//! device's OTA Requestor cluster.
//!
//! Images are kept in `<storage-path>/ota`, one file per product, source and
//! version. The file name carries all of that, so there is no index to maintain.

pub mod image;
pub mod offers;
pub mod uploads;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::io::AsyncWriteExt as _;

use crate::dcl::{describe, Dcl, Ledger, LedgerUpdate};
use crate::lock::lock;
use image::{Hasher, ImageInfo};
use offers::Offers;
use uploads::{prepare_dir, Uploads};

/// How long an answer of the ledger is reused, for a client that asks about ten
/// lamps of the same model in a row. Home Assistant itself asks twice a day.
const LEDGER_TTL: Duration = Duration::from_secs(3600);

/// Same as matter.js.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(300);

/// No image is anywhere near this; it is what a broken or hostile server can put
/// on the disk when the ledger does not state a size.
const MAX_DOWNLOAD: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct OtaOptions {
    /// Where images are kept.
    pub store: PathBuf,
    /// `--ota-provider-dir`: images found here at startup move into the store.
    pub provider_dir: Option<PathBuf>,
    /// Where uploads are received.
    pub staging: PathBuf,
    pub upload_max_in_flight: usize,
    pub upload_max_size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpdateSource {
    MainNetDcl,
    TestNetDcl,
    Local,
}

impl UpdateSource {
    /// In the names of stored files.
    fn tag(self) -> &'static str {
        match self {
            Self::MainNetDcl => "main",
            Self::TestNetDcl => "test",
            Self::Local => "local",
        }
    }
}

impl From<Ledger> for UpdateSource {
    fn from(ledger: Ledger) -> Self {
        match ledger {
            Ledger::Main => Self::MainNetDcl,
            Ledger::Test => Self::TestNetDcl,
        }
    }
}

/// `MatterSoftwareVersion` of the WebSocket API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SoftwareVersion {
    pub vid: u16,
    pub pid: u16,
    pub software_version: u32,
    pub software_version_string: String,
    pub min_applicable_software_version: u32,
    pub max_applicable_software_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release_notes_url: Option<String>,
    pub update_source: UpdateSource,
}

/// The device an update is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Product {
    pub vid: u16,
    pub pid: u16,
    /// The software version it runs.
    pub current: u32,
}

/// An update that exists, and where its image is.
struct Update {
    software: SoftwareVersion,
    origin: Origin,
}

enum Origin {
    Stored(PathBuf),
    Ledger(LedgerUpdate),
}

impl Update {
    fn new(p: Product, version: u32, version_string: String, notes: Option<String>, source: UpdateSource,
           origin: Origin) -> Self {
        Self {
            software: SoftwareVersion {
                vid: p.vid,
                pid: p.pid,
                software_version: version,
                software_version_string: version_string,
                // matterjs-server does not report the real range here either: that
                // the update applies to this device has been established already.
                min_applicable_software_version: 0,
                max_applicable_software_version: version - 1,
                release_notes_url: notes,
                update_source: source,
            },
            origin,
        }
    }
}

pub struct Ota {
    dcl: Arc<Dcl>,
    options: OtaOptions,
    pub offers: Arc<Offers>,
    pub uploads: Arc<Uploads>,
    ledger_answers: Mutex<HashMap<Product, (Instant, Option<LedgerUpdate>)>>,
    /// One download at a time, so that updating ten lamps fetches one image.
    downloading: tokio::sync::Mutex<()>,
}

impl Ota {
    pub fn new(dcl: Arc<Dcl>, options: OtaOptions) -> Self {
        let uploads = Uploads::new(options.staging.clone(), options.upload_max_in_flight, options.upload_max_size);
        Self {
            dcl, options,
            offers: Arc::default(),
            uploads: Arc::new(uploads),
            ledger_answers: Mutex::new(HashMap::new()),
            downloading: tokio::sync::Mutex::new(()),
        }
    }

    /// Whether devices are offered images that are not from the main ledger.
    /// matter.js couples uploads and the test ledger to the same switch.
    pub fn local_images_enabled(&self) -> bool { self.dcl.test_net() }

    /// Tidies up after an earlier run and imports `--ota-provider-dir`. Blocking.
    pub fn start_up(&self) {
        self.uploads.clean_up();
        for entry in std::fs::read_dir(&self.options.store).into_iter().flatten().flatten() {
            if entry.path().extension().is_some_and(|e| e == "part") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        let Some(dir) = &self.options.provider_dir else { return };
        if !self.local_images_enabled() {
            tracing::warn!("OTA provider directory ({}) is configured but --enable-test-net-dcl is not set. \
                            Custom OTA files will be ignored.", dir.display());
            return;
        }
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) => return tracing::warn!("cannot read the OTA provider directory {}: {e}", dir.display()),
        };
        for path in entries.flatten().map(|e| e.path()) {
            if !path.is_file() || path.extension().is_some_and(|e| e == "json") {
                continue;
            }
            match self.store_local(&path) {
                Ok(v) => tracing::info!("imported {}: {:#06x}/{:#06x} version {} ({})", path.display(),
                                        v.vid, v.pid, v.software_version, v.software_version_string),
                Err(e) => tracing::warn!("cannot import {}: {e}", path.display()),
            }
        }
    }

    /// The best update for this product, or exactly version `target`.
    pub async fn check(&self, product: Product, target: Option<u32>) -> Result<Option<SoftwareVersion>, String> {
        Ok(self.find(product, target).await?.map(|u| u.software))
    }

    /// Gets the image of an update and offers it to the node, which still has to be
    /// told. `None` when there is no such update.
    pub async fn offer(&self, node_id: u64, product: Product, target: u32) -> Result<Option<SoftwareVersion>, String> {
        let Some(update) = self.find(product, Some(target)).await? else { return Ok(None) };
        let path = match &update.origin {
            Origin::Stored(path) => path.clone(),
            Origin::Ledger(release) => self.download(product, release).await?,
        };
        let info = blocking({ let path = path.clone(); move || image::read_info(&path) }).await?;
        if !info.is_update_for(product.current) {
            return Err(format!("the image is not for devices that run version {}", product.current));
        }
        self.offers.put(node_id, &info, &path).map_err(|e| format!("cannot open the image: {e}"))?;
        Ok(Some(update.software))
    }

    async fn find(&self, product: Product, target: Option<u32>) -> Result<Option<Update>, String> {
        let stored = self.find_stored(product, target).await;
        let released = match self.find_released(product, target).await {
            Ok(released) => released,
            // Without the ledger, an image we have is still an update.
            Err(_) if stored.is_some() => None,
            Err(e) => return Err(e),
        };
        Ok(match (stored, released) {
            (Some(s), Some(r)) if r.software.software_version > s.software.software_version => Some(r),
            (stored, released) => stored.or(released),
        })
    }

    async fn find_released(&self, product: Product, target: Option<u32>) -> Result<Option<Update>, String> {
        let cached = lock(&self.ledger_answers).get(&product)
            .filter(|(at, _)| at.elapsed() < LEDGER_TTL)
            .map(|(_, answer)| answer.clone());
        let answer = match cached {
            Some(answer) if target.is_none() || answer.as_ref().map(|r| r.version) == target => answer,
            _ => {
                let answer = self.dcl.find_update(product.vid, product.pid, product.current, target).await?;
                if target.is_none() {
                    let mut answers = lock(&self.ledger_answers);
                    answers.retain(|_, (at, _)| at.elapsed() < LEDGER_TTL);
                    answers.insert(product, (Instant::now(), answer.clone()));
                }
                answer
            }
        };
        Ok(answer.map(|r| Update::new(product, r.version, r.version_string.clone(), r.release_notes_url.clone(),
                                      r.ledger.into(), Origin::Ledger(r))))
    }

    async fn find_stored(&self, product: Product, target: Option<u32>) -> Option<Update> {
        let store = self.options.store.clone();
        let local = self.local_images_enabled();
        // An image from a ledger is only a copy: as long as we can ask, the ledger
        // decides whether that version is still on offer.
        let offline = self.dcl.offline();
        blocking(move || {
            let sources = [(local, UpdateSource::Local), (local && offline, UpdateSource::TestNetDcl),
                           (offline, UpdateSource::MainNetDcl)];
            let mut found: Option<Update> = None;
            for source in sources.into_iter().filter_map(|(usable, source)| usable.then_some(source)) {
                for (version, path) in stored_versions(&store, product.vid, product.pid, source) {
                    if target.is_some_and(|t| t != version)
                        || found.as_ref().is_some_and(|f| f.software.software_version >= version) {
                        continue;
                    }
                    match image::read_info(&path) {
                        Ok(i) if i.is_update_for(product.current) => {
                            found = Some(Update::new(product, version, i.version_string, i.release_notes_url,
                                                     source, Origin::Stored(path)));
                        }
                        Ok(_) => {}
                        Err(e) => tracing::warn!("ignoring the stored image {}: {e}", path.display()),
                    }
                }
            }
            Ok(found)
        }).await.unwrap_or_default()
    }

    /// The path of a verified copy of this release's image.
    async fn download(&self, product: Product, release: &LedgerUpdate) -> Result<PathBuf, String> {
        let _one_at_a_time = self.downloading.lock().await;
        let source = release.ledger.into();
        let path = self.options.store.join(file_name(product.vid, product.pid, source, release.version));
        if path.exists() {
            let (path, release) = (path.clone(), release.clone());
            let intact = blocking(move || {
                let mut file = std::fs::File::open(&path).map_err(|e| e.to_string())?;
                let (digest, _) = image::hash_rest(&mut file, Hasher::new(release.checksum_type)?)
                    .map_err(|e| e.to_string())?;
                Ok(digest == release.checksum)
            }).await;
            if intact == Ok(true) {
                return Ok(self.options.store.join(file_name(product.vid, product.pid, source, release.version)));
            }
        }

        tracing::info!("downloading firmware {:#06x}/{:#06x} version {} from {}", product.vid, product.pid,
                       release.version, release.url);
        prepare_dir(&self.options.store).map_err(|e| format!("cannot use the image directory: {e}"))?;
        let part = PartFile(path.with_extension("part"));
        tokio::time::timeout(DOWNLOAD_TIMEOUT, self.fetch(release, &part.0)).await
            .unwrap_or_else(|_| Err("the download took too long".into()))?;
        let info = blocking({ let part = part.0.clone(); move || image::verify(&part) }).await?;
        if (info.vid, info.pid, info.version) != (product.vid, product.pid, release.version) {
            return Err(format!("the image is for {:#06x}/{:#06x} version {}, not what the ledger says",
                               info.vid, info.pid, info.version));
        }
        std::fs::rename(&part.0, &path).map_err(|e| format!("cannot store the image: {e}"))?;
        // Running downloads have the file open and are not disturbed.
        for (version, old) in stored_versions(&self.options.store, product.vid, product.pid, source) {
            if version < release.version { let _ = std::fs::remove_file(old); }
        }
        Ok(path)
    }

    /// Writes the file at the release's URL to `to` and checks it against the ledger.
    async fn fetch(&self, release: &LedgerUpdate, to: &Path) -> Result<(), String> {
        let mut hasher = Hasher::new(release.checksum_type)?;
        let mut response = self.dcl.http().get(&release.url).send().await
            .and_then(|r| r.error_for_status())
            .map_err(|e| format!("the download failed: {}", describe(e)))?;
        let limit = release.size.unwrap_or(MAX_DOWNLOAD).min(MAX_DOWNLOAD);
        let mut file = tokio::fs::File::create(to).await.map_err(|e| format!("cannot store the image: {e}"))?;
        let mut size = 0;
        while let Some(chunk) = response.chunk().await
            .map_err(|e| format!("the download failed: {}", describe(e)))? {
            size += chunk.len() as u64;
            if size > limit {
                return Err(format!("the image is larger than the expected {limit} bytes"));
            }
            hasher.update(&chunk);
            file.write_all(&chunk).await.map_err(|e| format!("cannot store the image: {e}"))?;
        }
        file.sync_all().await.map_err(|e| format!("cannot store the image: {e}"))?;
        if let Some(expected) = release.size.filter(|&expected| expected != size) {
            return Err(format!("the image is {size} bytes, the ledger says {expected}"));
        }
        if hasher.finish() != release.checksum {
            return Err("the checksum of the image is not the one in the ledger".into());
        }
        Ok(())
    }

    /// Moves an image into the store after verifying it. Blocking.
    pub fn store_local(&self, from: &Path) -> Result<SoftwareVersion, String> {
        let info = image::verify(from)?;
        if info.vid == 0 || info.pid == 0 {
            return Err("the image does not say which product it is for".into());
        }
        let store_err = |e: std::io::Error| format!("cannot store the image: {e}");
        prepare_dir(&self.options.store).map_err(store_err)?;
        let to = self.options.store.join(file_name(info.vid, info.pid, UpdateSource::Local, info.version));
        if std::fs::rename(from, &to).is_err() {
            // Most likely another filesystem.
            let part = PartFile(self.options.store.join(format!("{}.part", hex(&rand::random::<[u8; 8]>()))));
            std::fs::copy(from, &part.0).map_err(store_err)?;
            std::fs::rename(&part.0, &to).map_err(store_err)?;
            if let Err(e) = std::fs::remove_file(from) {
                tracing::warn!("could not remove {} after storing it: {e}", from.display());
            }
        }
        Ok(local_version(info))
    }
}

/// Unlike [`Update::new`], this is the image's own header: nothing has been
/// compared with a device yet.
fn local_version(info: ImageInfo) -> SoftwareVersion {
    SoftwareVersion {
        vid: info.vid,
        pid: info.pid,
        software_version: info.version,
        software_version_string: info.version_string,
        min_applicable_software_version: info.min_applicable.unwrap_or(0),
        max_applicable_software_version: info.max_applicable.unwrap_or(info.version.saturating_sub(1)),
        release_notes_url: info.release_notes_url,
        update_source: UpdateSource::Local,
    }
}

/// A file that is deleted again unless it was renamed.
struct PartFile(PathBuf);

impl Drop for PartFile {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

fn file_name(vid: u16, pid: u16, source: UpdateSource, version: u32) -> String {
    format!("{vid:04x}-{pid:04x}-{}-{version}.ota", source.tag())
}

fn stored_versions(store: &Path, vid: u16, pid: u16, source: UpdateSource) -> Vec<(u32, PathBuf)> {
    let prefix = format!("{vid:04x}-{pid:04x}-{}-", source.tag());
    let version = |path: &Path| {
        path.file_name()?.to_str()?.strip_prefix(&prefix)?.strip_suffix(".ota")?.parse().ok()
    };
    std::fs::read_dir(store).into_iter().flatten().flatten()
        .filter_map(|e| Some((version(&e.path())?, e.path())))
        .collect()
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Runs file work off the async threads.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T, String> + Send + 'static) -> Result<T, String> {
    tokio::task::spawn_blocking(f).await.map_err(|e| e.to_string())?
}

/// A stand-in for the ledger and the vendors' image servers.
#[cfg(test)]
pub(crate) mod test_server {
    use std::collections::HashMap;

    use base64::Engine as _;
    use serde_json::{json, Value};
    use sha2::{Digest as _, Sha256};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    /// Serves these paths; `http://self` in JSON becomes the server's own URL.
    pub async fn serve(routes: HashMap<String, Vec<u8>>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let base = url.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                let path = request.split(' ').nth(1).unwrap();
                let (status, body) = match routes.get(path) {
                    Some(body) if body.starts_with(b"{") =>
                        (200, String::from_utf8_lossy(body).replace("http://self", &base).into_bytes()),
                    Some(body) => (200, body.clone()),
                    None => (404, br#"{"code":5,"message":"not found"}"#.to_vec()),
                };
                let head = format!("HTTP/1.1 {status} x\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                let _ = socket.write_all(&[head.as_bytes(), &body].concat()).await;
            }
        });
        url
    }

    /// The `modelVersion` record of a release of 0xFFF1/0x8000 for this image.
    pub fn release(version: u32, url: &str, image: &[u8]) -> Value {
        json!({
            "vid": 0xFFF1, "pid": 0x8000, "softwareVersion": version,
            "softwareVersionString": format!("{version}.0"), "softwareVersionValid": true,
            "otaUrl": url, "otaFileSize": image.len().to_string(),
            "otaChecksum": base64::engine::general_purpose::STANDARD.encode(Sha256::digest(image)),
            "otaChecksumType": 1, "minApplicableSoftwareVersion": 0,
            "maxApplicableSoftwareVersion": version - 1, "releaseNotesUrl": "", "schemaVersion": 0,
        })
    }

    /// The routes of a ledger with these releases.
    pub fn ledger(releases: &[Value]) -> HashMap<String, Vec<u8>> {
        let versions: Vec<_> = releases.iter().map(|r| r["softwareVersion"].clone()).collect();
        let list = json!({"modelVersions": {"vid": 0xFFF1, "pid": 0x8000, "softwareVersions": versions}});
        let base = "/dcl/model/versions/65521/32768";
        let mut routes = HashMap::from([(base.to_string(), list.to_string().into_bytes())]);
        for r in releases {
            routes.insert(format!("{base}/{}", r["softwareVersion"]), json!({"modelVersion": r}).to_string().into_bytes());
        }
        routes
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::{ledger, release, serve};
    use super::*;
    use crate::dcl::DclOptions;
    use serde_json::{json, Value};

    const LAMP: Product = Product { vid: 0xFFF1, pid: 0x8000, current: 1 };

    fn ota(dir: &tempfile::TempDir, dcl: DclOptions) -> Ota {
        Ota::new(Arc::new(Dcl::new(dcl)), OtaOptions {
            store: dir.path().join("ota"),
            provider_dir: Some(dir.path().join("import")),
            staging: dir.path().join("ota-uploads"),
            upload_max_in_flight: 5,
            upload_max_size: 1000,
        })
    }

    fn offline(test_net: bool) -> DclOptions {
        DclOptions { offline: true, test_url: test_net.then(|| "http://unused".into()), ..Default::default() }
    }

    /// A ledger that offers version 2 with the given changes to its record.
    async fn ledger_with(image: &[u8], file: &[u8], changes: Value) -> DclOptions {
        let mut record = release(2, "http://self/2.ota", image);
        for (key, value) in changes.as_object().unwrap() { record[key] = value.clone(); }
        let mut routes = ledger(&[record]);
        routes.insert("/2.ota".into(), file.to_vec());
        DclOptions { main_url: serve(routes).await, ..Default::default() }
    }

    fn stored(dir: &tempfile::TempDir) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir.path().join("ota")).into_iter().flatten()
            .map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn an_update_from_the_ledger_is_verified_and_offered() {
        let dir = tempfile::tempdir().unwrap();
        let image = image::fake::image(0xFFF1, 0x8000, 2, &[7; 5000]);
        let o = ota(&dir, ledger_with(&image, &image, json!({"releaseNotesUrl": "https://example.com/n"})).await);
        let found = o.check(LAMP, None).await.unwrap().unwrap();
        assert_eq!(serde_json::to_value(&found).unwrap(), json!({
            "vid": 0xFFF1, "pid": 0x8000, "software_version": 2, "software_version_string": "2.0",
            "min_applicable_software_version": 0, "max_applicable_software_version": 1,
            "release_notes_url": "https://example.com/n", "update_source": "main-net-dcl",
        }));
        // Checking fetches nothing and offers nothing.
        assert!(stored(&dir).is_empty());
        assert_eq!(o.offers.query(7, 0xFFF1, 0x8000, 1), None);

        assert_eq!(o.offer(7, LAMP, 2).await.unwrap(), Some(found));
        assert_eq!(stored(&dir), ["fff1-8000-main-2.ota"]);
        let offered = o.offers.query(7, 0xFFF1, 0x8000, 1).unwrap();
        assert_eq!(o.offers.size(offered.designator.as_bytes()), Some(image.len() as u64));
        // The second one comes from the store; a damaged copy does not.
        std::fs::write(dir.path().join("ota/fff1-8000-main-2.ota"), b"damaged").unwrap();
        o.offer(8, LAMP, 2).await.unwrap().unwrap();
        assert_eq!(std::fs::read(dir.path().join("ota/fff1-8000-main-2.ota")).unwrap(), image);
        assert_eq!(o.offer(7, LAMP, 3).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_image_that_is_not_what_the_ledger_says_is_never_offered() {
        let image = image::fake::image(0xFFF1, 0x8000, 2, b"payload");
        let other = image::fake::image(0xFFF1, 0x8001, 2, b"payload");
        let bigger = [&image[..], b"x"].concat();
        let same_size = [&image[..image.len() - 1], b"X"].concat();
        for (ledger_image, file, changes, error) in [
            (&image, &same_size, json!({}), "checksum"),
            (&image, &bigger, json!({}), "larger than"),
            (&image, &image, json!({"otaFileSize": "5000"}), "the ledger says 5000"),
            (&image, &image, json!({"otaChecksumType": 99}), "unsupported checksum"),
            (&bigger, &bigger, json!({}), "as long as"),
            (&other, &other, json!({}), "not what the ledger says"),
            (&image, &image, json!({"otaUrl": "http://self/gone"}), "download failed"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let o = ota(&dir, ledger_with(ledger_image, file, changes).await);
            let e = o.offer(7, LAMP, 2).await.unwrap_err();
            assert!(e.contains(error), "{e:?} does not mention {error:?}");
            assert!(stored(&dir).is_empty(), "{error}");
            assert_eq!(o.offers.query(7, 0xFFF1, 0x8000, 1), None);
        }
    }

    #[tokio::test]
    async fn local_images_need_the_test_net_switch() {
        for enabled in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let import = dir.path().join("import");
            std::fs::create_dir(&import).unwrap();
            std::fs::write(import.join("lamp-2.bin"), image::fake::image(0xFFF1, 0x8000, 2, b"two")).unwrap();
            std::fs::write(import.join("lamp-3.bin"), image::fake::image(0xFFF1, 0x8000, 3, b"three")).unwrap();
            std::fs::write(import.join("notes.json"), b"{}").unwrap();
            std::fs::write(import.join("broken.ota"), b"nonsense").unwrap();
            let o = ota(&dir, offline(enabled));
            o.start_up();
            let found = o.check(LAMP, None).await.unwrap();
            if enabled {
                assert_eq!(found.map(|f| (f.software_version, f.update_source)), Some((3, UpdateSource::Local)));
                assert_eq!(o.check(LAMP, Some(2)).await.unwrap().unwrap().software_version, 2);
                assert_eq!(std::fs::read_dir(&import).unwrap().count(), 2, "imported files are moved");
            } else {
                assert_eq!(found, None);
                assert_eq!(std::fs::read_dir(&import).unwrap().count(), 4);
            }
        }
    }

    #[tokio::test]
    async fn a_failing_ledger_is_an_error_unless_there_is_an_image() {
        let dir = tempfile::tempdir().unwrap();
        let down = "http://127.0.0.1:1".to_string();
        let o = ota(&dir, DclOptions { main_url: down.clone(), test_url: Some(down), offline: false });
        assert!(o.check(LAMP, None).await.is_err());
        let staged = dir.path().join("staged");
        std::fs::write(&staged, image::fake::image(0xFFF1, 0x8000, 2, b"two")).unwrap();
        o.store_local(&staged).unwrap();
        assert!(o.check(LAMP, None).await.unwrap().is_some());
    }
}
