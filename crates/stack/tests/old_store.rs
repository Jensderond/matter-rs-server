//! Stores written by a build of aa08be6 — the last one on the rs-matter fork
//! (0.2.0 plus two commits) — must keep loading after an rs-matter update.
//!
//! The fixtures were written by that build, not by hand, and hold the keys of
//! throwaway fabrics:
//!
//! - `native`: a fabric it generated, after commissioning one virtual device
//!   (node 1), so `sessions/` holds a CASE-resumption record;
//! - `migrated`: what `matter-rs-migrate` writes for a matter.js fabric, whose
//!   root has no `FabricId` in its subject DN.

use std::path::{Path, PathBuf};

use matter_rs_controller::storage::Storage;
use matter_rs_stack::{identity, migration};
use rs_matter::crypto::default_crypto;
use rs_matter::dm::devices::test::{DAC_PRIVKEY, TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::persist::DirKvBlobStore;
use rs_matter::Matter;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/store-aa08be6").join(name)
}

fn matter() -> Box<Matter<'static>> {
    Box::new(Matter::new(&TEST_DEV_DET, TEST_DEV_COMM, &TEST_DEV_ATT, 0))
}

/// Install the identity of `fixture` the way a boot does, and check that it is
/// loaded as it is rather than generated anew or corrected.
fn check_identity(name: &str, matter: &Matter<'_>) {
    // A copy, as booting on a store may write to it.
    let dir = tempfile::tempdir().unwrap();
    let before = std::fs::read(fixture(name).join("server.json")).unwrap();
    std::fs::write(dir.path().join("server.json"), &before).unwrap();
    let storage = Storage::open(dir.path()).unwrap();
    let stored = storage.load_identity().unwrap().expect("the fixture has an identity");

    let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
    let (id, fab_idx) =
        identity::ensure_identity(matter, &crypto, &storage, 1, 0xFFF1, "HomeAssistant").unwrap();

    assert_eq!(id.rcac_tlv, stored.rcac_tlv);
    assert_eq!(id.controller_noc_tlv, stored.controller_noc_tlv);
    // The resumption records name the fabric by its index.
    assert_eq!(fab_idx.get(), 1);
    // `ensure_identity` corrects this one when rs-matter derives another value;
    // nodes advertise under it, so that would lose all of them.
    assert_eq!(id.compressed_fabric_id, stored.compressed_fabric_id);
    assert_eq!(std::fs::read(dir.path().join("server.json")).unwrap(), before);

    migration::verify_identity(&id).expect("the stored NOC must chain to the stored RCAC");
}

#[test]
fn a_native_store_loads_with_its_resumption_records() {
    let matter = matter();
    // `run_stack`'s order: the sessions first, then the identity.
    matter
        .startup(matter.kv(DirKvBlobStore::new(fixture("native").join("sessions"))))
        .unwrap();
    // A record that does not parse is dropped with only a log line.
    matter.with_state(|s| {
        assert_eq!(s.resumption.len(), 1);
        assert_eq!(s.fabrics.iter().count(), 0, "server.json owns the identity");
    });

    check_identity("native", &matter);
}

#[test]
fn a_migrated_store_loads() {
    check_identity("migrated", &matter());
}
