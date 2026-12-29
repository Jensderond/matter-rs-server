//! `--import-matterjs`, up to the store the server then starts with. The import
//! itself is tested in `crates/migrate`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use matter_rs_controller::storage::Storage;
use matter_rs_server::import::import_once;
use matter_rs_stack::migration::{derive_operational_ipk, generate_ca_without_fabric_id, identity_from_preserved_ca};
use serde_json::{json, Value};

const EPOCH_KEY: [u8; 16] = [0x5a; 16];

/// A store in matter.js's `json` format, the shortest to write, with these nodes.
/// Returns its compressed fabric id.
fn write_store(root: &Path, nodes: &[u64]) -> u64 {
    let bytes = |b: &[u8]| {
        let hex: String = b.iter().map(|b| format!("{b:02x}")).collect();
        Value::String(format!(r#"{{"__object__":"Uint8Array","__value__":"{hex}"}}"#))
    };
    let (ca_key, rcac) = generate_ca_without_fabric_id().unwrap();
    let id = identity_from_preserved_ca(&ca_key, &rcac, 1, 0xFFF1, 112233, &EPOCH_KEY).unwrap();
    let mut data = json!({
        "fabrics": {"fabrics": [{
            "fabricId": 1, "nodeId": 112233, "rootVendorId": 65521, "fabricIndex": 1, "label": "Thuis",
            "rootCert": bytes(&rcac),
            "identityProtectionKey": bytes(&EPOCH_KEY),
            "operationalIdentityProtectionKey":
                bytes(&derive_operational_ipk(&EPOCH_KEY, id.compressed_fabric_id).unwrap()),
            "operationalId": bytes(&id.compressed_fabric_id.to_be_bytes()),
        }]},
        "certificates": {"rootKeyPair": {"privateKey": bytes(&ca_key)}, "rootCertBytes": bytes(&rcac)},
    });
    for node in nodes {
        data[format!("nodes.peer{node}.endpoints.0.commissioning")] =
            json!({"peerAddress": {"fabricIndex": 1, "nodeId": node}});
    }
    let dir = root.join("server-1-fff1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("driver.json"), r#"{"kind":"json","type":"kv"}"#).unwrap();
    std::fs::write(dir.join("storage.json"), data.to_string()).unwrap();
    id.compressed_fabric_id
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(root).unwrap().flatten() {
        match entry.path() {
            dir if dir.is_dir() => found.extend(files(&dir)),
            file => { found.insert(file.clone(), std::fs::read(file).unwrap()); }
        }
    }
    found
}

#[test]
fn imports_once_and_leaves_the_source_alone() {
    let (src, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let fabric = write_store(src.path(), &[1, 3]);
    let source_before = files(src.path());

    import_once(src.path(), dst.path()).unwrap();
    let storage = Storage::open(dst.path()).unwrap();
    assert_eq!(storage.load_identity().unwrap().unwrap().compressed_fabric_id, fabric);
    assert_eq!(storage.load_nodes().iter().map(|n| n.node_id).collect::<Vec<_>>(), [1, 3]);
    assert_eq!(files(src.path()), source_before);

    // Later starts keep the flag, while the source may change or be gone.
    storage.delete_node(3).unwrap();
    let imported = files(dst.path());
    write_store(src.path(), &[7]);
    import_once(src.path(), dst.path()).unwrap();
    import_once(&src.path().join("gone"), dst.path()).unwrap();
    assert_eq!(files(dst.path()), imported);
}

#[test]
fn an_interrupted_import_is_done_again() {
    let (src, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_store(src.path(), &[1, 3]);
    // The last node file cannot be written.
    let obstacle = dst.path().join("nodes/3.json");
    std::fs::create_dir_all(&obstacle).unwrap();
    assert!(import_once(src.path(), dst.path()).is_err());
    assert!(dst.path().join("nodes/1.json").exists() && !dst.path().join("server.json").exists());

    std::fs::remove_dir(&obstacle).unwrap();
    import_once(src.path(), dst.path()).unwrap();
    assert_eq!(Storage::open(dst.path()).unwrap().load_nodes().len(), 2);
}

#[test]
fn a_store_that_cannot_be_trusted_is_refused_and_nothing_is_written() {
    let refuse = |src: &Path, named: &str| {
        let dst = tempfile::tempdir().unwrap();
        let err = import_once(src, dst.path()).unwrap_err();
        assert!(err.contains(named) && err.contains("Not starting"), "{err}");
        assert!(files(dst.path()).is_empty());
    };
    let src = tempfile::tempdir().unwrap();
    refuse(&src.path().join("not-mounted"), "not-mounted");
    refuse(src.path(), "no server-* namespace");
    write_store(src.path(), &[]);
    refuse(src.path(), "no paired devices");
    // A paired device on another fabric than the controller's fails `node-coverage`.
    write_store(src.path(), &[1]);
    let store = src.path().join("server-1-fff1/storage.json");
    let text = std::fs::read_to_string(&store).unwrap();
    let broken = text.replace(r#""peerAddress":{"fabricIndex":1"#, r#""peerAddress":{"fabricIndex":2"#);
    assert_ne!(text, broken);
    std::fs::write(&store, broken).unwrap();
    refuse(src.path(), "a check of the imported fabric failed");

    let err = import_once(src.path(), src.path()).unwrap_err();
    assert!(err.contains("same directory"), "{err}");
}

/// The whole binary: a failed import must end it before the stack makes a fabric.
#[test]
fn the_server_does_not_start_after_a_failed_import() {
    let dst = tempfile::tempdir().unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_matter-rs-server"))
        .arg("--storage-path")
        .arg(dst.path())
        .env("IMPORT_MATTERJS", dst.path().join("not-mounted"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--import-matterjs failed"), "{out:?}");
    assert!(files(dst.path()).is_empty());
}
