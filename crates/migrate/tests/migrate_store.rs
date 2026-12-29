//! End-to-end: generate a matter.js store with the reference install's shape
//! (stale snapshot, ~40k-line WAL, multi-admin device caches), migrate it, and
//! read the result back through the server's own Storage. This is the gate
//! that the tool and the server agree on the format.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use matter_rs_controller::storage::Storage;
use matter_rs_migrate::{run, Options};
use matter_rs_stack::migration::{
    derive_operational_ipk, generate_ca, generate_ca_without_fabric_id,
    identity_from_preserved_ca, rcac_public_key,
};
use serde_json::{json, Value};

const EPOCH_KEY: [u8; 16] = [0x5a; 16];

// ---- tagged-value emitters (matter.js toJson, StringifyTools.ts) ----

fn bigint(n: u64) -> Value {
    Value::String(format!("{{\"__object__\":\"BigInt\",\"__value__\":\"{n}\"}}"))
}
fn bytes(b: &[u8]) -> Value {
    Value::String(format!("{{\"__object__\":\"Uint8Array\",\"__value__\":\"{}\"}}", hex::encode(b)))
}
fn map_tag(entries: Vec<(Value, Value)>) -> Value {
    let pairs: Vec<Value> = entries.into_iter().map(|(k, v)| json!([k, v])).collect();
    let inner = serde_json::to_string(&Value::Array(pairs)).unwrap();
    Value::String(format!(
        "{{\"__object__\":\"Map\",\"__value__\":{}}}",
        serde_json::to_string(&inner).unwrap()
    ))
}

struct Fixture {
    ca_private_key: Vec<u8>,
    rcac_tlv: Vec<u8>,
    compressed_fabric_id: u64,
    root_public_key: Vec<u8>,
}

fn foreign_root_pk(fill: u8) -> Vec<u8> {
    let mut pk = vec![0x04];
    pk.extend_from_slice(&[fill; 64]);
    pk
}

/// A cached fabric-table entry in the reference store's observed shape:
/// `rootPublicKey` tagged, the scalars PLAIN numbers. `node_id` is the
/// device's operational node id on that fabric — the matcher's join key
/// (peer-cache context names carry matter.js's peer INDEX, not the node id).
fn fabric_entry(pk: &[u8], node_id: u64, index: u64, label: &str) -> Value {
    json!({
        "rootPublicKey": bytes(pk), "vendorId": 4996, "fabricId": 1,
        "nodeId": node_id, "label": label, "fabricIndex": index,
    })
}

fn commissioned_node(id: u64, addr: Option<&str>, discovered_ms: u64) -> (Value, Value) {
    let mut v = json!({
        "discoveryData": {"discoveredAt": discovered_ms},
        "deviceData": {"basicInformation": {"vendorId": 4996, "productId": 1}},
    });
    if let Some(ip) = addr {
        v["operationalServerAddress"] = json!({"type": "udp", "ip": ip, "port": 5540});
    }
    (bigint(id), v)
}

/// The credentials.fabric object, parameterised by label so both the stale
/// snapshot and the poison-pill WAL lines can reuse it.
fn fabric_field(f: &Fixture, label: &str) -> Value {
    json!({
        "fabricId": bigint(1),
        "nodeId": bigint(112233),
        "rootNodeId": bigint(112233),
        "rootVendorId": 65521,
        "identityProtectionKey": bytes(&EPOCH_KEY),
        "operationalIdentityProtectionKey": bytes(&derive_operational_ipk(&EPOCH_KEY, f.compressed_fabric_id).unwrap()),
        "operationalId": bytes(&f.compressed_fabric_id.to_be_bytes()),
        "label": label,
    })
}

fn gz(data: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    enc.write_all(data).unwrap();
    enc.finish().unwrap()
}

fn upd_line(key: &str, values: Value) -> String {
    json!({"ts": 1700000000000u64, "ops": [{"op": "upd", "key": key, "values": values}]}).to_string()
}

/// Build the whole store under `root`. ~40k WAL lines; runs in well under a
/// second in release-test, a few seconds in debug — acceptable for the gate.
fn build_fixture(root: &Path) -> Fixture {
    build_fixture_with_ca(root, generate_ca(1).unwrap())
}

/// The REAL matter.js CA shape: subject DN carries no FabricId RDN (verified
/// against matter.js v0.17.9's `CertificateAuthority.ts`). This variant is
/// what an actual migrated store holds — the fabric-ful shape above cannot
/// reproduce it, which is exactly how the fabricId-less blocker once slipped
/// past this whole suite.
fn build_matterjs_shaped_fixture(root: &Path) -> Fixture {
    build_fixture_with_ca(root, generate_ca_without_fabric_id().unwrap())
}

fn build_fixture_with_ca(root: &Path, ca: (Vec<u8>, Vec<u8>)) -> Fixture {
    let (ca_private_key, rcac_tlv) = ca;
    let minted =
        identity_from_preserved_ca(&ca_private_key, &rcac_tlv, 1, 0xFFF1, 112233, &EPOCH_KEY).unwrap();
    let f = Fixture {
        root_public_key: rcac_public_key(&rcac_tlv).unwrap(),
        compressed_fabric_id: minted.compressed_fabric_id,
        ca_private_key,
        rcac_tlv,
    };

    // Python-migration leftovers the tool must ignore-and-report.
    std::fs::create_dir_all(root.join("certificates")).unwrap();
    std::fs::create_dir_all(root.join("credentials")).unwrap();
    std::fs::write(root.join("chip_config.ini"), b"[legacy]\n").unwrap();
    std::fs::write(root.join(format!("{:016x}.json", f.compressed_fabric_id)), b"{}").unwrap();

    let ns = root.join("server-1-fff1");
    let wal = ns.join("wal");
    std::fs::create_dir_all(&wal).unwrap();
    std::fs::write(ns.join("driver.json"), br#"{"kind":"wal","type":"kv"}"#).unwrap();

    // Stale snapshot: 3 of 5 nodes, wrong label, commitId (1, 2).
    let snapshot = json!({
        "commitId": {"segment": 1, "offset": 2},
        "ts": 1699000000000u64,
        "data": {
            "credentials": {"fabric": fabric_field(&f, "stale")},
            "certificates": {
                "rootKeyPair": {"privateKey": bytes(&f.ca_private_key), "publicKey": bytes(&f.root_public_key)},
                "rootCertBytes": bytes(&f.rcac_tlv),
            },
            "nodes": {"commissionedNodes": map_tag(vec![
                commissioned_node(10, Some("192.168.1.60"), 1_690_000_000_000),
                commissioned_node(12, None, 1_690_000_100_000),
                commissioned_node(21, Some("192.168.1.61"), 1_690_000_200_000),
            ])},
            "decoy": {"gone": true},
            "decoy.child": {"gone": true},
        },
    });
    std::fs::write(ns.join("snapshot.json.gz"), gz(snapshot.to_string().as_bytes())).unwrap();

    // Segment 1: offsets 0-2 are poison pills already contained in the
    // snapshot — replaying them would set the label to "resurrected".
    let mut seg1: Vec<String> = vec![
        upd_line("credentials", json!({"fabric": fabric_field(&f, "resurrected")})),
        upd_line("credentials", json!({"fabric": fabric_field(&f, "resurrected")})),
        upd_line("credentials", json!({"fabric": fabric_field(&f, "resurrected")})),
    ];
    // Scale realism: ~40k filler attribute-cache updates (reference: 38,723).
    for i in 0..40_000u64 {
        seg1.push(upd_line(
            &format!("nodes.peer{}.endpoints.1.6", 10 + (i % 3)),
            json!({"0": i % 2 == 0}),
        ));
    }
    // The real mutations the snapshot is missing:
    seg1.push(upd_line("nodes", json!({"commissionedNodes": map_tag(vec![
        commissioned_node(10, Some("192.168.1.60"), 1_690_000_000_000),
        commissioned_node(12, None, 1_690_000_100_000),
        commissioned_node(21, Some("192.168.1.61"), 1_690_000_200_000),
        commissioned_node(22, Some("[fe80::9%eth1]"), 1_695_000_000_000),
        commissioned_node(23, Some("fd6a::1"), 1_699_999_999_999),
    ])})));
    seg1.push(upd_line("credentials", json!({"fabric": fabric_field(&f, "")})));
    // A field-del and a subtree-del, so replay exercises every op shape.
    seg1.push(json!({"ts": 1, "ops": [{"op": "del", "key": "decoy", "values": ["gone"]}]}).to_string());
    seg1.push(json!({"ts": 2, "ops": [{"op": "del", "key": "decoy"}]}).to_string());
    // Device fabric tables: node 10 is the spec's multi-admin trap.
    // Device fabric tables live under matter.js PEER INDEXES (peer1..peer4
    // here), which deliberately do NOT match the node ids (10, 12, 21, 22) —
    // exactly the reference store's layout, where peer1 holds node 8. The
    // matcher must join on each entry's own nodeId. Node 10 is the
    // multi-admin trap: ours at index 3 behind two foreign fabrics.
    seg1.push(upd_line("nodes.peer1.endpoints.0.62", json!({"1": [
        fabric_entry(&foreign_root_pk(0xBB), 594_449_053, 1, "Mijn huis"),
        fabric_entry(&foreign_root_pk(0xCC), 4_229_828_025, 2, ""),
        fabric_entry(&f.root_public_key, 10, 3, "HomeAssistant"),
    ]})));
    seg1.push(upd_line("nodes.peer2.endpoints.0.62", json!({"1": [fabric_entry(&f.root_public_key, 12, 2, "HomeAssistant")]})));
    std::fs::write(wal.join("00000001.jsonl"), seg1.join("\n")).unwrap();

    // Segment 2, gzipped: the remaining device caches. Node 23 gets none.
    let seg2 = [
        upd_line("nodes.peer3.endpoints.0.62", json!({"1": [fabric_entry(&f.root_public_key, 21, 2, "HomeAssistant")]})),
        upd_line("nodes.peer4.endpoints.0.62", json!({"1": [fabric_entry(&f.root_public_key, 22, 4, "HomeAssistant")]})),
    ]
    .join("\n");
    std::fs::write(wal.join("00000002.jsonl.gz"), gz(seg2.as_bytes())).unwrap();

    f
}

/// Recursive (path, bytes) inventory, for proving the source was not touched.
fn dir_inventory(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() { stack.push(p); } else { out.insert(p.clone(), std::fs::read(&p).unwrap()); }
        }
    }
    out
}

#[test]
fn dry_run_checks_everything_and_writes_nothing() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_fixture(src.path());
    let before = dir_inventory(src.path());

    let report = run(&Options { from: src.path().into(), to: to.clone(), write: false }).unwrap();

    assert!(report.ok(), "checks failed:\n{report}");
    assert_eq!(report.checks.len(), 6);
    assert_eq!(report.namespace, "server-1-fff1");
    assert!(report.wrote.is_none());
    assert!(!to.exists(), "dry run created the destination");
    assert_eq!(dir_inventory(src.path()), before, "the source store was modified");
    // Python leftovers ignored, and said so.
    assert!(report.ignored_python_leftovers.iter().any(|n| n == "chip_config.ini"), "{:?}", report.ignored_python_leftovers);
    // The report text lists the fallback node loudly.
    let text = report.to_string();
    assert!(text.contains("23") && text.to_uppercase().contains("FALLBACK"), "{text}");
}

#[test]
fn write_produces_a_store_the_server_code_reads_back() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    let f = build_fixture(src.path());
    let before = dir_inventory(src.path());

    let report = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
    assert!(report.ok(), "{report}");
    assert_eq!(report.wrote.as_deref(), Some(to.as_path()));
    assert_eq!(dir_inventory(src.path()), before, "the source store was modified");

    // Read back through the server's own strict loader.
    let storage = Storage::open(&to).unwrap();
    let id = storage.load_identity().unwrap().expect("server.json must exist");
    assert_eq!(id.fabric_id, 1);
    assert_eq!(id.vendor_id, 0xFFF1);
    assert_eq!(id.controller_node_id, 112233);
    assert_eq!(id.compressed_fabric_id, f.compressed_fabric_id);
    assert_eq!(id.ca_private_key, f.ca_private_key);
    assert_eq!(id.rcac_tlv, f.rcac_tlv);
    assert_eq!(id.ipk, EPOCH_KEY.to_vec());
    matter_rs_stack::migration::verify_identity(&id).unwrap();

    let cfg = storage.load_config();
    assert_eq!(cfg.fabric_label, "HomeAssistant"); // empty source label -> default
    assert_eq!(cfg.next_node_id, 24);
    assert!(cfg.wifi_credentials.is_empty() && cfg.thread_datasets.is_empty());

    // WAL replay was mandatory: 22 and 23 exist only in the WAL.
    let nodes = storage.load_nodes();
    assert_eq!(nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(), vec![10, 12, 21, 22, 23]);
    let by_id = |id: u64| nodes.iter().find(|n| n.node_id == id).unwrap();
    assert_eq!(by_id(10).device_fabric_index, 3, "the multi-admin trap");
    assert_eq!(by_id(12).device_fabric_index, 2);
    assert_eq!(by_id(21).device_fabric_index, 2);
    assert_eq!(by_id(22).device_fabric_index, 4);
    assert_eq!(by_id(23).device_fabric_index, 0, "no cache must mean 0, never a guess");
    assert_eq!(by_id(22).addresses, vec!["fe80::9%eth1".to_string()], "brackets must not survive");
    assert_eq!(by_id(23).addresses, vec!["fd6a::1".to_string()]);
    assert!(by_id(12).addresses.is_empty());
    for n in &nodes {
        assert!(n.attributes.is_empty(), "attribute caches must start empty");
        assert!(!n.date_commissioned.is_empty());
        assert_eq!(n.date_commissioned, n.last_interview);
    }
    // The commitId boundary held: the poison-pill label never surfaced.
    assert_ne!(cfg.fabric_label, "resurrected");
}

/// The same end-to-end gate over the REAL matter.js CA shape (no FabricId in
/// the root's subject DN). This is the regression test for the migration's
/// one confirmed blocker: minting an identity from such a root requires the
/// forked rs-matter's `create_with_fabric_id` + issuer-DN mirroring, and the
/// fabric-ful fixture above can never exercise it.
#[test]
fn a_matterjs_shaped_ca_migrates_end_to_end() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    let f = build_matterjs_shaped_fixture(src.path());
    let before = dir_inventory(src.path());

    let report = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
    assert!(report.ok(), "checks failed on the matter.js-shaped store:\n{report}");
    assert_eq!(dir_inventory(src.path()), before, "the source store was modified");

    let storage = Storage::open(&to).unwrap();
    let id = storage.load_identity().unwrap().expect("server.json must exist");
    assert_eq!(id.fabric_id, 1);
    assert_eq!(id.controller_node_id, 112233);
    assert_eq!(id.compressed_fabric_id, f.compressed_fabric_id);
    assert_eq!(id.rcac_tlv, f.rcac_tlv, "the preserved root must be stored verbatim");
    matter_rs_stack::migration::verify_identity(&id)
        .expect("the minted NOC must chain to the FabricId-less root");

    // All five nodes, with the same fail-safe fabric-index outcomes.
    let nodes = storage.load_nodes();
    assert_eq!(nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(), vec![10, 12, 21, 22, 23]);
    assert_eq!(nodes.iter().find(|n| n.node_id == 10).unwrap().device_fabric_index, 3);
    assert_eq!(nodes.iter().find(|n| n.node_id == 23).unwrap().device_fabric_index, 0);
}

#[test]
fn a_second_write_refuses_to_overwrite_the_new_fabric() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_fixture(src.path());

    run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
    let server_json_before = std::fs::read(to.join("server.json")).unwrap();

    let err = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap_err();
    assert!(err.to_string().contains("server.json"), "{err}");
    assert_eq!(std::fs::read(to.join("server.json")).unwrap(), server_json_before);
}

#[test]
fn an_interrupted_write_leaves_no_identity_and_can_be_rerun() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_fixture(src.path());
    let opts = Options { from: src.path().into(), to: to.clone(), write: true };

    // A directory where the last node file goes stops the run partway through.
    let obstacle = to.join("nodes/23.json");
    std::fs::create_dir_all(&obstacle).unwrap();
    let err = run(&opts).unwrap_err();
    assert!(err.to_string().contains("23.json"), "{err}");
    assert!(to.join("config.json").exists() && to.join("nodes/10.json").exists());
    assert!(!to.join("server.json").exists(), "a partial store must not be bootable");

    // Leftover of a node the source no longer lists.
    std::fs::remove_dir(&obstacle).unwrap();
    let mut stale = Storage::open(&to).unwrap().load_nodes().remove(0);
    stale.node_id = 99;
    Storage::open(&to).unwrap().save_node(&stale).unwrap();

    let report = run(&opts).unwrap();
    assert_eq!(report.wrote.as_deref(), Some(to.as_path()));
    let storage = Storage::open(&to).unwrap();
    assert!(storage.load_identity().unwrap().is_some());
    let ids: Vec<u64> = storage.load_nodes().iter().map(|n| n.node_id).collect();
    assert_eq!(ids, vec![10, 12, 21, 22, 23]);
    #[cfg(unix)]
    for name in ["server.json", "config.json"] {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(to.join(name)).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{name}");
    }
}

#[test]
fn a_corrupt_wal_aborts_before_anything_is_written() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_fixture(src.path());
    // Truncate the last WAL segment mid-line.
    let seg = src.path().join("server-1-fff1/wal/00000001.jsonl");
    let mut bytes = std::fs::read(&seg).unwrap();
    bytes.truncate(bytes.len() - 40);
    std::fs::write(&seg, bytes).unwrap();

    let err = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap_err();
    assert!(err.to_string().contains("00000001.jsonl"), "{err}");
    assert!(!to.exists(), "a failed migration left a partial destination");
}

/// The wrong-IPK store: identityProtectionKey and its operational twin
/// swapped. Everything ELSE is consistent — exactly the "looks correct, fails
/// subtly" fabric check 3 exists to catch. --write must write nothing.
#[test]
fn a_wrong_ipk_choice_fails_check_3_and_writes_nothing() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_fixture(src.path());

    // Swap the two IPKs in the final WAL state by appending one more commit
    // (segment 3 replays last, so it wins). Read the current fabric object
    // back through the tool's own reader, swap the keys, re-emit.
    let (db, _) = matter_rs_migrate::jsdb::JsDb::open_store(src.path()).unwrap();
    let fabric = db.field("credentials", "fabric").unwrap().clone();
    let epoch = matter_rs_migrate::decode::as_bytes(&fabric["identityProtectionKey"]).unwrap();
    let op = matter_rs_migrate::decode::as_bytes(&fabric["operationalIdentityProtectionKey"]).unwrap();
    let mut swapped = fabric;
    swapped["identityProtectionKey"] = bytes(&op);
    swapped["operationalIdentityProtectionKey"] = bytes(&epoch);
    std::fs::write(
        src.path().join("server-1-fff1/wal/00000003.jsonl"),
        upd_line("credentials", json!({"fabric": swapped})),
    )
    .unwrap();

    let report = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
    assert!(!report.ok());
    let ipk = report.checks.iter().find(|c| c.name == "ipk-choice").unwrap();
    assert!(!ipk.passed, "{report}");
    assert!(report.wrote.is_none());
    assert!(!to.exists(), "failed checks must abort before the first write");
}

// ---- matterjs-server's own layout (never imported from the python server) ----
//
// Shapes taken from stores written by the published npm packages 1.4.0, 1.5.0
// and 1.6.2 with virtual devices, rebuilt here with a generated CA.

/// Which layout a store of this age has. All of them keep the fabric in
/// `fabrics.fabrics` and one record per device under `nodes.<peer>`.
#[derive(Clone, Copy, PartialEq)]
enum Layout {
    /// 1.0-1.5: an empty `commissionedNodes`, never filled.
    EmptyCommissionedNodes,
    /// 1.6: no `nodes` context at all.
    PeersOnly,
    /// Imported by <=1.4, then run on >=1.5: `credentials` and
    /// `commissionedNodes` are left behind as they were.
    ImportedThenUpdated,
}

/// `nodes.<name>.endpoints.0.commissioning` and the device's fabric table.
fn peer(f: &Fixture, name: &str, node_id: u64, ip: &str) -> Vec<(String, Value)> {
    vec![
        (format!("nodes.{name}.endpoints.0.commissioning"), json!({
            "peerAddress": {"fabricIndex": 1, "nodeId": bigint(node_id)},
            "addresses": [{"type": "udp", "ip": ip, "port": 5540}],
            "discoveredAt": 1_699_000_000_000u64,
            "commissionedAt": 1_700_000_000_000u64,
            "fabricIndexOnPeer": 2,
        })),
        (format!("nodes.{name}.endpoints.0.62"), json!({"1": [{
            "rootPublicKey": bytes(&f.root_public_key), "vendorId": 65521, "fabricId": bigint(1),
            "nodeId": bigint(node_id), "label": "Thuis", "fabricIndex": 2,
        }]})),
    ]
}

/// Write one WAL namespace that is all snapshot.
fn write_namespace(dir: &Path, contexts: Vec<(String, Value)>) {
    std::fs::create_dir_all(dir.join("wal")).unwrap();
    std::fs::write(dir.join("driver.json"), br#"{"kind":"wal","type":"kv"}"#).unwrap();
    let data: serde_json::Map<String, Value> = contexts.into_iter().collect();
    let snapshot = json!({"commitId": {"segment": 1, "offset": 0}, "ts": 0, "data": data});
    std::fs::write(dir.join("snapshot.json.gz"), gz(snapshot.to_string().as_bytes())).unwrap();
}

/// Devices 1 and 3 are paired, 2 was removed, and node ids up to `next` were
/// handed out. `extra` is appended last, so it can replace a context.
fn build_native(root: &Path, layout: Layout, next: u64, extra: impl Fn(&Fixture) -> Vec<(String, Value)>) {
    let (ca_private_key, rcac_tlv) = generate_ca_without_fabric_id().unwrap();
    let minted =
        identity_from_preserved_ca(&ca_private_key, &rcac_tlv, 1, 0xFFF1, 112233, &EPOCH_KEY).unwrap();
    let f = Fixture {
        root_public_key: rcac_public_key(&rcac_tlv).unwrap(),
        compressed_fabric_id: minted.compressed_fabric_id,
        ca_private_key,
        rcac_tlv,
    };
    let undefined = Value::String("{\"__object__\":\"Undefined\"}".to_string());
    let mut fabric = fabric_field(&f, "Thuis");
    fabric["fabricIndex"] = json!(1);
    fabric["rootCert"] = bytes(&f.rcac_tlv);
    fabric["intermediateCACert"] = undefined.clone();

    let mut contexts = vec![
        ("fabrics".to_string(), json!({"fabrics": [fabric], "nextFabricIndex": 2})),
        ("certificates".to_string(), json!({
            "rootKeyPair": {"privateKey": bytes(&f.ca_private_key), "publicKey": bytes(&f.root_public_key)},
            "rootCertBytes": bytes(&f.rcac_tlv),
        })),
    ];
    contexts.extend(peer(&f, "peer1", 1, "fe80::1%eth0"));
    contexts.extend(peer(&f, "peer3", 3, "fe80::3%eth0"));
    // What a failed pairing leaves behind: found, but never given an address.
    contexts.push(("nodes.peer4.endpoints.0.commissioning".to_string(), json!({
        "peerAddress": undefined, "discoveredAt": 1_699_000_000_000u64, "discriminator": 3026,
    })));
    match layout {
        Layout::PeersOnly => {}
        Layout::EmptyCommissionedNodes => {
            contexts.push(("nodes".to_string(), json!({"commissionedNodes": []})));
        }
        Layout::ImportedThenUpdated => {
            contexts.push(("credentials".to_string(), json!({"fabric": fabric_field(&f, "old label")})));
            // Knows node 1, still lists the removed node 2, misses node 3.
            contexts.push(("nodes".to_string(), json!({"commissionedNodes": map_tag(vec![
                commissioned_node(1, Some("192.0.2.1"), 1_600_000_000_000),
                commissioned_node(2, None, 1_600_000_000_000),
            ])})));
        }
    }
    contexts.extend(extra(&f));
    write_namespace(&root.join("server-1-fff1"), contexts);
    write_namespace(&root.join("config"), vec![("values".to_string(), json!({"nextNodeId": next}))]);
}

#[test]
fn stores_created_by_matterjs_server_itself_migrate() {
    for layout in [Layout::EmptyCommissionedNodes, Layout::PeersOnly] {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let to = dst.path().join("matter-rs");
        // Node 5 was paired and removed again: its id must not come back.
        build_native(src.path(), layout, 6, |_| vec![]);
        let before = dir_inventory(src.path());

        let report = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
        assert!(report.ok(), "{report}");
        assert!(report.warnings.is_empty(), "{report}");
        assert_eq!(dir_inventory(src.path()), before, "the source store was modified");

        let storage = Storage::open(&to).unwrap();
        matter_rs_stack::migration::verify_identity(&storage.load_identity().unwrap().unwrap()).unwrap();
        let cfg = storage.load_config();
        assert_eq!((cfg.fabric_label.as_str(), cfg.next_node_id), ("Thuis", 6));
        let nodes = storage.load_nodes();
        assert_eq!(nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(nodes[1].addresses, vec!["fe80::3%eth0".to_string()]);
        assert!(nodes.iter().all(|n| n.device_fabric_index == 2));
    }
}

/// The silent loss: every check passed, and node 3 was simply not there.
#[test]
fn an_imported_store_keeps_devices_paired_after_the_import() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    build_native(src.path(), Layout::ImportedThenUpdated, 4, |_| vec![]);

    let report = run(&Options { from: src.path().into(), to: dst.path().join("x"), write: false }).unwrap();
    assert!(report.ok(), "{report}");
    assert_eq!(report.nodes.iter().map(|n| n.0).collect::<Vec<_>>(), vec![1, 2, 3]);
    assert_eq!(report.fabric_label, "Thuis", "credentials.fabric is a stale copy");
    // Node 2 may be a removed device, so it is migrated but pointed out.
    assert!(report.warnings.iter().any(|w| w.contains("node(s) 2 are only")), "{report}");
}

#[test]
fn stored_credentials_migrate_and_the_report_names_no_secret() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_native(src.path(), Layout::PeersOnly, 4, |_| vec![]);
    write_namespace(&src.path().join("config"), vec![("values".to_string(), json!({
        "nextNodeId": 6,
        "wifiSsid": "HomeNet", "wifiCredentials": "s3cret-pass",
        "threadDataset": "5ec7e7",
        "additionalWifiCredentials": [{"id": "garage", "ssid": "GarageNet", "credentials": "s3cret-too"}],
        "additionalThreadCredentials": [{"id": "shed", "dataset": "s3cret, and not hex"}],
    }))]);

    let report = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
    assert!(report.ok(), "{report}");
    let cfg = Storage::open(&to).unwrap().load_config();
    assert_eq!(cfg.next_node_id, 6);
    assert_eq!(cfg.wifi_credentials["default"].password, "s3cret-pass");
    assert_eq!(cfg.wifi_credentials["garage"].password, "s3cret-too");
    assert_eq!(cfg.thread_datasets.into_iter().collect::<Vec<_>>(), [("default".into(), "5ec7e7".into())]);

    let text = format!("{report} {report:?}");
    assert!(text.contains("HomeNet") && text.contains("GarageNet") && text.contains("shed"), "{text}");
    assert!(!text.contains("s3cret") && !text.contains("5ec7e7"), "secret leaked: {text}");
}

#[test]
fn a_device_that_cannot_be_planned_fails_the_run_and_writes_nothing() {
    type Extra = fn(&Fixture) -> Vec<(String, Value)>;
    let cases: [(Extra, &str); 3] = [
        // Paired on another fabric index than the controller's.
        (|_| vec![("nodes.peer7.endpoints.0.commissioning".to_string(), json!({
            "peerAddress": {"fabricIndex": 9, "nodeId": bigint(77)}}))], "node 77"),
        // Paired, but the address is not in a form we know.
        (|_| vec![("nodes.peer7.endpoints.0.commissioning".to_string(), json!({
            "peerAddress": "@1:77"}))], "peer7"),
        // On our fabric according to its own fabric table, but no address.
        (|f| peer(f, "peer7", 77, "").into_iter().skip(1).collect(), "node 77"),
    ];
    for (extra, named) in cases {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let to = dst.path().join("matter-rs");
        build_native(src.path(), Layout::PeersOnly, 4, extra);

        let report = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap();
        assert!(!report.ok(), "{report}");
        let coverage = report.checks.iter().find(|c| c.name == "node-coverage").unwrap();
        assert!(!coverage.passed && coverage.detail.contains(named), "{}", coverage.detail);
        assert!(report.wrote.is_none() && !to.exists(), "wrote despite a device it cannot migrate");
    }
}

#[test]
fn a_store_without_devices_says_so_loudly() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    build_native(src.path(), Layout::PeersOnly, 4, |_| {
        let gone = |name: &str, ctx: &str| (format!("nodes.{name}.endpoints.0.{ctx}"), json!({}));
        vec![gone("peer1", "commissioning"), gone("peer1", "62"), gone("peer3", "commissioning"), gone("peer3", "62")]
    });
    let report = run(&Options { from: src.path().into(), to: dst.path().join("x"), write: false }).unwrap();
    let text = report.to_string();
    assert!(text.contains("nodes: NONE") && text.contains("WARNING: this store holds no paired devices"), "{text}");
}

/// A root made by matterjs-server 1.0.0 (SHA-256 key identifier). Generated in
/// a throwaway container for this test; it has never controlled a real device.
const OLD_ROOT_KEY: &str = "554b8cb84d6e254cdfb21bdf83d2b865e7287579b1d7b169be74db69751c00e4";
const OLD_ROOT_CERT: &str =
    "1530010100240201370324140018260472f7df302605f22d8d45370624140018240701240801300941048e2b71\
     b17fb1be84c361dc4909e0eb3e30e9c8f17e3734597ad9713cf31e85bcf8ea137bd630ff37ddcfce18770b2e36\
     d8fb88f0b302ee0e6f946722c77abf3d370a3501290118240260300414d4b8eaf8cc753d67b95c2a7337be4501\
     588cbe18300514d4b8eaf8cc753d67b95c2a7337be4501588cbe1818300b404178864df2c56cf5ab61d2eb8847\
     b9ea327a58d9fb934eaaeac91e88a1b8541e966b4c51c7e6862ffd2f3fba9484f785cddefda20439a86bfcd918\
     1e1bbad53f18";

#[test]
fn a_root_from_matterjs_server_1_1_or_older_is_refused_with_the_reason() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let to = dst.path().join("matter-rs");
    build_native(src.path(), Layout::EmptyCommissionedNodes, 4, |f| {
        let rcac = hex::decode(OLD_ROOT_CERT).unwrap();
        let mut fabric = fabric_field(f, "Thuis");
        fabric["fabricIndex"] = json!(1);
        fabric["rootCert"] = bytes(&rcac);
        vec![
            ("fabrics".to_string(), json!({"fabrics": [fabric]})),
            ("certificates".to_string(), json!({
                "rootKeyPair": {"privateKey": bytes(&hex::decode(OLD_ROOT_KEY).unwrap())},
                "rootCertBytes": bytes(&rcac),
            })),
        ]
    });
    let err = run(&Options { from: src.path().into(), to: to.clone(), write: true }).unwrap_err().to_string();
    assert!(err.contains("1.1.1 or older"), "{err}");
    assert!(!err.contains(OLD_ROOT_KEY));
    assert!(!to.exists());
}
