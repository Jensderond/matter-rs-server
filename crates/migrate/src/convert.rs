//! The spec's mapping table, executable. Reads replayed matter.js state and
//! produces the inputs for `server.json` / `config.json` / `nodes/<id>.json`.
//! Identity fields are strict (a broken fabric must not migrate); the
//! per-device fabric-index match is best-effort with a loud fallback to 0
//! (invalid in Matter, so RemoveFabric(0) is rejected instead of evicting
//! someone else's admin — fail safe, never plausible).
//!
//! Two store layouts exist, and one store can carry both. matterjs-server's own
//! (matter.js "native") layout keeps the fabric in `fabrics.fabrics` and one
//! record per paired device under `nodes.<peer>.endpoints.0.commissioning`.
//! Stores imported from the python server additionally got
//! `credentials.fabric` (up to 1.5) and `nodes.commissionedNodes`. The native
//! records are what matterjs-server runs on, so they win: 1.5 and later never
//! update the imported copies, which then miss devices paired since and keep
//! devices removed since.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::decode;
use crate::jsdb::JsDb;
use matter_rs_controller::addr::ip_of;
use matter_rs_controller::storage::{format_node_date, normalize_fabric_label, ConfigData, NodeRecord};

#[derive(Debug, thiserror::Error)]
pub enum ConvertError {
    #[error("missing {0} in the matter.js store")]
    Missing(String),
    #[error("{context}: {source}")]
    Decode {
        context: String,
        #[source]
        source: crate::decode::DecodeError,
    },
    #[error("{0}")]
    Invalid(String),
}

/// The source fabric's identity: everything `server.json` needs, plus the
/// root CA key pair. Read strictly — a broken fabric must not migrate.
pub struct SourceFabric {
    pub fabric_id: u64,
    pub controller_node_id: u64, // fabric.nodeId (112233 on the reference install)
    pub vendor_id: u16,          // fabric.rootVendorId
    pub label: String,           // fabric.label ("" on the reference install)
    pub ipk_epoch_key: Vec<u8>,  // fabric.identityProtectionKey (16 bytes)
    pub operational_ipk: Vec<u8>, // fabric.operationalIdentityProtectionKey (16 bytes; check-3 oracle)
    pub operational_id: Vec<u8>, // fabric.operationalId (8 bytes; check-1 oracle)
    pub ca_private_key: Vec<u8>, // certificates.rootKeyPair.privateKey (32 bytes)
    pub rcac_tlv: Vec<u8>,       // certificates.rootCertBytes
}

/// Hand-written, NOT derived: mirrors `storage::ServerIdentity`'s rationale —
/// `ipk_epoch_key`, `operational_ipk` and `ca_private_key` are the fabric's
/// trust anchor, and a derived `Debug` (reachable from a stray `{:?}`, or from
/// `unwrap_err`'s panic message on a test failure) would print them byte by
/// byte. The certificate is public, so it is summarised by length only for
/// symmetry, not because it is secret.
impl std::fmt::Debug for SourceFabric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceFabric")
            .field("fabric_id", &self.fabric_id)
            .field("controller_node_id", &self.controller_node_id)
            .field("vendor_id", &self.vendor_id)
            .field("label", &self.label)
            .field("ipk_epoch_key", &format_args!("[redacted; {} bytes]", self.ipk_epoch_key.len()))
            .field("operational_ipk", &format_args!("[redacted; {} bytes]", self.operational_ipk.len()))
            .field("operational_id", &format_args!("[{} bytes]", self.operational_id.len()))
            .field("ca_private_key", &format_args!("[redacted; {} bytes]", self.ca_private_key.len()))
            .field("rcac_tlv", &format_args!("[{} bytes]", self.rcac_tlv.len()))
            .finish()
    }
}

/// Where a node's `device_fabric_index` came from: an exact match against our
/// root public key in the node's cached Operational Credentials attribute, or
/// a fallback to 0 with a full-sentence reason. A matching failure is never an
/// abort and never a guess.
#[derive(Debug, Clone, PartialEq)]
pub enum FabricIndexSource {
    MatchedByRootPublicKey,
    FallbackZero(String),
}

pub struct NodePlan {
    pub record: NodeRecord,
    pub fabric_index: FabricIndexSource,
}

/// Fetch a required field from a JSON object, naming the full dotted path on
/// absence.
fn need<'a>(
    obj: &'a serde_json::Map<String, Value>,
    key: &str,
    full: &str,
) -> Result<&'a Value, ConvertError> {
    obj.get(key).ok_or_else(|| ConvertError::Missing(full.to_string()))
}

fn as_object<'a>(v: &'a Value, full: &str) -> Result<&'a serde_json::Map<String, Value>, ConvertError> {
    v.as_object()
        .ok_or_else(|| ConvertError::Invalid(format!("{full} is not an object")))
}

fn u64_field(v: &Value, path: &str) -> Result<u64, ConvertError> {
    decode::as_u64(v).map_err(|source| ConvertError::Decode { context: path.to_string(), source })
}

fn bytes_field(v: &Value, path: &str) -> Result<Vec<u8>, ConvertError> {
    decode::as_bytes(v).map_err(|source| ConvertError::Decode { context: path.to_string(), source })
}

fn str_field<'a>(v: &'a Value, path: &str) -> Result<&'a str, ConvertError> {
    decode::as_str(v).map_err(|source| ConvertError::Decode { context: path.to_string(), source })
}

/// `Invalid`, naming the field and both lengths (expected vs. got).
fn check_len(bytes: &[u8], expected: usize, field: &str) -> Result<(), ConvertError> {
    if bytes.len() != expected {
        return Err(ConvertError::Invalid(format!(
            "{field} must be {expected} bytes, got {}",
            bytes.len()
        )));
    }
    Ok(())
}

type JsonObject = serde_json::Map<String, Value>;

/// The controller's own fabric in `fabrics.fabrics`, with its dotted path:
/// the entry whose root certificate is the CA's. That is how matter.js picks it
/// too (`FabricAuthority.defaultFabric`).
fn native_fabric<'a>(
    db: &'a JsDb,
    rcac_tlv: &[u8],
) -> Result<Option<(&'a JsonObject, String)>, ConvertError> {
    let Some(list) = db.field("fabrics", "fabrics") else { return Ok(None) };
    let list = list
        .as_array()
        .ok_or_else(|| ConvertError::Invalid("fabrics.fabrics is not an array".to_string()))?;
    let mut ours = list.iter().enumerate().filter_map(|(i, entry)| {
        let entry = entry.as_object()?;
        let root = decode::as_bytes(entry.get("rootCert")?).ok()?;
        (root == rcac_tlv).then(|| (entry, format!("fabrics.fabrics[{i}]")))
    });
    let found = ours.next();
    if ours.next().is_some() {
        return Err(ConvertError::Invalid(
            "fabrics.fabrics holds more than one fabric under this controller's CA; refusing to pick".to_string(),
        ));
    }
    Ok(found)
}

/// Read the source fabric's identity out of the replayed matter.js store.
/// Strict: every missing context/field names its full dotted path, and every
/// wrong-length key is refused rather than migrated.
pub fn read_source_fabric(db: &JsDb) -> Result<SourceFabric, ConvertError> {
    let rcac_tlv = match db.field("certificates", "rootCertBytes") {
        Some(v) => Some(bytes_field(v, "certificates.rootCertBytes")?),
        None => None,
    };
    let native = match &rcac_tlv {
        Some(rcac) => native_fabric(db, rcac)?,
        None => None,
    };
    let (fabric, path) = match native {
        Some(found) => found,
        None => {
            let imported = db.field("credentials", "fabric").ok_or_else(|| {
                ConvertError::Missing(
                    "the controller's fabric (looked in fabrics.fabrics and credentials.fabric)".to_string(),
                )
            })?;
            (as_object(imported, "credentials.fabric")?, "credentials.fabric".to_string())
        }
    };
    let at = |field: &str| format!("{path}.{field}");
    let scalar = |field: &str| u64_field(need(fabric, field, &at(field))?, &at(field));
    let key_bytes = |field: &str, len: usize| {
        let bytes = bytes_field(need(fabric, field, &at(field))?, &at(field))?;
        check_len(&bytes, len, &at(field))?;
        Ok::<_, ConvertError>(bytes)
    };

    let fabric_id = scalar("fabricId")?;
    let controller_node_id = scalar("nodeId")?;
    let root_vendor_id = scalar("rootVendorId")?;
    let vendor_id: u16 = u16::try_from(root_vendor_id).map_err(|_| {
        ConvertError::Invalid(format!("{} {root_vendor_id} does not fit in a u16", at("rootVendorId")))
    })?;
    let label = match fabric.get("label") {
        Some(v) => str_field(v, &at("label"))?.to_string(),
        None => String::new(),
    };
    let ipk_epoch_key = key_bytes("identityProtectionKey", 16)?;
    let operational_ipk = key_bytes("operationalIdentityProtectionKey", 16)?;
    let operational_id = key_bytes("operationalId", 8)?;

    let certificates =
        db.get("certificates").ok_or_else(|| ConvertError::Missing("certificates".to_string()))?;
    let root_key_pair = need(certificates, "rootKeyPair", "certificates.rootKeyPair")?;
    let root_key_pair = as_object(root_key_pair, "certificates.rootKeyPair")?;
    let ca_private_key = bytes_field(
        need(root_key_pair, "privateKey", "certificates.rootKeyPair.privateKey")?,
        "certificates.rootKeyPair.privateKey",
    )?;
    check_len(&ca_private_key, 32, "certificates.rootKeyPair.privateKey")?;
    let rcac_tlv =
        rcac_tlv.ok_or_else(|| ConvertError::Missing("certificates.rootCertBytes".to_string()))?;

    Ok(SourceFabric {
        fabric_id,
        controller_node_id,
        vendor_id,
        label,
        ipk_epoch_key,
        operational_ipk,
        operational_id,
        ca_private_key,
        rcac_tlv,
    })
}

/// One paired device according to matter.js's own peer records.
pub struct Peer<'a> {
    /// matter.js's local name for it (`peer3`); unrelated to the node id.
    pub name: &'a str,
    pub node_id: u64,
    commissioning: &'a JsonObject,
}

/// Every peer record in the store, sorted into what can be done with it.
#[derive(Default)]
pub struct Peers<'a> {
    pub paired: Vec<Peer<'a>>,
    /// Paired (it has an address), but not to a node on our fabric that we can
    /// name. Full sentences.
    pub unmappable: Vec<String>,
    /// No operational address: found during discovery, or left behind by a
    /// failed pairing. matterjs-server does not list these either.
    pub unpaired: Vec<&'a str>,
}

/// Read `nodes.<peer>.endpoints.0.commissioning` for every peer. A record with
/// a `peerAddress` is a paired device; that is matter.js's own definition
/// (`ClientNode.peerAddress`).
pub fn read_peers(db: &JsDb) -> Peers<'_> {
    // Known in every real store; without it the peers' own index is trusted.
    let our_index = db
        .field("certificates", "rootCertBytes")
        .and_then(|v| decode::as_bytes(v).ok())
        .and_then(|rcac| native_fabric(db, &rcac).ok().flatten())
        .and_then(|(fabric, _)| decode::as_u64(fabric.get("fabricIndex")?).ok());

    let names: std::collections::BTreeSet<&str> = db
        .context_keys()
        .filter_map(|c| c.strip_prefix("nodes.")?.split('.').next())
        .collect();
    let mut peers = Peers::default();
    for name in names {
        let commissioning = db.get(&format!("nodes.{name}.endpoints.0.commissioning"));
        let address = commissioning
            .and_then(|c| c.get("peerAddress"))
            .filter(|a| !a.is_null() && !decode::is_undefined(a));
        let (Some(commissioning), Some(address)) = (commissioning, address) else {
            peers.unpaired.push(name);
            continue;
        };
        let part = |field: &str| decode::as_u64(address.get(field)?).ok();
        match (part("nodeId"), part("fabricIndex")) {
            (Some(node_id), Some(index)) if our_index.is_none_or(|ours| ours == index) => {
                peers.paired.push(Peer { name, node_id, commissioning });
            }
            (Some(node_id), Some(index)) => peers.unmappable.push(format!(
                "{name} is node {node_id} on fabric index {index}, which is not the controller's fabric"
            )),
            _ => peers.unmappable.push(format!("{name} has a peerAddress that cannot be read")),
        }
    }
    peers
}

/// Every node id the store connects to our fabric, with where it was seen.
/// Deliberately collected apart from [`plan_nodes`], which it is used to check.
pub fn visible_node_ids(
    db: &JsDb,
    root_public_key: &[u8],
) -> std::collections::BTreeMap<u64, &'static str> {
    let mut seen = std::collections::BTreeMap::new();
    for node_id in fabric_index_by_node_id(db, root_public_key).into_keys() {
        seen.insert(node_id, "a cached fabric table");
    }
    for (key, _) in db
        .field("nodes", "commissionedNodes")
        .and_then(|v| decode::as_map_entries(v).ok())
        .unwrap_or_default()
    {
        if let Ok(node_id) = decode::as_u64(&key) {
            seen.insert(node_id, "nodes.commissionedNodes");
        }
    }
    for peer in read_peers(db).paired {
        seen.insert(peer.node_id, "a peer record");
    }
    seen
}

/// The id matterjs-server would hand out next (`nextNodeId` in its `config`
/// namespace): past every id it ever used, including removed devices'.
pub fn source_next_node_id(config: &JsDb) -> Option<u64> {
    config.field("values", "nextNodeId").and_then(|v| decode::as_u64(v).ok())
}

/// Scan every cached Operational Credentials `fabrics` attribute
/// (`nodes.peer<K>.endpoints.0.62` field `"1"`) and collect, from the entries
/// carrying our root public key, the device's operational node id on our
/// fabric → its `fabricIndex`.
///
/// `<K>` is matter.js's **peer index, not the node id** — verified on the
/// reference store, where `nodes.peer1…` holds the device commissioned as
/// node 8. The join key is therefore the `nodeId` field INSIDE the matching
/// fabric entry (the device reports its own operational node id per fabric),
/// never the context name.
///
/// Best-effort throughout: an unparseable entry is skipped; a node id claimed
/// twice with different indexes, or with an out-of-range index, resolves to a
/// refusal (`Err(reason)`) — the caller writes 0. Never an abort, never a
/// guess.
fn fabric_index_by_node_id(
    db: &JsDb,
    root_public_key: &[u8],
) -> std::collections::BTreeMap<u64, Result<u8, String>> {
    let mut map: std::collections::BTreeMap<u64, Result<u8, String>> =
        std::collections::BTreeMap::new();

    for context in db.context_keys() {
        if !(context.starts_with("nodes.peer") && context.ends_with(".endpoints.0.62")) {
            continue;
        }
        let Some(fabrics_value) = db.field(context, "1") else { continue };
        let Some(array) = fabrics_value.as_array() else { continue };
        for entry in array {
            let Some(obj) = entry.as_object() else { continue };
            let Some(pk_value) = obj.get("rootPublicKey") else { continue };
            let Ok(pk) = decode::as_bytes(pk_value) else { continue };
            if pk != root_public_key {
                continue;
            }
            let (Some(node_id_value), Some(index_value)) =
                (obj.get("nodeId"), obj.get("fabricIndex"))
            else {
                continue;
            };
            let (Ok(node_id), Ok(index)) =
                (decode::as_u64(node_id_value), decode::as_u64(index_value))
            else {
                continue;
            };

            if !(1..=254).contains(&index) {
                map.insert(
                    node_id,
                    Err(format!(
                        "the cached fabric entry for this node (at {context}) has an out-of-range fabricIndex {index}"
                    )),
                );
                continue;
            }
            let index = index as u8;
            match map.get(&node_id) {
                None => {
                    map.insert(node_id, Ok(index));
                }
                // The same claim twice (e.g. a stale duplicate cache) is fine.
                Some(Ok(prev)) if *prev == index => {}
                Some(Ok(_)) => {
                    map.insert(
                        node_id,
                        Err(format!(
                            "two cached fabric tables claim node {node_id} on our fabric with different fabric indexes; refusing to pick"
                        )),
                    );
                }
                // Already refused; keep the first reason.
                Some(Err(_)) => {}
            }
        }
    }

    map
}

/// What either layout says about one node, before the fabric index is matched.
#[derive(Default)]
struct NodeFacts {
    date_ms: Option<u64>,
    addresses: Vec<String>,
}

/// `nodes.commissionedNodes`: written by the python import, kept up to date by
/// matterjs-server up to 1.4 only.
fn imported_nodes(db: &JsDb) -> Result<std::collections::BTreeMap<u64, NodeFacts>, ConvertError> {
    let mut nodes = std::collections::BTreeMap::new();
    let Some(commissioned) = db.field("nodes", "commissionedNodes") else { return Ok(nodes) };
    let entries = decode::as_map_entries(commissioned).map_err(|source| ConvertError::Decode {
        context: "nodes.commissionedNodes".to_string(),
        source,
    })?;
    for (key, value) in entries {
        let node_id = u64_field(&key, "nodes.commissionedNodes[key]")?;
        let obj = as_object(&value, "nodes.commissionedNodes[value]")?;
        let date_ms = match obj.get("discoveryData").and_then(|d| d.get("discoveredAt")) {
            Some(v) => Some(u64_field(v, "nodes.commissionedNodes[value].discoveryData.discoveredAt")?),
            None => None,
        };
        let addresses = match obj.get("operationalServerAddress").and_then(|a| a.get("ip")) {
            Some(v) => {
                let ip = str_field(v, "nodes.commissionedNodes[value].operationalServerAddress.ip")?;
                vec![ip_of(ip)]
            }
            None => Vec::new(),
        };
        nodes.insert(node_id, NodeFacts { date_ms, addresses });
    }
    Ok(nodes)
}

/// Build the planned `NodeRecord`s: every paired peer record plus every
/// `nodes.commissionedNodes` entry, the peer record winning where both exist. A
/// node only in the latter was probably removed in matterjs-server since, but
/// planning it costs one unavailable device where dropping it could lose one.
/// No nodes at all is a fabric with zero commissioned nodes — legal, not an
/// error. Sorted by `node_id` ascending for deterministic reports and files.
pub fn plan_nodes(db: &JsDb, root_public_key: &[u8]) -> Result<Vec<NodePlan>, ConvertError> {
    let mut found = imported_nodes(db)?;
    for peer in read_peers(db).paired {
        let facts = found.entry(peer.node_id).or_default();
        // Dates and addresses are informational, so an odd one never blocks.
        let ms = |field: &str| peer.commissioning.get(field).and_then(|v| decode::as_u64(v).ok());
        facts.date_ms = ms("commissionedAt").or(ms("discoveredAt")).or(facts.date_ms);
        let addresses: Vec<String> = peer
            .commissioning
            .get("addresses")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|a| decode::as_str(a.get("ip")?).ok().map(ip_of))
            .collect();
        if !addresses.is_empty() {
            facts.addresses = addresses;
        }
    }

    let index_by_node = fabric_index_by_node_id(db, root_public_key);

    let mut plans = Vec::with_capacity(found.len());
    for (node_id, NodeFacts { date_ms, addresses }) in found {
        let date = match date_ms {
            Some(ms) => format_node_date(UNIX_EPOCH + Duration::from_millis(ms)),
            None => format_node_date(SystemTime::now()),
        };

        let (device_fabric_index, fabric_index) = match index_by_node.get(&node_id) {
            Some(Ok(index)) => (*index, FabricIndexSource::MatchedByRootPublicKey),
            Some(Err(reason)) => (
                0,
                FabricIndexSource::FallbackZero(format!(
                    "{reason} — removing this device will leave our fabric behind on it"
                )),
            ),
            None => (
                0,
                FabricIndexSource::FallbackZero(
                    "no cached fabric table names this node on our fabric (searched every \
                     nodes.peer*.endpoints.0.62 cache) — removing this device will leave our \
                     fabric behind on it"
                        .to_string(),
                ),
            ),
        };

        plans.push(NodePlan {
            record: NodeRecord {
                node_id,
                date_commissioned: date.clone(),
                last_interview: date,
                device_fabric_index,
                addresses,
                attributes: serde_json::Map::new(),
            },
            fabric_index,
        });
    }

    Ok(plans)
}

/// Build the target `config.json` contents from the source fabric and the
/// planned nodes.
pub fn config_from(source: &SourceFabric, nodes: &[NodePlan]) -> ConfigData {
    let fabric_label = normalize_fabric_label(Some(&source.label));
    let next_node_id = nodes.iter().map(|p| p.record.node_id).max().map_or(1, |max| max + 1);
    ConfigData {
        fabric_label,
        next_node_id,
        wifi_credentials: std::collections::BTreeMap::new(),
        thread_datasets: std::collections::BTreeMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsdb::JsDb;
    use serde_json::{json, Map, Value};
    use std::collections::BTreeMap;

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
    fn obj(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    /// 65-byte uncompressed-point stand-in; matching is byte equality, so no
    /// real crypto is needed at this layer.
    fn root_pk(fill: u8) -> Vec<u8> {
        let mut pk = vec![0x04];
        pk.extend_from_slice(&[fill; 64]);
        pk
    }

    /// A cached fabric-table entry, in the shape observed on the reference
    /// store: `rootPublicKey` is a tagged Uint8Array; the scalars are PLAIN
    /// numbers (not BigInt-tagged). `node_id` is the device's operational
    /// node id ON THAT FABRIC — the join key the matcher relies on.
    fn fabric_entry(pk: &[u8], node_id: u64, index: u64, label: &str) -> Value {
        json!({
            "rootPublicKey": bytes(pk),
            "vendorId": 4996,
            "fabricId": 1,
            "nodeId": node_id,
            "label": label,
            "fabricIndex": index,
        })
    }

    fn store_with_fabric() -> BTreeMap<String, Map<String, Value>> {
        let mut data = BTreeMap::new();
        data.insert("credentials".to_string(), obj(json!({
            "fabric": {
                "fabricId": bigint(1),
                "nodeId": bigint(112233),
                "rootVendorId": 65521,
                "identityProtectionKey": bytes(&[0x11; 16]),
                "operationalIdentityProtectionKey": bytes(&[0x22; 16]),
                "operationalId": bytes(&[0xca, 0x88, 0xe6, 0x79, 0xa3, 0x50, 0x5b, 0x0a]),
                "label": "",
            }
        })));
        data.insert("certificates".to_string(), obj(json!({
            "rootKeyPair": {"privateKey": bytes(&[0x33; 32]), "publicKey": bytes(&root_pk(0xAA))},
            "rootCertBytes": bytes(&[0x15, 0x30, 0x01, 0x08]),
        })));
        data
    }

    #[test]
    fn source_fabric_reads_every_field_with_the_right_types() {
        let db = JsDb::from_data(store_with_fabric());
        let s = read_source_fabric(&db).unwrap();
        assert_eq!(s.fabric_id, 1);
        assert_eq!(s.controller_node_id, 112233);
        assert_eq!(s.vendor_id, 0xFFF1);
        assert_eq!(s.label, "");
        assert_eq!(s.ipk_epoch_key, vec![0x11; 16]);
        assert_eq!(s.operational_ipk, vec![0x22; 16]);
        assert_eq!(s.operational_id, vec![0xca, 0x88, 0xe6, 0x79, 0xa3, 0x50, 0x5b, 0x0a]);
        assert_eq!(s.ca_private_key, vec![0x33; 32]);
        assert_eq!(s.rcac_tlv, vec![0x15, 0x30, 0x01, 0x08]);
    }

    #[test]
    fn missing_fields_are_named_with_their_full_path() {
        let mut data = store_with_fabric();
        data.get_mut("credentials").unwrap().remove("fabric");
        let err = read_source_fabric(&JsDb::from_data(data)).unwrap_err();
        assert!(err.to_string().contains("credentials.fabric"), "{err}");

        let err = read_source_fabric(&JsDb::from_data(BTreeMap::new())).unwrap_err();
        assert!(err.to_string().contains("credentials"), "{err}");

        let mut data = store_with_fabric();
        data.get_mut("certificates").unwrap().remove("rootCertBytes");
        let err = read_source_fabric(&JsDb::from_data(data)).unwrap_err();
        assert!(err.to_string().contains("rootCertBytes"), "{err}");
    }

    #[test]
    fn wrong_key_lengths_are_refused() {
        for (field, len) in [
            ("identityProtectionKey", 15usize),
            ("operationalIdentityProtectionKey", 17),
            ("operationalId", 7),
        ] {
            let mut data = store_with_fabric();
            let fabric = data.get_mut("credentials").unwrap().get_mut("fabric").unwrap();
            fabric.as_object_mut().unwrap().insert(field.into(), bytes(&vec![0u8; len]));
            let err = read_source_fabric(&JsDb::from_data(data)).unwrap_err();
            assert!(err.to_string().contains(field), "for {field}: {err}");
        }
    }

    /// The error is what a user pastes into a bug report.
    #[test]
    fn a_wrongly_encoded_private_key_never_appears_in_the_error() {
        let secret = "5ec7".repeat(16);
        let tagged = |tag: &str, payload: &str| {
            Value::String(format!("{{\"__object__\":\"{tag}\",\"__value__\":\"{payload}\"}}"))
        };
        for value in [
            json!(secret),                             // untagged hex
            json!({ "d": secret }),                    // wrapped in an object
            tagged("BigInt", &secret),                 // wrong tag, unparseable
            tagged("Uint8Array", &format!("{secret}z")), // not valid hex
        ] {
            let mut data = store_with_fabric();
            data.get_mut("certificates").unwrap()["rootKeyPair"]["privateKey"] = value;
            let err = read_source_fabric(&JsDb::from_data(data)).unwrap_err();
            let printed = format!("{err} {err:?}");
            assert!(printed.contains("certificates.rootKeyPair.privateKey"), "{printed}");
            assert!(!printed.contains("5ec7"), "key leaked: {printed}");
        }
    }

    fn commissioned(node_id: u64, addr_ip: Option<&str>, discovered_ms: Option<u64>) -> (Value, Value) {
        let mut v = json!({"deviceData": {}});
        if let Some(ms) = discovered_ms {
            v["discoveryData"] = json!({"discoveredAt": ms});
        }
        if let Some(ip) = addr_ip {
            v["operationalServerAddress"] = json!({"type": "udp", "ip": ip, "port": 5540});
        }
        (bigint(node_id), v)
    }

    fn store_with_nodes() -> BTreeMap<String, Map<String, Value>> {
        let mut data = store_with_fabric();
        data.insert("nodes".to_string(), obj(json!({
            "commissionedNodes": map_tag(vec![
                commissioned(10, Some("192.168.1.60"), Some(1_699_999_999_999)),
                commissioned(22, Some("[fe80::1%eth1]"), Some(1_700_000_000_000)),
                commissioned(23, None, None),
            ]),
        })));
        // Peer cache contexts are keyed by matter.js's PEER INDEX, which has
        // nothing to do with the node id (on the reference store, peer1 holds
        // node 8). The matcher must join on the entry's own nodeId field.
        //
        // peer1 = node 10: three fabrics cached; OURS (root pk 0xAA) at
        // index 3 — the reference-store scenario, where guessing "1" would
        // evict "Mijn huis". Foreign entries carry foreign node ids.
        data.insert("nodes.peer1.endpoints.0.62".to_string(), obj(json!({
            "1": [
                fabric_entry(&root_pk(0xBB), 594_449_053, 1, "Mijn huis"),
                fabric_entry(&root_pk(0xCC), 4_229_828_025, 2, ""),
                fabric_entry(&root_pk(0xAA), 10, 3, "HomeAssistant"),
            ],
        })));
        // peer2 = node 22: cache exists but no entry matches our root ->
        // fallback 0 (the foreign entry's nodeId 22 must NOT be trusted).
        data.insert("nodes.peer2.endpoints.0.62".to_string(), obj(json!({
            "1": [fabric_entry(&root_pk(0xBB), 22, 1, "Mijn huis")],
        })));
        // node 23: no cache names it at all -> fallback 0.
        data
    }

    #[test]
    fn nodes_map_dates_addresses_and_matched_fabric_indices() {
        let db = JsDb::from_data(store_with_nodes());
        let plans = plan_nodes(&db, &root_pk(0xAA)).unwrap();
        assert_eq!(plans.iter().map(|p| p.record.node_id).collect::<Vec<_>>(), vec![10, 22, 23]);

        let n10 = &plans[0];
        assert_eq!(n10.record.device_fabric_index, 3);
        assert_eq!(n10.fabric_index, FabricIndexSource::MatchedByRootPublicKey);
        assert_eq!(n10.record.addresses, vec!["192.168.1.60".to_string()]);
        assert_eq!(n10.record.date_commissioned, n10.record.last_interview);
        // format_node_date shape: local time, ".SSS000" tail, no timezone.
        assert!(n10.record.date_commissioned.ends_with("000"));
        assert!(n10.record.attributes.is_empty());

        let n22 = &plans[1];
        assert_eq!(n22.record.device_fabric_index, 0);
        assert!(matches!(&n22.fabric_index, FabricIndexSource::FallbackZero(r) if r.contains("names this node on our fabric")));
        // bracket-free per controller::addr, scope id kept
        assert_eq!(n22.record.addresses, vec!["fe80::1%eth1".to_string()]);

        let n23 = &plans[2];
        assert_eq!(n23.record.device_fabric_index, 0);
        assert!(matches!(&n23.fabric_index, FabricIndexSource::FallbackZero(_)));
        assert!(n23.record.addresses.is_empty());
    }

    /// Never a value that was inferred: several matches is as disqualifying
    /// as none, and an out-of-range fabricIndex cannot be "clamped" into use.
    #[test]
    fn ambiguous_or_invalid_matches_fall_back_to_zero() {
        // Two caches claim node 10 on our fabric with DIFFERENT indexes.
        let mut data = store_with_nodes();
        data.insert("nodes.peer7.endpoints.0.62".to_string(), obj(json!({
            "1": [fabric_entry(&root_pk(0xAA), 10, 5, "b")],
        })));
        let plans = plan_nodes(&JsDb::from_data(data), &root_pk(0xAA)).unwrap();
        assert_eq!(plans[0].record.device_fabric_index, 0);
        assert!(
            matches!(&plans[0].fabric_index, FabricIndexSource::FallbackZero(r) if r.contains("refusing to pick")),
            "{:?}",
            plans[0].fabric_index
        );

        // ...but the SAME claim twice (a stale duplicate cache) still matches.
        let mut data = store_with_nodes();
        data.insert("nodes.peer7.endpoints.0.62".to_string(), obj(json!({
            "1": [fabric_entry(&root_pk(0xAA), 10, 3, "dup")],
        })));
        let plans = plan_nodes(&JsDb::from_data(data), &root_pk(0xAA)).unwrap();
        assert_eq!(plans[0].record.device_fabric_index, 3);

        for bad_index in [0u64, 255, 300] {
            let mut data = store_with_nodes();
            data.insert("nodes.peer1.endpoints.0.62".to_string(), obj(json!({
                "1": [fabric_entry(&root_pk(0xAA), 10, bad_index, "x")],
            })));
            let plans = plan_nodes(&JsDb::from_data(data), &root_pk(0xAA)).unwrap();
            assert_eq!(plans[0].record.device_fabric_index, 0, "for index {bad_index}");
        }

        // An unparseable cache entry is a fallback REASON, not an abort.
        let mut data = store_with_nodes();
        data.insert("nodes.peer1.endpoints.0.62".to_string(), obj(json!({
            "1": [{"rootPublicKey": "not tagged", "nodeId": 10, "fabricIndex": 3}],
        })));
        let plans = plan_nodes(&JsDb::from_data(data), &root_pk(0xAA)).unwrap();
        assert_eq!(plans[0].record.device_fabric_index, 0);
    }

    #[test]
    fn no_commissioned_nodes_is_a_valid_empty_fabric() {
        let db = JsDb::from_data(store_with_fabric());
        assert!(plan_nodes(&db, &root_pk(0xAA)).unwrap().is_empty());
    }

    #[test]
    fn config_gets_the_default_label_and_the_next_node_id_arithmetic() {
        let db = JsDb::from_data(store_with_nodes());
        let source = read_source_fabric(&db).unwrap();
        let nodes = plan_nodes(&db, &root_pk(0xAA)).unwrap();
        let cfg = config_from(&source, &nodes);
        assert_eq!(cfg.fabric_label, "HomeAssistant"); // empty label -> default
        assert_eq!(cfg.next_node_id, 24);              // max(10,22,23) + 1
        assert!(cfg.wifi_credentials.is_empty());
        assert!(cfg.thread_datasets.is_empty());

        let cfg_empty = config_from(&source, &[]);
        assert_eq!(cfg_empty.next_node_id, 1);

        let mut source_labeled = source;
        source_labeled.label = "  Casa  ".to_string();
        assert_eq!(config_from(&source_labeled, &nodes).fabric_label, "Casa");
    }
}
