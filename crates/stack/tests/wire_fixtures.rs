//! Golden corpus: attribute TLV -> wire JSON, expectations derived from the
//! matterjs-server converter (Converters.ts) with per-entry citations, and
//! command JSON -> TLV as HA sends it. Add a fixture here for every future wire
//! regression before fixing it.

use matter_rs_stack::tlv_json;
use rs_matter::tlv::{TLVElement, TLVTag};
use rs_matter::utils::storage::WriteBuf;
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    name: String,
    #[allow(dead_code)]
    why: String,
    cluster: u32,
    attr: u32,
    tlv: String,
    expect: serde_json::Value,
}

fn unhex(s: &str) -> Vec<u8> {
    let compact: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    (0..compact.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&compact[i..i + 2], 16).expect("fixture hex"))
        .collect()
}

#[test]
fn attribute_conversion_matches_the_golden_corpus() {
    let raw = include_str!("fixtures/attr_values.json");
    let fixtures: Vec<Fixture> = serde_json::from_str(raw).expect("fixture file parses");
    assert!(!fixtures.is_empty());

    let mut failures = Vec::new();
    for f in &fixtures {
        let bytes = unhex(&f.tlv);
        match tlv_json::attr_value_to_json(f.cluster, f.attr, &TLVElement::new(&bytes)) {
            Ok(v) if v == f.expect => {}
            Ok(v) => failures.push(format!("{}: got {v}, expected {}", f.name, f.expect)),
            Err(e) => failures.push(format!("{}: conversion failed: {e}", f.name)),
        }
    }
    assert!(failures.is_empty(), "corpus mismatches:\n{}", failures.join("\n"));
}

#[derive(Deserialize)]
struct CommandFixture {
    name: String,
    #[allow(dead_code)]
    why: String,
    cluster: u32,
    command: String,
    payload: serde_json::Value,
    tlv: String,
}

/// The expected bytes are written by hand from the TLV encoding rules (Matter
/// Core spec, appendix A), not captured from our encoder. Control byte = tag form
/// (0x20 = 1-byte context tag, 0x00 = anonymous) + element type: 0x00/0x01 =
/// int8/int16 signed, 0x04/0x05/0x07 = uint8/16/64, 0x14 = null, 0x15 = struct,
/// 0x18 = end of container. Then the tag, then the value, little-endian.
#[test]
fn command_payloads_encode_to_the_golden_corpus() {
    let raw = include_str!("fixtures/command_payloads.json");
    let fixtures: Vec<CommandFixture> = serde_json::from_str(raw).expect("fixture file parses");
    assert!(!fixtures.is_empty());

    let mut failures = Vec::new();
    for f in &fixtures {
        let cluster = matter_rs_gen::cluster(f.cluster).expect("fixture cluster");
        let command = cluster.find_command_ci(&f.command).expect("fixture command");
        let input = cluster.find_struct(command.input.expect("has input")).expect("request struct");
        let payload = f.payload.as_object().expect("fixture payload is an object");

        let mut buf = [0u8; 256];
        let mut wb = WriteBuf::new(&mut buf);
        match tlv_json::write_json_named(&mut wb, &TLVTag::Anonymous, payload, input.fields, cluster) {
            Ok(()) if wb.as_slice() == unhex(&f.tlv) => {}
            Ok(()) => failures.push(format!("{}: got {:02x?}, expected {}", f.name, wb.as_slice(), f.tlv)),
            Err(e) => failures.push(format!("{}: encoding failed: {e}", f.name)),
        }
    }
    assert!(failures.is_empty(), "corpus mismatches:\n{}", failures.join("\n"));
}

/// MediaPlayback (1286) StateChanged: event data is name-based, and startTime
/// (epoch_us) stays Matter-epoch. Bytes by hand, as above.
#[test]
fn event_data_converts_to_named_json() {
    let cluster = matter_rs_gen::cluster(1286).unwrap();
    let event = cluster.event(0).unwrap();
    // { 0: currentState=1, 1: startTime=851947200000000, 2: duration=60 }
    let bytes = unhex("15 24 00 01 27 01 00 30 39 6a d7 06 03 00 24 02 3c 18");
    assert_eq!(
        tlv_json::tlv_to_json_named(&TLVElement::new(&bytes), event.fields, cluster).unwrap(),
        serde_json::json!({"currentState": 1, "startTime": 851_947_200_000_000u64, "duration": 60})
    );
}

/// GroupKeyManagement (63) KeySetReadResponse: nested naming, a base64 octet
/// string, a raw epoch_us and a null. Bytes by hand, as above.
#[test]
fn command_response_converts_to_named_json() {
    let cluster = matter_rs_gen::cluster(63).unwrap();
    let response = cluster.find_struct("KeySetReadResponse").unwrap();
    // { 0: { 0: 42, 1: 0, 2: DE AD (0x30 = octets, 1-byte length), 3: epoch, 4: null } }
    let bytes = unhex("15 35 00 24 00 2a 24 01 00 30 02 02 de ad 27 03 00 30 39 6a d7 06 03 00 34 04 18 18");
    assert_eq!(
        tlv_json::tlv_to_json_named(&TLVElement::new(&bytes), response.fields, cluster).unwrap(),
        serde_json::json!({"groupKeySet": {
            "groupKeySetID": 42,
            "groupKeySecurityPolicy": 0,
            "epochKey0": "3q0=",
            "epochStartTime0": 851_947_200_000_000u64,
            "epochKey1": null,
        }})
    );
}
