//! What commissionable devices say about themselves in their mDNS TXT record.
//!
//! rs-matter 0.5.1 uses that record to filter a browse, but reports the instance id
//! of a match only. Its responder reads from a socket that we give it, though, so
//! [`Tap`] looks at the packets on the way in and keeps the records in [`Adverts`],
//! where a discovery finds those of its matches. That takes no extra query: a
//! device sends its TXT record along with the addresses that the discovery resolves.

use core::cell::RefCell;
use std::collections::HashMap;

use matter_rs_controller::stack_api::CommissionableTxt;
use rs_matter::error::Error;
use rs_matter::transport::network::mdns::builtin::parse_into_answer;
use rs_matter::transport::network::{Address, NetworkReceive};

/// Far more devices than are ever in commissioning mode on one network. It is there
/// because anyone on the network can send these packets.
const MAX_ADVERTS: usize = 256;

/// The last TXT record of each commissionable device, by instance id.
#[derive(Default)]
pub(crate) struct Adverts(RefCell<HashMap<u64, CommissionableTxt>>);

impl Adverts {
    pub(crate) fn get(&self, id: u64) -> Option<CommissionableTxt> {
        self.0.borrow().get(&id).cloned()
    }

    fn note(&self, packet: &[u8]) {
        let Some((id, txt)) = parse(packet) else { return };
        let mut adverts = self.0.borrow_mut();
        if adverts.len() >= MAX_ADVERTS && !adverts.contains_key(&id) {
            adverts.clear();
        }
        adverts.insert(id, txt);
    }
}

/// The instance id and TXT record in an mDNS packet of a commissionable device.
fn parse(packet: &[u8]) -> Option<(u64, CommissionableTxt)> {
    let answer = parse_into_answer(packet, None).ok()??;
    let name = answer.instance_name.to_string();
    let (id, service) = name.split_once('.')?;
    if !service.to_ascii_lowercase().starts_with("_matterc._udp.") {
        return None;
    }
    let id = u64::from_str_radix(id, 16).ok()?;
    // A packet without the TXT record must not replace one that had it. Both of
    // these are mandatory, and matter.js skips a device without them as well.
    let txt = from_pairs(answer.txt);
    (txt.discriminator.is_some() && txt.commissioning_mode.is_some()).then_some((id, txt))
}

/// Matter Core spec 4.3.1. A value that does not parse counts as absent.
fn from_pairs<'a>(pairs: impl Iterator<Item = (&'a str, &'a str)>) -> CommissionableTxt {
    let mut txt = CommissionableTxt::default();
    for (key, value) in pairs {
        match key.to_ascii_uppercase().as_str() {
            "D" => txt.discriminator = value.parse().ok().filter(|d| *d <= 0xFFF),
            "CM" => txt.commissioning_mode = value.parse().ok(),
            "VP" => {
                let (vendor, product) = value.split_once('+').unwrap_or((value, ""));
                txt.vendor_id = vendor.parse().ok();
                txt.product_id = txt.vendor_id.and(product.parse().ok());
            }
            "DT" => txt.device_type = value.parse().ok(),
            "DN" => txt.device_name = Some(value.to_owned()),
            "RI" => txt.rotating_id = Some(value.to_owned()),
            "PH" => txt.pairing_hint = value.parse().ok().filter(|hint| *hint != 0),
            "PI" => txt.pairing_instruction = Some(value.to_owned()),
            "SII" => txt.session_idle_interval_ms = interval(value),
            "SAI" => txt.session_active_interval_ms = interval(value),
            // Bit 1 is a TCP client, bit 2 a server.
            "T" => txt.tcp_server = value.parse::<u16>().is_ok_and(|t| t & 4 != 0),
            _ => {}
        }
    }
    txt
}

/// At most an hour, spec 4.3.4.
fn interval(value: &str) -> Option<u32> {
    value.parse().ok().filter(|ms| *ms <= 3_600_000)
}

/// A socket whose packets are noted in `adverts` before the reader gets them.
pub(crate) struct Tap<'a, R> {
    pub(crate) socket: R,
    pub(crate) adverts: &'a Adverts,
}

impl<R: NetworkReceive> NetworkReceive for Tap<'_, R> {
    async fn wait_available(&mut self) -> Result<(), Error> {
        self.socket.wait_available().await
    }

    async fn recv_from(&mut self, buffer: &mut [u8]) -> Result<(usize, Address), Error> {
        let (len, from) = self.socket.recv_from(buffer).await?;
        self.adverts.note(&buffer[..len]);
        Ok((len, from))
    }
}

#[cfg(test)]
mod tests {
    use rs_matter::transport::network::mdns::builtin::Host;
    use rs_matter::transport::network::mdns::MdnsLocalService;
    use rs_matter::transport::network::Ipv4Addr;

    use super::*;

    fn packet(name: &str, service: &str, txt: &[(&'static str, &'static str)]) -> Vec<u8> {
        let service_protocol = format!("{service}._udp");
        let service = MdnsLocalService {
            name, service, protocol: "_udp", service_protocol: &service_protocol, port: 5540,
            service_subtypes: ["_CM"].into_iter(),
            txt_kvs: txt.iter().copied(),
        };
        let mut buf = vec![0; 1500];
        let host = Host { hostname: "device", ip: Ipv4Addr::new(192, 168, 1, 5), ipv6: &[] };
        let len = host.broadcast(&service, &mut buf, 60, 60).unwrap();
        buf.truncate(len);
        buf
    }

    const FULL: &[(&str, &str)] = &[
        ("D", "3840"), ("CM", "2"), ("VP", "65521+32769"), ("DT", "256"), ("DN", "Hall = light"),
        ("RI", "0A1B"), ("PH", "256"), ("PI", "Hold 5s"), ("SII", "500"), ("SAI", "300"), ("T", "6"),
    ];

    #[test]
    fn every_field_of_the_record_is_kept() {
        let adverts = Adverts::default();
        adverts.note(&packet("A5F15790B69D73D9", "_matterc", FULL));
        assert_eq!(adverts.get(0xA5F1_5790_B69D_73D9), Some(CommissionableTxt {
            discriminator: Some(3840),
            commissioning_mode: Some(2),
            vendor_id: Some(65521),
            product_id: Some(32769),
            device_type: Some(256),
            device_name: Some("Hall = light".into()),
            rotating_id: Some("0A1B".into()),
            pairing_hint: Some(256),
            pairing_instruction: Some("Hold 5s".into()),
            session_idle_interval_ms: Some(500),
            session_active_interval_ms: Some(300),
            tcp_server: true,
        }));
        assert_eq!(adverts.get(1), None);
    }

    #[test]
    fn values_out_of_range_count_as_absent() {
        let txt = from_pairs([
            ("D", "4096"), ("VP", "65521"), ("PH", "0"), ("SII", "3600001"), ("DT", "light"), ("T", "2"),
        ].into_iter());
        assert_eq!(txt, CommissionableTxt { vendor_id: Some(65521), ..Default::default() });
    }

    #[test]
    fn other_packets_change_nothing() {
        let adverts = Adverts::default();
        adverts.note(&packet("00000000000000AA", "_matterc", FULL));
        adverts.note(&packet("00000000000000AA", "_matterc", &[]));
        adverts.note(&packet("00000000000000BB", "_matterd", FULL));
        adverts.note(&packet("printer", "_matterc", FULL));
        adverts.note(b"junk");
        assert_eq!(adverts.get(0xAA).unwrap().discriminator, Some(3840));
        assert_eq!(adverts.0.borrow().len(), 1);
    }

    #[test]
    fn a_flood_of_devices_does_not_grow_without_bound() {
        let adverts = Adverts::default();
        for id in 0..MAX_ADVERTS + 10 {
            adverts.note(&packet(&format!("{id:016X}"), "_matterc", FULL));
        }
        assert!(adverts.0.borrow().len() <= MAX_ADVERTS);
        assert!(adverts.get(MAX_ADVERTS as u64 + 9).is_some(), "the last one is always there");
    }
}
