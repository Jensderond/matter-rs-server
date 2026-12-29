//! Commissioning a new node onto our fabric, RCAC-direct.
//!
//! The spike flow (`spike/src/main.rs:229-350`), with the offline CA chain
//! replaced by the persisted identity: PASE + over-PASE configuration, then
//! CASE + `CommissioningComplete` (both in [`super::commissioner`]). Both phases
//! carry an outer timeout, because a device whose failsafe is still armed from a
//! previous attempt answers everything `Busy` for ~60s (spike finding 2) and
//! rs-matter's MRP retries would otherwise keep the request alive far past any
//! caller's patience.

use core::future::Future;
use core::num::NonZeroU8;
use core::pin::pin;

use embassy_futures::select::{select, Either};
use embassy_time::{Duration, Timer};
use matter_rs_controller::stack_api::{
    CommissionOutcome, CommissionRequest, PaseTarget, StackError, StackErrorKind,
};
use rs_matter::cert::MAX_CERT_TLV_AND_ASN1_LEN;
use rs_matter::crypto::Crypto;
use rs_matter::error::{Error, ErrorCode};
use rs_matter::pairing::qr::QrPayload;
use rs_matter::transport::network::mdns::CommissionableFilter;
use rs_matter::transport::network::Address;

use crate::ctx::{map_err, StackCtx, COMMISSION_TIMEOUT_SECS};
use crate::noc::NocGenerator;
use crate::ops::{addr_to_string, bluetooth, commissioner, discovery, fabrics, ip_of};

/// How long to wait for a commissionable advertisement. Generous because a
/// device that has just been power-cycled may take seconds to start advertising,
/// and this is a user-initiated, foreground operation.
const BROWSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Scratch for `QrPayload::parse`: the base38 body never decodes to more bytes
/// than the input string, and a `MT:` code with optional data stays well under
/// this (`rs-matter-ref/rs-matter/src/pairing/qr.rs:426`).
const QR_BUF_LEN: usize = 512;

/// The device a request is about.
enum Device {
    Matching(CommissionableFilter),
    At(Address),
}

pub(crate) async fn commission<C: Crypto>(
    ctx: &StackCtx<C>,
    req: CommissionRequest,
) -> Result<CommissionOutcome, StackError> {
    // 1. Resolve the passcode and, unless Bluetooth may find the device first, the
    //    addresses to run PASE against.
    let mut qr_buf = [0u8; QR_BUF_LEN];
    let (passcode, device) = resolve_target(&req.target, &mut qr_buf)?;
    let bluetooth = match (&device, &ctx.ble, &req.bluetooth) {
        (Device::Matching(filter), Some(ble), Some(credentials)) => Some((filter, ble, credentials)),
        _ => None,
    };
    let addrs = match &device {
        _ if bluetooth.is_some() => vec![],
        Device::Matching(filter) => find_on_network(ctx, filter).await?,
        Device::At(addr) => vec![*addr],
    };

    // 2. A NocGenerator over the persisted CA. RCAC-direct: the signer *is* the
    //    root key and the ICAC is empty, because matter.js rejects rs-matter's
    //    ICAC (spike finding 1).
    //
    //    Ours, not rs-matter's: a fabric migrated from matter.js has an RCAC
    //    whose subject DN legally omits the FabricId RDN, which rs-matter's
    //    rejects — and the device NOCs it mints must mirror the root's actual
    //    subject shape in their issuer DN either way. The RCAC's own RDN still
    //    wins when present (the stored scalar is warn-only on mismatch,
    //    see `identity::install`); the scalar is only the fallback for the
    //    FabricId-less migrated shape, where it equals the fabric id the
    //    controller NOC's subject carries.
    let ca_key = crate::identity::canon_secret_key(&ctx.identity.ca_private_key).map_err(map_err)?;
    let noc_fabric_id = rs_matter::cert::CertRef::new(rs_matter::tlv::TLVElement::new(
        &ctx.identity.rcac_tlv,
    ))
    .get_fabric_id()
    .unwrap_or(ctx.identity.fabric_id);
    let mut noc_buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
    let mut noc_generator = NocGenerator::create_with_fabric_id(
        ca_key.reference(),
        &ctx.identity.rcac_tlv,
        noc_fabric_id,
        &mut noc_buf,
    )
    .map_err(map_err)?;

    // 3. and 4. Get it onto our fabric.
    let Commissioned { device_fabric_index, addr } = match bluetooth {
        Some((filter, ble, credentials)) => {
            let device = (passcode, filter);
            // Boxed, as it is large, and would take up its space without Bluetooth too.
            Box::pin(bluetooth::commission(ctx, ble, credentials, device, &mut noc_generator, req.node_id))
                .await?
        }
        None => {
            let pase = first_reachable(&addrs, |addr| {
                commissioner::PaseSession::establish(ctx, addr, passcode)
            });
            over_network(ctx, pase, &mut noc_generator, req.node_id).await?
        }
    };

    // 5. Name our fabric on the new node, so other administrators see it. Purely
    //    cosmetic, and the node is already commissioned — never fail here.
    fabrics::push_fabric_label(ctx, req.node_id, &req.fabric_label).await;

    let address = addr_to_string(&addr);
    // The address PASE succeeded on is the best `node_addresses` answer we have
    // until the supervisor's first CASE session refreshes it.
    ctx.addrs.borrow_mut().insert(req.node_id, vec![ip_of(&address)]);

    Ok(CommissionOutcome { device_fabric_index: device_fabric_index.get(), address })
}

/// A device that is on our fabric now, and where.
pub(super) struct Commissioned {
    pub device_fabric_index: NonZeroU8,
    pub addr: Address,
}

/// Both phases, for a device on the IP network. `pase` is within phase 1's budget.
pub(super) async fn over_network<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: impl Future<Output = Result<(commissioner::PaseSession, Address), Error>>,
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<Commissioned, StackError> {
    // 3. Phase 1 — ArmFailSafe .. AddNOC over PASE. The device's attestation is
    //    not verified: rs-matter has no PAA-chain verification path yet. Accepted
    //    v1 gap.
    let (_pase, device_fabric_index, addr) = {
        let fut = pin!(async {
            let (pase, addr) = pase.await?;
            let fabric_index =
                commissioner::add_to_fabric(ctx, &pase, noc_generator, node_id).await?;
            // Kept open until commissioning is over, as CHIP does.
            Ok((pase, fabric_index, addr))
        });
        let timeout = pin!(Timer::after(Duration::from_secs(COMMISSION_TIMEOUT_SECS)));
        match select(fut, timeout).await {
            Either::First(r) => r.map_err(map_err)?,
            Either::Second(()) => {
                return Err(StackError::new(
                    StackErrorKind::Timeout,
                    format!(
                        "commissioning timed out after {COMMISSION_TIMEOUT_SECS}s (a previous \
                         failed attempt may hold the device's PASE session for ~60s)"
                    ),
                ))
            }
        }
    };

    // 4. Phase 2 — CASE against the freshly-installed operational identity, then
    //    CommissioningComplete.
    //
    //    The two 60s budgets add up to 120s against a failsafe the device armed
    //    for 60 (`commissioner::FAIL_SAFE_SECS`), which
    //    `complete_via_case` never re-arms — so a phase 1 that took 55s leaves
    //    phase 2 about 5 useful seconds no matter what its own timeout says. The
    //    two-phase 60s structure is kept deliberately (it is the spike's, and
    //    shortening phase 2 would only move the failure earlier), but the message
    //    has to name the real cause: the user's next action is a retry, which will
    //    hit `BUSY_MESSAGE` until the failsafe finishes rolling back.
    {
        let fut = pin!(commissioner::complete_via_case(ctx, addr, node_id));
        let timeout = pin!(Timer::after(Duration::from_secs(COMMISSION_TIMEOUT_SECS)));
        match select(fut, timeout).await {
            Either::First(r) => r.map_err(map_err)?,
            Either::Second(()) => {
                return Err(StackError::new(
                    StackErrorKind::Timeout,
                    format!(
                        "CASE completion timed out after {COMMISSION_TIMEOUT_SECS}s; the device's \
                         60s failsafe has expired, so it has rolled back the partial commissioning \
                         and may report Busy for ~60s"
                    ),
                ))
            }
        }
    }

    Ok(Commissioned { device_fabric_index, addr })
}

/// Run `connect` against each of a device's `addrs` in turn, up to the first that
/// answers, and return that one along with the outcome.
///
/// rs-matter ranks the addresses by how likely they are to work, but cannot know our
/// routes: a global IPv6 address goes before a unique local one, even on a host that
/// only has a route to the latter.
///
/// Only a `TxTimeout` moves on to the next: nothing we sent was acknowledged, which
/// is also what a send the kernel refused ends in. Anything else came from the device
/// (a wrong passcode, say) or concerns us, and would be no different elsewhere.
pub(super) async fn first_reachable<T, F>(
    addrs: &[Address],
    mut connect: impl FnMut(Address) -> F,
) -> Result<(T, Address), Error>
where
    F: Future<Output = Result<T, Error>>,
{
    let mut last = Error::from(ErrorCode::NotFound);
    for &addr in addrs {
        match connect(addr).await {
            Ok(v) => return Ok((v, addr)),
            Err(e) if e.code() == ErrorCode::TxTimeout => {
                tracing::warn!("no answer from {}", addr_to_string(&addr));
                last = e;
            }
            Err(e) => return Err(e),
        }
    }
    Err(last)
}

/// The passcode for the PASE handshake, and the device to run it with.
///
/// `qr_buf` is the caller's scratch because a parsed `QrPayload` borrows from it.
fn resolve_target(target: &PaseTarget, qr_buf: &mut [u8]) -> Result<(u32, Device), StackError> {
    let (passcode, filter) = match target {
        PaseTarget::Code { code } => parse_pairing_code(code.trim(), qr_buf)?,
        PaseTarget::OnNetwork { passcode, long_discriminator, short_discriminator, vendor_id } => (
            *passcode,
            CommissionableFilter {
                discriminator: *long_discriminator,
                short_discriminator: *short_discriminator,
                vendor_id: *vendor_id,
                product_id: None,
                device_type: None,
                // With no discriminator or vendor to select on, the only way to
                // avoid picking up an already-commissioned node is the `_CM`
                // subtype.
                commissioning_mode_only: long_discriminator.is_none()
                    && short_discriminator.is_none()
                    && vendor_id.is_none(),
            },
        ),
        // No discovery needed: the caller told us exactly where to knock.
        PaseTarget::Address { passcode, addr } => {
            return Ok((*passcode, Device::At(parse_socket_addr(addr)?)))
        }
    };

    Ok((passcode, Device::Matching(filter)))
}

/// The addresses, best first, of the first device on the IP network to match.
async fn find_on_network<C: Crypto>(
    ctx: &StackCtx<C>,
    filter: &CommissionableFilter,
) -> Result<Vec<Address>, StackError> {
    // Through `browse_one` rather than the transport directly, so the wait for the
    // shared browse slot is bounded too — see its doc comment.
    let (addrs, instance) = discovery::browse_one(ctx, filter, BROWSE_TIMEOUT).await?;
    let all: Vec<String> = addrs.iter().map(addr_to_string).collect();
    tracing::info!("discovered commissionable {instance:016X} at {}", all.join(", "));

    Ok(addrs)
}

/// A `MT:` QR string or an 11-/21-digit manual pairing code -> the passcode plus
/// the mDNS filter that finds the device it describes.
///
/// The distinction matters beyond parsing: a QR carries the full 12-bit
/// discriminator and yields a filter that can pin down one device, while a manual
/// code carries only its top 4 bits, so the filter may match several and PASE
/// then decides.
fn parse_pairing_code(
    code: &str,
    qr_buf: &mut [u8],
) -> Result<(u32, CommissionableFilter), StackError> {
    if code.starts_with("MT:") {
        let qr = QrPayload::parse(code, qr_buf).map_err(|e| invalid_code("QR code", e))?;
        Ok((qr.passcode(), CommissionableFilter::for_qr_code(&qr)))
    } else {
        let manual =
            QrPayload::parse_pairing_code(code).map_err(|e| invalid_code("pairing code", e))?;
        Ok((manual.passcode(), CommissionableFilter::for_pairing_code(&manual)))
    }
}

/// A malformed code is the caller's mistake, not the SDK's — a mistyped digit
/// must read as `InvalidArguments` rather than as an opaque stack failure.
fn invalid_code(what: &str, e: Error) -> StackError {
    StackError::new(StackErrorKind::InvalidArguments, format!("invalid {what}: Error::{e}"))
}

/// `"ip:port"` (or a bracketed IPv6 form) -> a UDP [`Address`].
fn parse_socket_addr(addr: &str) -> Result<Address, StackError> {
    addr.parse::<std::net::SocketAddr>().map(Address::Udp).map_err(|e| {
        StackError::new(StackErrorKind::InvalidArguments, format!("invalid ip_addr: {e}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use embassy_futures::block_on;

    /// Connect to three addresses that answer with `outcomes`; the result, and how
    /// many were tried.
    fn try_addresses(outcomes: [Result<(), ErrorCode>; 3]) -> (Result<Address, ErrorCode>, usize) {
        let addrs: Vec<Address> = (1..=3)
            .map(|i| parse_socket_addr(&format!("[fd00::{i}]:5540")).expect("literal"))
            .collect();
        let mut tried = Vec::new();
        let result = block_on(first_reachable(&addrs, |addr| {
            tried.push(addr);
            core::future::ready(outcomes[tried.len() - 1].map_err(Error::from))
        }));
        assert_eq!(tried, addrs[..tried.len()], "best first, none skipped");
        (result.map(|((), addr)| addr).map_err(|e| e.code()), tried.len())
    }

    #[test]
    fn an_address_that_does_not_answer_is_followed_by_the_next() {
        let dead = Err(ErrorCode::TxTimeout);
        let second = parse_socket_addr("[fd00::2]:5540").expect("literal");
        assert_eq!(try_addresses([dead, Ok(()), Ok(())]), (Ok(second), 2));
        // The error of the last one is what is left to report.
        assert_eq!(try_addresses([dead; 3]), (Err(ErrorCode::TxTimeout), 3));
    }

    /// Every address leads to the same device. After an answer from it, trying the
    /// next would only spend another of its few passcode attempts.
    #[test]
    fn an_answer_from_the_device_is_final() {
        // `Invalid` is what rs-matter makes of a wrong passcode; `RxTimeout` means it
        // acknowledged our message and then said nothing.
        for code in [ErrorCode::Invalid, ErrorCode::Busy, ErrorCode::RxTimeout] {
            assert_eq!(try_addresses([Err(code), Ok(()), Ok(())]), (Err(code), 1));
        }
    }

    /// The canonical Matter test device's QR: passcode 20202021, discriminator
    /// 3840. The filter must carry the *long* discriminator, because that is what
    /// makes a QR-driven commissioning target exactly one device.
    #[test]
    fn a_qr_code_yields_the_passcode_and_a_long_discriminator_filter() {
        let mut buf = [0u8; QR_BUF_LEN];
        let (passcode, filter) =
            parse_pairing_code("MT:-24J0AFN00KA0648G00", &mut buf).expect("valid QR");
        assert_eq!(passcode, 20_202_021);
        assert_eq!(filter.discriminator, Some(3840));
        assert_eq!(filter.short_discriminator, None);
        // Deliberately absent even though the QR carries them: a device may
        // advertise an anonymized product id (`qr.rs:770`).
        assert_eq!(filter.vendor_id, None);
        assert_eq!(filter.product_id, None);
        assert!(!filter.commissioning_mode_only);
    }

    /// The same device's manual code. Only the top 4 discriminator bits survive
    /// the encoding, so the filter must use `short_discriminator` — filtering on
    /// `discriminator` here would silently never match.
    #[test]
    fn a_manual_code_yields_a_short_discriminator_filter() {
        let mut buf = [0u8; QR_BUF_LEN];
        let (passcode, filter) = parse_pairing_code("34970112332", &mut buf).expect("valid code");
        assert_eq!(passcode, 20_202_021);
        assert_eq!(filter.short_discriminator, Some(15)); // 3840 >> 8
        assert_eq!(filter.discriminator, None);
    }

    #[test]
    fn the_pretty_manual_code_form_is_accepted() {
        let mut buf = [0u8; QR_BUF_LEN];
        let (passcode, _) = parse_pairing_code("3497-0112-332", &mut buf).expect("valid code");
        assert_eq!(passcode, 20_202_021);
    }

    /// A mistyped code must be the caller's fault, with the reason visible.
    #[test]
    fn a_malformed_code_is_invalid_arguments() {
        let cases = [
            ("MT:not-base38!!", "QR code"),
            ("MT:", "QR code"),
            ("34970112333", "pairing code"), // bad Verhoeff check digit
            ("123", "pairing code"),
            ("", "pairing code"),
            ("abcdefghijk", "pairing code"),
        ];
        for (code, what) in cases {
            let mut buf = [0u8; QR_BUF_LEN];
            let e = parse_pairing_code(code, &mut buf).expect_err("must be rejected");
            assert_eq!(e.kind, StackErrorKind::InvalidArguments, "for {code:?}");
            assert!(e.message.starts_with(&format!("invalid {what}: Error::")), "{}", e.message);
            // Never the `Debug` spelling: rs-matter is built with `backtrace`, so
            // `{e:?}` would put a whole stack trace in the WS `details` field.
            assert!(!e.message.contains("stack backtrace"), "{}", e.message);
        }
    }

    #[test]
    fn an_ip_address_target_becomes_a_udp_address() {
        assert_eq!(
            parse_socket_addr("192.168.1.50:5540").expect("v4"),
            Address::Udp("192.168.1.50:5540".parse().unwrap())
        );
        assert_eq!(
            parse_socket_addr("[fe80::1%2]:5540").expect("scoped v6"),
            Address::Udp("[fe80::1%2]:5540".parse().unwrap())
        );
    }

    /// The message is the one the WS client sees, so pin its shape.
    #[test]
    fn an_unparseable_address_names_itself() {
        for bad in ["192.168.1.50", "not-an-address", "", "fe80::1:5540"] {
            let e = parse_socket_addr(bad).expect_err("must be rejected");
            assert_eq!(e.kind, StackErrorKind::InvalidArguments);
            assert!(e.message.starts_with("invalid ip_addr: "), "{}", e.message);
        }
    }
}
