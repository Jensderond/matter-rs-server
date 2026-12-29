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
use embassy_time::{Duration, Instant, Timer};
use matter_rs_controller::interactions::OnboardingPayload;
use matter_rs_controller::stack_api::{
    CommissionFailure, CommissionOutcome, CommissionRequest, PaseTarget, StackError, StackErrorKind,
};
use rs_matter::cert::MAX_CERT_TLV_AND_ASN1_LEN;
use rs_matter::crypto::Crypto;
use rs_matter::error::{Error, ErrorCode};
use rs_matter::transport::network::mdns::CommissionableFilter;
use rs_matter::transport::network::Address;

use crate::ctx::{map_err, StackCtx, COMMISSION_TIMEOUT_SECS};
use crate::noc::NocGenerator;
use crate::ops::{addr_to_string, bluetooth, commissioner, discovery, fabrics, ip_of, payload};

/// How long to wait for a commissionable advertisement. Generous because a
/// device that has just been power-cycled may take seconds to start advertising,
/// and this is a user-initiated, foreground operation.
const BROWSE_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) async fn commission<C: Crypto>(
    ctx: &StackCtx<C>,
    req: CommissionRequest,
) -> Result<CommissionOutcome, StackError> {
    // 1. A code that is no good is refused before anything else.
    if let PaseTarget::Code { code } = &req.target {
        payload::parse(code)?;
    }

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
    let Commissioned { device_fabric_index, addr } = match (&req.target, &ctx.ble, &req.bluetooth) {
        // Boxed, as it is large, and would take up its space without Bluetooth too.
        (PaseTarget::Code { code }, Some(ble), Some(credentials)) => {
            let (passcode, filter) = parse_pairing_code(code)?;
            let device = (passcode, &filter);
            Box::pin(bluetooth::commission(ctx, ble, credentials, device, &req, &mut noc_generator)).await?
        }
        _ => over_network(ctx, &req, &mut noc_generator).await?,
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

/// Commission a device that is on the IP network already.
async fn over_network<C: Crypto>(
    ctx: &StackCtx<C>,
    req: &CommissionRequest,
    noc_generator: &mut NocGenerator<'_>,
) -> Result<Commissioned, StackError> {
    // 3. Phase 1 — find the device, then PASE and ArmFailSafe .. AddNOC over it.
    //
    //    An address from the client is a hint that may be out of date, so as long as
    //    the device has not joined, any failure there is followed by looking for it.
    let first = join(ctx, &req.target, req, noc_generator).await;
    let (_pase, device_fabric_index, addr) = match (first, &req.target) {
        (Err(e), PaseTarget::Address { addr, otherwise, .. }) => {
            tracing::info!("commissioning at {addr} failed, discovering the device instead: {}", e.message);
            join(ctx, otherwise, req, noc_generator).await?
        }
        (joined, _) => joined?,
    };
    complete(ctx, addr, req.node_id).await?;
    Ok(Commissioned { device_fabric_index, addr })
}

/// Commission the device on the IP network that `pase` is a session with.
pub(super) async fn over_session<C: Crypto>(
    ctx: &StackCtx<C>,
    (pase, addr): (commissioner::PaseSession, Address),
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<Commissioned, StackError> {
    let device_fabric_index = add(ctx, &pase, noc_generator, node_id).await?;
    complete(ctx, addr, node_id).await?;
    Ok(Commissioned { device_fabric_index, addr })
}

/// ArmFailSafe .. AddNOC, the rest of phase 1.
async fn add<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &commissioner::PaseSession,
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<NonZeroU8, StackError> {
    let limit = Duration::from_secs(COMMISSION_TIMEOUT_SECS);
    within(limit, commissioner::add_to_fabric(ctx, pase, noc_generator, node_id), map_err).await
}

async fn complete<C: Crypto>(ctx: &StackCtx<C>, addr: Address, node_id: u64) -> Result<(), StackError> {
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
    let fut = pin!(commissioner::complete_via_case(ctx, addr, node_id));
    let timeout = pin!(Timer::after(Duration::from_secs(COMMISSION_TIMEOUT_SECS)));
    match select(fut, timeout).await {
        Either::First(r) => r.map_err(map_err),
        Either::Second(()) => Err(StackError::new(
            StackErrorKind::Timeout,
            format!(
                "CASE completion timed out after {COMMISSION_TIMEOUT_SECS}s; the device's \
                 60s failsafe has expired, so it has rolled back the partial commissioning \
                 and may report Busy for ~60s"
            ),
        )),
    }
}

/// Phase 1 of [`commission`]: find `target` and add it to our fabric. The PASE session
/// that comes back is to be kept open until commissioning is over, as CHIP does.
///
/// The device's attestation is not verified: rs-matter has no PAA-chain verification
/// path yet. Accepted v1 gap.
async fn join<C: Crypto>(
    ctx: &StackCtx<C>,
    target: &PaseTarget,
    req: &CommissionRequest,
    noc_generator: &mut NocGenerator<'_>,
) -> Result<(commissioner::PaseSession, NonZeroU8, Address), StackError> {
    let started = Instant::now();
    let budget = req.discovery_timeout.map(|t| Duration::from_millis(t.as_millis() as u64));
    let (passcode, addrs) = resolve_target(ctx, target, budget.unwrap_or(BROWSE_TIMEOUT)).await?;

    // The client's budget covers PASE too, but only what it spends on finding the
    // device; an address it supplied has cost nothing yet.
    let limit = Duration::from_secs(COMMISSION_TIMEOUT_SECS);
    let pase_limit = match (budget, target) {
        (None, _) | (_, PaseTarget::Address { .. }) => limit,
        (Some(budget), _) => {
            Duration::from_ticks(budget.as_ticks().saturating_sub(started.elapsed().as_ticks())).min(limit)
        }
    };
    let connect = first_reachable(&addrs, |addr| commissioner::PaseSession::establish(ctx, addr, passcode));
    let (pase, addr) = within(pase_limit, connect, pase_failed).await?;
    let fabric_index = add(ctx, &pase, noc_generator, req.node_id).await?;
    Ok((pase, fabric_index, addr))
}

async fn within<T>(
    limit: Duration,
    fut: impl Future<Output = Result<T, Error>>,
    map: impl FnOnce(Error) -> StackError,
) -> Result<T, StackError> {
    let fut = pin!(fut);
    match select(fut, Timer::after(limit)).await {
        Either::First(r) => r.map_err(map),
        Either::Second(()) => Err(StackError::new(
            StackErrorKind::Timeout,
            format!(
                "commissioning timed out after {}s (a previous failed attempt may hold the \
                 device's PASE session for ~60s)",
                limit.as_secs()
            ),
        )),
    }
}

/// A failed PASE. `Invalid` is what rs-matter makes of a passcode that does not match,
/// but also of a device that turns the session down for another reason: it does not
/// say which. The first is by far the most common.
pub(super) fn pase_failed(e: Error) -> StackError {
    match e.code() {
        ErrorCode::Invalid => StackError::new(
            StackErrorKind::Sdk,
            "The pairing code does not match the device. Check the code and commission again.",
        )
        .with_reason(CommissionFailure::PasscodeMismatch),
        _ => map_err(e),
    }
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

/// `(passcode, addresses)` for the PASE handshake, the addresses best first. Looks for
/// the device for at most `budget`.
async fn resolve_target<C: Crypto>(
    ctx: &StackCtx<C>,
    target: &PaseTarget,
    budget: Duration,
) -> Result<(u32, Vec<Address>), StackError> {
    let (passcode, filter) = match target {
        PaseTarget::Code { code } => parse_pairing_code(code)?,
        PaseTarget::OnNetwork { passcode, long_discriminator, short_discriminator, vendor_id, device_type } => (
            *passcode,
            CommissionableFilter {
                discriminator: *long_discriminator,
                short_discriminator: *short_discriminator,
                vendor_id: *vendor_id,
                product_id: None,
                device_type: *device_type,
                // With no discriminator, vendor or device type to select on, the only way to
                // avoid picking up an already-commissioned node is the `_CM`
                // subtype.
                commissioning_mode_only: long_discriminator.is_none()
                    && short_discriminator.is_none()
                    && vendor_id.is_none()
                    && device_type.is_none(),
            },
        ),
        // No discovery needed: the caller told us exactly where to knock.
        PaseTarget::Address { passcode, addr, .. } => {
            return Ok((*passcode, vec![parse_socket_addr(addr)?]))
        }
    };

    Ok((passcode, find_on_network(ctx, &filter, budget).await?))
}

/// The addresses, best first, of the first device on the IP network to match.
pub(super) async fn find_on_network<C: Crypto>(
    ctx: &StackCtx<C>,
    filter: &CommissionableFilter,
    budget: Duration,
) -> Result<Vec<Address>, StackError> {
    // Through `browse_one` rather than the transport directly, so the wait for the
    // shared browse slot is bounded too — see its doc comment.
    let (addrs, instance) = discovery::browse_one(ctx, filter, budget).await.map_err(|e| {
        if e.kind != StackErrorKind::NodeUnreachable {
            return e;
        }
        StackError::new(e.kind, "no commissionable device that matches was found on the network")
            .with_reason(CommissionFailure::NotDiscovered)
    })?;
    let all: Vec<String> = addrs.iter().map(addr_to_string).collect();
    tracing::info!("discovered commissionable {instance:016X} at {}", all.join(", "));

    Ok(addrs)
}

/// A pairing code -> the passcode plus the mDNS filter that finds the device it
/// describes.
///
/// A QR code carries the full 12-bit discriminator and yields a filter that can pin
/// down one device, while a manual code carries only its top 4 bits, so the filter may
/// match several and PASE then decides. Of a QR code for several devices, this is the
/// first, as in matterjs-server.
///
/// The vendor and product id stay out of the filter even when the code has them: a
/// device may advertise an anonymized product id.
fn parse_pairing_code(code: &str) -> Result<(u32, CommissionableFilter), StackError> {
    let mut filter = CommissionableFilter::default();
    let passcode = match payload::parse(code)? {
        OnboardingPayload::Qr(devices) => {
            // `split` yields at least one part, so there is at least one device.
            let device = &devices[0];
            filter.discriminator = Some(device.discriminator);
            device.passcode
        }
        OnboardingPayload::Manual { short_discriminator, passcode, .. } => {
            filter.short_discriminator = Some(short_discriminator);
            passcode
        }
    };
    Ok((passcode, filter))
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
        let (passcode, filter) =
            parse_pairing_code("MT:-24J0AFN00KA0648G00").expect("valid QR");
        assert_eq!(passcode, 20_202_021);
        assert_eq!(filter.discriminator, Some(3840));
        assert_eq!(filter.short_discriminator, None);
        // Deliberately absent even though the QR carries them: a device may
        // advertise an anonymized product id.
        assert_eq!(filter.vendor_id, None);
        assert_eq!(filter.product_id, None);
        assert!(!filter.commissioning_mode_only);
    }

    /// The same device's manual code. Only the top 4 discriminator bits survive
    /// the encoding, so the filter must use `short_discriminator` — filtering on
    /// `discriminator` here would silently never match.
    #[test]
    fn a_manual_code_yields_a_short_discriminator_filter() {
        let (passcode, filter) = parse_pairing_code("34970112332").expect("valid code");
        assert_eq!(passcode, 20_202_021);
        assert_eq!(filter.short_discriminator, Some(15)); // 3840 >> 8
        assert_eq!(filter.discriminator, None);
    }

    /// The one PASE failure a client can act on: it offers the code again.
    #[test]
    fn a_rejected_passcode_is_told_apart_from_a_silent_device() {
        let e = pase_failed(ErrorCode::Invalid.into());
        assert_eq!(e.reason, Some(CommissionFailure::PasscodeMismatch));
        let e = pase_failed(ErrorCode::TxTimeout.into());
        assert_eq!((e.kind, e.reason), (StackErrorKind::Timeout, None));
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
