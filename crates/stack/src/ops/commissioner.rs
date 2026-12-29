//! The wire half of commissioning: `ArmFailSafe` through `AddNOC` over PASE,
//! then CASE and `CommissioningComplete`.
//!
//! A port of rs-matter's `onboard::Commissioner`, for one reason: that one takes
//! rs-matter's own `NocGenerator` as a concrete type, which refuses a root
//! without a `FabricId` in its subject DN — so with it, a migrated matter.js
//! fabric could never commission another device (see [`crate::noc`]). It is
//! RCAC-direct and accepts any device attestation, as `super::commission` has
//! always asked of it.

use core::num::NonZeroU8;

use rs_matter::cert::gen::VALID_FOREVER;
use rs_matter::crypto::{Crypto, Rng as _, AEAD_CANON_KEY_LEN};
use rs_matter::dm::clusters::decl::general_commissioning::{
    CommissioningErrorEnum, GeneralCommissioningClient as _,
};
use rs_matter::dm::clusters::decl::operational_credentials::{
    NodeOperationalCertStatusEnum, OperationalCredentialsClient as _,
};
use rs_matter::error::{Error, ErrorCode};
use rs_matter::sc::case::CaseInitiator;
use rs_matter::sc::ExchangeInitiator as _;
use rs_matter::tlv::{FromTLV, OctetStr, TLVElement};
use rs_matter::transport::exchange::Exchange;
use rs_matter::transport::network::Address;
use rs_matter::Matter;

use crate::ctx::StackCtx;
use crate::noc::NocGenerator;
use crate::ops::ROOT_ENDPOINT;

/// `ExpiryLengthSeconds` for `ArmFailSafe`: rs-matter's `CommissionOptions`
/// default.
pub(super) const FAIL_SAFE_SECS: u16 = 60;

/// `NOCSRElements`' `csr` and `CSRNonce` fields.
const NOCSR_TAG_CSR: u8 = 1;
const NOCSR_TAG_NONCE: u8 = 2;

/// Our PASE session with the device being commissioned, expired on drop.
///
/// A guard because the caller's timeouts *drop* the commissioning future, and a
/// PASE session is never reused: left behind it only occupies a session slot.
/// Expired rather than removed, so that a trailing ack still goes out.
pub(super) struct PaseSession {
    matter: &'static Matter<'static>,
    id: u32,
}

impl PaseSession {
    /// Run PASE against the device at `addr`.
    pub async fn establish<C: Crypto>(
        ctx: &StackCtx<C>,
        addr: Address,
        passcode: u32,
    ) -> Result<Self, Error> {
        let id = Exchange::establish_pase(ctx.matter, &ctx.crypto, addr, passcode).await?;
        Ok(Self { matter: ctx.matter, id })
    }

    pub(super) fn exchange<C: Crypto>(&self, ctx: &StackCtx<C>) -> Result<Exchange<'static>, Error> {
        Exchange::initiate_for_session(self.matter.transport(), &ctx.crypto, self.id)
    }
}

impl Drop for PaseSession {
    fn drop(&mut self) {
        self.matter.with_state(|s| s.sessions.expire_where(|sess| sess.id() == self.id));
    }
}

/// Phase 1: `ArmFailSafe` through `AddNOC`. Returns the fabric index the device
/// assigned us. Its fail-safe is still armed then; [`complete_via_case`] ends it.
///
/// On failure the device is told to disarm its fail-safe, so that it rolls back
/// and accepts a next attempt at once: that attempt runs over a new PASE
/// session, which a device refuses while the fail-safe holds the old one.
pub(super) async fn add_to_fabric<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<NonZeroU8, Error> {
    let result = try_add_to_fabric(ctx, pase, noc_generator, node_id).await;

    if result.is_err() {
        // Best effort: the device may be gone.
        let _ = arm_fail_safe(ctx, pase, 0).await;
    }

    result
}

async fn try_add_to_fabric<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<NonZeroU8, Error> {
    arm_fail_safe(ctx, pase, FAIL_SAFE_SECS).await?;

    let noc = request_noc(ctx, pase, noc_generator, node_id).await?;

    // The IPK goes over the wire as the epoch key, not as the operational key
    // derived from it.
    let mut ipk = [0u8; AEAD_CANON_KEY_LEN];
    let (rcac, admin_node_id, admin_vendor_id) = ctx.matter.with_state(|s| {
        let fabric = s.fabrics.fabric(ctx.fab_idx)?;
        ipk.copy_from_slice(fabric.ipk().epoch_key().access());
        Ok::<_, Error>((fabric.root_ca().to_vec(), fabric.node_id(), fabric.vendor_id()))
    })?;

    pase.exchange(ctx)?
        .operational_credentials()
        .add_trusted_root_certificate(ROOT_ENDPOINT, |req| {
            req.root_ca_certificate(OctetStr::new(&rcac))?.end()
        })
        .await?;

    let handle = pase
        .exchange(ctx)?
        .operational_credentials()
        .add_noc(ROOT_ENDPOINT, |req| {
            req.noc_value(OctetStr::new(noc))?
                .icac_value(None)? // RCAC-direct: no ICAC, ever
                .ipk_value(OctetStr::new(&ipk))?
                .case_admin_subject(admin_node_id)?
                .admin_vendor_id(admin_vendor_id)?
                .end()
        })
        .await?;
    let (status, fabric_index) = {
        let resp = handle.response()?;
        (resp.status_code()?, resp.fabric_index()?)
    };
    handle.complete().await?;

    if status != NodeOperationalCertStatusEnum::OK {
        return Err(ErrorCode::Failure.into());
    }

    // 0 is reserved for "no fabric", so a success carrying it is a device bug.
    fabric_index
        .and_then(NonZeroU8::new)
        .ok_or_else(|| ErrorCode::InvalidData.into())
}

/// Phase 2: CASE with the device at `addr` under its new operational identity,
/// then `CommissioningComplete`.
///
/// `addr` is the address PASE ran against, so this needs no working mDNS.
/// rs-matter's own `Commissioner` always resolves the device over mDNS here.
pub(super) async fn complete_via_case<C: Crypto>(
    ctx: &StackCtx<C>,
    addr: Address,
    node_id: u64,
) -> Result<(), Error> {
    let exchange = Exchange::initiate_plaintext(ctx.matter.transport(), &ctx.crypto, addr).await?;
    CaseInitiator::perform(ctx.matter, exchange, &ctx.crypto, ctx.fab_idx, node_id, None).await?;

    let handle = Exchange::initiate(ctx.matter, &ctx.crypto, ctx.fab_idx, node_id)
        .await?
        .general_commissioning()
        .commissioning_complete(ROOT_ENDPOINT)
        .await?;
    let code = handle.response()?.error_code()?;
    handle.complete().await?;

    commissioning_ok(code)
}

/// `GeneralCommissioning::ArmFailSafe`; an expiry of 0 disarms it.
pub(super) async fn arm_fail_safe<C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    expiry_secs: u16,
) -> Result<(), Error> {
    let handle = pase
        .exchange(ctx)?
        .general_commissioning()
        .arm_fail_safe(ROOT_ENDPOINT, |req| {
            req.expiry_length_seconds(expiry_secs)?.breadcrumb(0)?.end()
        })
        .await?;
    let code = handle.response()?.error_code()?;
    handle.complete().await?;

    commissioning_ok(code)
}

/// `OperationalCredentials::CSRRequest`, and the NOC signed for its answer.
async fn request_noc<'g, C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    noc_generator: &'g mut NocGenerator<'_>,
    node_id: u64,
) -> Result<&'g [u8], Error> {
    let mut nonce = [0u8; 32];
    ctx.crypto.rand()?.fill_bytes(&mut nonce);

    let handle = pase
        .exchange(ctx)?
        .operational_credentials()
        .csr_request(ROOT_ENDPOINT, |req| {
            req.csr_nonce(OctetStr::new(&nonce))?.is_for_update_noc(None)?.end()
        })
        .await?;

    let noc = {
        let resp = handle.response()?;
        // `NOCSRElements` is an octet string holding a TLV struct of its own.
        let elements = resp.nocsr_elements()?;
        let elements = TLVElement::new(elements.0).structure()?;
        let csr = OctetStr::from_tlv(&elements.ctx(NOCSR_TAG_CSR)?)?;
        let echo = OctetStr::from_tlv(&elements.ctx(NOCSR_TAG_NONCE)?)?;
        if echo.0 != nonce {
            // Not the answer to our request: do not sign it.
            return Err(ErrorCode::Failure.into());
        }

        noc_generator.generate(&ctx.crypto, csr.0, node_id, VALID_FOREVER)?
    };
    handle.complete().await?;

    Ok(noc)
}

pub(super) fn commissioning_ok(code: CommissioningErrorEnum) -> Result<(), Error> {
    if code == CommissioningErrorEnum::OK {
        Ok(())
    } else {
        Err(ErrorCode::Failure.into())
    }
}
