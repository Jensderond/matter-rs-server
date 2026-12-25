//! Minting NOCs (and test roots) for CA chains whose subject DN omits the
//! `FabricId` RDN.
//!
//! The RDN is **optional** in a CA cert's subject DN per Matter Core spec
//! §6.5.6, and CAs minted by other stacks (matter.js among them, so every fabric
//! migrated from the Node server) omit it. rs-matter's own
//! `onboard::noc::NocGenerator` rejects such chains with
//! [`ErrorCode::NoFabricId`], and always stamps `{ca_id, fabric_id}` into the
//! issuer DN — which a peer then compares against the stored root's subject DN
//! and rejects.
//!
//! [`NocGenerator`] here is that type with the fabric id supplied by the caller
//! and the issuer DN mirroring the signing cert's actual subject shape. It sits
//! on rs-matter's public [`CertGenerator`]; for a root that does carry the RDN,
//! the certificates have the same shape as rs-matter's. RCAC-direct only, like
//! everything else in this crate: there is no ICAC tier.

use rs_matter::cert::gen::{
    encode_serial_asn1, CertGenerator, CertType, IssuerDN, SubjectDN, Validity,
};
use rs_matter::cert::x509::csr::CsrRef;
use rs_matter::cert::{CertRef, MAX_CERT_TLV_AND_ASN1_LEN};
use rs_matter::crypto::{
    CanonPkcPublicKey, CanonPkcSecretKey, CanonPkcSecretKeyRef, Crypto, PublicKey, Rng, SecretKey,
    SigningSecretKey,
};
use rs_matter::error::{Error, ErrorCode};
use rs_matter::tlv::TLVElement;

/// NOC issuer for a single fabric, signing directly with the root's key.
pub(crate) struct NocGenerator<'a> {
    /// The RCAC's private key.
    signing_privkey: CanonPkcSecretKeyRef<'a>,
    fabric_id: u64,
    rcac_id: u64,
    /// Whether the root's subject DN carries a `FabricId` RDN, and therefore
    /// whether each NOC's issuer DN must carry one to mirror it.
    issuer_carries_fabric_id: bool,
    /// Scratch space the certs are built in.
    buf: &'a mut [u8],
}

impl<'a> NocGenerator<'a> {
    /// A generator over an existing root.
    ///
    /// When the RCAC does carry a `FabricId` it must agree with `fabric_id`.
    pub fn create_with_fabric_id(
        signing_privkey: CanonPkcSecretKeyRef<'a>,
        rcac: &[u8],
        fabric_id: u64,
        buf: &'a mut [u8],
    ) -> Result<Self, Error> {
        let rcac = CertRef::new(TLVElement::new(rcac));

        // The RDN is optional; anything else `get_fabric_id` reports
        // (malformed TLV, not a cert) is a real error.
        let rcac_fabric_id = match rcac.get_fabric_id() {
            Ok(id) => Some(id),
            Err(e) if e.code() == ErrorCode::NoFabricId => None,
            Err(e) => return Err(e),
        };
        if rcac_fabric_id.is_some_and(|id| id != fabric_id) {
            return Err(ErrorCode::InvalidData.into());
        }

        Ok(Self {
            signing_privkey,
            fabric_id,
            rcac_id: rcac.get_ca_id()?,
            issuer_carries_fabric_id: rcac_fabric_id.is_some(),
            buf,
        })
    }

    /// Issue a NOC for the public key `csr` carries.
    ///
    /// The serial number is derived from `node_id`, as rs-matter's generator
    /// does: unique per issuer without a persisted counter.
    pub fn generate<C: Crypto>(
        &mut self,
        crypto: C,
        csr: &[u8],
        node_id: u64,
        validity: Validity,
    ) -> Result<&[u8], Error> {
        let csr = CsrRef::new(csr)?;
        csr.verify(&crypto)?;

        let signing_privkey = crypto.secret_key(self.signing_privkey)?;
        let mut issuer_pubkey = CanonPkcPublicKey::new();
        signing_privkey.pub_key()?.write_canon(&mut issuer_pubkey)?;

        let cert_len = CertGenerator::new(self.buf).generate(
            &crypto,
            CertType::Noc,
            &encode_serial_asn1(node_id),
            validity,
            SubjectDN {
                node_id: Some(node_id),
                fabric_id: Some(self.fabric_id),
                cat_ids: &[],
                ca_id: None,
            },
            IssuerDN {
                ca_id: Some(self.rcac_id),
                // Peers validate this DN against the root's subject DN.
                fabric_id: self.issuer_carries_fabric_id.then_some(self.fabric_id),
                is_rcac: true,
            },
            csr.pubkey()?,
            Some(issuer_pubkey.reference()),
            &signing_privkey,
        )?;

        Ok(&self.buf[..cert_len])
    }
}

/// A fresh self-signed RCAC with exactly the given serial number, and with a
/// `FabricId` in its subject DN only if one is given. `(private key, TLV bytes)`.
///
/// For tests and fixtures: it reproduces the roots rs-matter's `RcacGenerator`
/// does not make — matter.js' `FabricId`-less one, and one with a serial number
/// that is not a canonical DER integer. This server's own roots come from
/// `identity::generate_usable_rcac`.
pub(crate) fn generate_rcac<C: Crypto>(
    crypto: &C,
    serial: &[u8],
    fabric_id: Option<u64>,
    validity: Validity,
) -> Result<(CanonPkcSecretKey, Vec<u8>), Error> {
    let rcac_id = crypto.rand()?.next_u64();

    let key = crypto.generate_secret_key()?;
    let mut pubkey = CanonPkcPublicKey::new();
    key.pub_key()?.write_canon(&mut pubkey)?;

    let mut buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
    let cert_len = CertGenerator::new(&mut buf).generate(
        crypto,
        CertType::Rcac,
        serial,
        validity,
        SubjectDN { node_id: None, fabric_id, cat_ids: &[], ca_id: Some(rcac_id) },
        // Self-signed: `generate` ignores the issuer DN for an RCAC.
        IssuerDN { ca_id: None, fabric_id: None, is_rcac: false },
        pubkey.reference(),
        None,
        &key,
    )?;

    let mut privkey = CanonPkcSecretKey::new();
    key.write_canon(&mut privkey)?;

    Ok((privkey, buf[..cert_len].to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_matter::cert::gen::VALID_FOREVER;
    use rs_matter::crypto::default_crypto;
    use rs_matter::dm::devices::test::DAC_PRIVKEY;
    use rs_matter::onboard::cac::RcacGenerator;
    use rs_matter::onboard::noc::NocGenerator as UpstreamNocGenerator;

    const FABRIC_ID: u64 = 0xABCDEF123456;
    const NODE_ID: u64 = 0x42;

    const DN_ROOT_CA_ID: u8 = 20;
    const DN_FABRIC_ID: u8 = 21;

    fn csr<C: Crypto>(crypto: &C) -> Vec<u8> {
        let mut buf = [0u8; 256];
        crypto.generate_secret_key().unwrap().csr(&mut buf).unwrap().to_vec()
    }

    /// A DN value from a cert's ISSUER list (context tag 3), by DN context tag;
    /// `None` when the RDN is absent. Raw TLV on purpose: the tests must observe
    /// the wire shape peers validate, not rs-matter's own view of it.
    fn issuer_rdn(cert: &[u8], dn_ctx: u8) -> Option<u64> {
        let issuer = TLVElement::new(cert).structure().unwrap().find_ctx(3).unwrap();
        let elem = issuer.list().unwrap().find_ctx(dn_ctx).unwrap();
        (!elem.is_empty()).then(|| elem.u64().unwrap())
    }

    /// Everything a cert says except its signature (context tag 11, the last
    /// element), which is randomised per signing.
    fn without_signature(cert: &[u8]) -> &[u8] {
        let signature = TLVElement::new(cert).structure().unwrap().find_ctx(11).unwrap();
        let len = signature.str().unwrap().len();
        // `0x30 0x0b <len>` before the bytes, the end-of-container after them.
        &cert[..cert.len() - len - 4]
    }

    #[test]
    fn a_fabric_id_less_rcac_omits_the_rdn_and_keeps_the_ca_id() {
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        let (_, rcac) = generate_rcac(&crypto, &[1], None, VALID_FOREVER).unwrap();

        let cert = CertRef::new(TLVElement::new(&rcac));
        assert_eq!(cert.get_fabric_id().unwrap_err().code(), ErrorCode::NoFabricId);
        assert!(cert.get_ca_id().is_ok());
    }

    /// The matter.js CA shape: a root whose subject DN has a RootCaId but no
    /// FabricId RDN. rs-matter's generator refuses it; ours mints NOCs whose
    /// issuer DN mirrors it.
    #[test]
    fn a_fabric_id_less_rcac_mints_a_noc_whose_issuer_dn_mirrors_it() {
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        let (rcac_priv, rcac) = generate_rcac(&crypto, &[1], None, VALID_FOREVER).unwrap();
        let rcac_id = CertRef::new(TLVElement::new(&rcac)).get_ca_id().unwrap();

        // Once this fails, rs-matter accepts the shape and this module may go.
        let mut buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
        assert!(UpstreamNocGenerator::create(rcac_priv.reference(), &rcac, &[], &mut buf).is_err());

        let mut gen = NocGenerator::create_with_fabric_id(
            rcac_priv.reference(),
            &rcac,
            FABRIC_ID,
            &mut buf,
        )
        .unwrap();
        let noc = gen.generate(&crypto, &csr(&crypto), NODE_ID, VALID_FOREVER).unwrap();

        // Subject DN: NodeId + FabricId as always.
        let cert = CertRef::new(TLVElement::new(noc));
        assert_eq!(cert.get_node_id().unwrap(), NODE_ID);
        assert_eq!(cert.get_fabric_id().unwrap(), FABRIC_ID);
        // Issuer DN: mirrors the root's subject — RootCaId, NO FabricId.
        assert_eq!(issuer_rdn(noc, DN_ROOT_CA_ID), Some(rcac_id));
        assert_eq!(issuer_rdn(noc, DN_FABRIC_ID), None);
    }

    /// For a root that carries the RDN, the certificate is rs-matter's own, byte
    /// for byte up to the signature.
    #[test]
    fn a_fabric_ful_rcac_mints_the_same_noc_as_rs_matter() {
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        let mut rcac_buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
        let mut rcac_gen = RcacGenerator::new(&mut rcac_buf);
        let (rcac_priv, rcac) = rcac_gen.generate(&crypto, FABRIC_ID, VALID_FOREVER).unwrap();
        let csr = csr(&crypto);

        let mut ours_buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
        let mut ours = NocGenerator::create_with_fabric_id(
            rcac_priv.reference(),
            rcac,
            FABRIC_ID,
            &mut ours_buf,
        )
        .unwrap();
        let ours = ours.generate(&crypto, &csr, NODE_ID, VALID_FOREVER).unwrap();

        let mut theirs_buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
        let mut theirs =
            UpstreamNocGenerator::create(rcac_priv.reference(), rcac, &[], &mut theirs_buf).unwrap();
        let theirs = theirs.generate(&crypto, &csr, NODE_ID, &[], VALID_FOREVER).unwrap();

        assert_eq!(issuer_rdn(ours, DN_FABRIC_ID), Some(FABRIC_ID));
        assert_eq!(without_signature(ours), without_signature(theirs));
    }

    #[test]
    fn a_fabric_id_that_disagrees_with_the_rcac_is_refused() {
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        let (rcac_priv, rcac) =
            generate_rcac(&crypto, &[1], Some(FABRIC_ID), VALID_FOREVER).unwrap();

        let mut buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
        assert!(NocGenerator::create_with_fabric_id(
            rcac_priv.reference(),
            &rcac,
            FABRIC_ID + 1,
            &mut buf,
        )
        .is_err());
    }
}
