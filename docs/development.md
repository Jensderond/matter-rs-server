# Development

This page is for working on matter-rs-server itself: how to run the tests, and
why some parts are the way they are.

The [design](superpowers/specs/) and the
[tests with real hardware](../spike/SPIKE-RESULTS.md) that preceded it are kept
for reference.

## Running the Tests

The tests need nothing but Rust:

```bash
cargo test --workspace
```

The virtual-device acceptance test is `#[ignore]`d and additionally gated on
`MRS_E2E=1`, since it needs `npx`, a LAN interface and multicast:

```bash
MRS_E2E=1 cargo test -p matter-rs-server --test e2e_virtual -- --ignored --nocapture
```

There are more of these, each for one function: `e2e_ble` (Bluetooth), `e2e_ota`
(firmware updates), `e2e_icd` (battery devices), and `e2e_network` (the network
map). On a system without IPv6, also set
`NODE_OPTIONS="--require $PWD/scripts/matterjs-without-ipv6.cjs"`.

`MRS_E2E_INTERFACE` overrides the interface it passes (default `en0`).
`scripts/e2e-virtual-device.md` is the manual runbook and the authoritative
gate.

## Certificates Signed by the Root

The controller signs node certificates with the root CA key directly and ships
an empty ICAC, rather than the RCAC → ICAC → NOC chain rs-matter defaults to.
This is spec-legal and explicitly supported upstream (`NocGenerator`'s
"RCAC-direct mode"), and it keeps the stored identity smaller.

The first finding of the hardware tests recorded this as "with an ICAC,
matter.js rejects `AddNOC` outright", and that framing was wrong twice over. The
real cause was rs-matter emitting a certificate's random serial number verbatim
as a DER INTEGER: half of all generated certificates got a _negative_ serial,
which any peer that re-encodes the TLV to DER — matter.js does — hashes
differently and rejects with "Signature verification failed". rs-matter fixed
that in 0.4.0, for the RCAC and the ICAC alike, so an ICAC chain is not a closed
door; RCAC-direct is just one fewer thing to get right.

A `server.json` from before this server worked around that bug has a 50% chance
of holding a non-canonical RCAC, and it is never reminted (that would discard
the CA key every commissioned node trusts), so startup logs a warning naming the
symptom instead. If you see it, the only fix is to delete `server.json` and
re-commission every node — a deliberate, destructive operator decision.

### Roots Without a FabricId

`crates/stack` uses the released `rs-matter`, unpatched. Migrated matter.js
fabrics need one thing it lacks: their root carries no FabricId RDN in its
subject, which rs-matter's `NocGenerator` refuses. `crates/stack/src/noc.rs`
mints certificates for them on rs-matter's public `CertGenerator`, mirroring the
root's actual subject in the issuer DN. As rs-matter's `Commissioner` takes no
other generator than its own, `ops/commissioner.rs` runs the commissioning steps
itself. Both can go once rs-matter accepts such a root.
