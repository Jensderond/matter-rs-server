//! The network side of battery devices that sleep: receiving their Check-Ins, and
//! holding requests until they are awake. What is known about them, and why, is in
//! [`matter_rs_controller::icd`].

use std::rc::Rc;

use embassy_futures::select::{select, Either};
use embassy_time::{Duration, Timer};
use matter_rs_controller::commands::icd::asleep_message;
use matter_rs_controller::icd::CheckInRefused;
use matter_rs_controller::stack_api::{StackError, StackErrorKind};
use rs_matter::crypto::{CanonAeadKeyRef, Crypto};
use rs_matter::error::Error;
use rs_matter::sc::checkin::CheckIn;
use rs_matter::sc::AsyncScHandler;
use rs_matter::transport::exchange::Exchange;
use rs_matter::transport::session::SessionMode;

use crate::ctx::StackCtx;
use crate::runtime::StackRequest;

/// A Check-In is 33 bytes plus the application data, of which the specification
/// defines two. Room for more, but not for anything somebody cares to send.
const MAX_CHECK_IN_LEN: usize = 128;

/// Takes the Check-Ins that arrive over the unsecured session, from anyone on the
/// network. Only what one of our keys opens has any effect.
pub(crate) struct CheckInHandler<C: Crypto>(pub Rc<StackCtx<C>>);

impl<C: Crypto> AsyncScHandler for CheckInHandler<C> {
    async fn check_in(&self, exchange: Exchange<'_>) -> Result<(), Error> {
        let ctx = &self.0;
        let payload = exchange.rx()?.payload().to_vec();
        // Nothing is answered, so its slot is free for the next one.
        drop(exchange);

        match ctx.icd.check_in(|key| open(&ctx.crypto, key, &payload)) {
            Ok(node_id) => {
                tracing::info!("node {node_id}: checked in");
                // It may have lost the session along with its subscription, and says
                // nothing to a message in a session that it does not know. Finding that
                // out takes longer than it is awake.
                ctx.matter.with_state(|s| {
                    s.sessions.expire_where(|s| {
                        matches!(s.get_session_mode(), SessionMode::Case { .. })
                            && s.get_local_fabric_idx() == ctx.fab_idx.get()
                            && s.get_peer_node_id() == Some(node_id)
                    })
                });
            }
            // A device sends one to every address it has for us, so this is common.
            Err(CheckInRefused::Replayed(node_id)) => {
                tracing::debug!("node {node_id}: ignoring a Check-In that is not new")
            }
            // Not an error: a device that we unregistered from without telling it.
            Err(CheckInRefused::Unknown) => {
                tracing::debug!("ignoring a Check-In from a device that we are not registered with")
            }
        }
        Ok(())
    }
}

/// The counter and the active mode threshold in a Check-In, if `key` is its key.
fn open<C: Crypto>(crypto: &C, key: &[u8], payload: &[u8]) -> Option<(u32, Option<u16>)> {
    if payload.len() > MAX_CHECK_IN_LEN {
        return None;
    }
    let key = CanonAeadKeyRef::try_new(key).ok()?;
    // Decrypted in place, and this may be tried with more than one key.
    let mut payload = payload.to_vec();
    let check_in = CheckIn::new(key).parse(crypto, &mut payload).ok()?;
    let threshold = check_in.app_data.first_chunk().map(|bytes| u16::from_le_bytes(*bytes));
    Some((check_in.counter, threshold))
}

/// Wait for a sleeping device before `req` is sent to it, as matter.js does: until
/// then it would only be retransmitted to a radio that is off. Answers the request
/// itself, and returns `None`, if the device does not wake up in time.
///
/// Not for `RemoveDeviceFabric`: `remove_node` must not take as long as the device
/// sleeps.
pub(crate) async fn hold<C: Crypto>(ctx: &StackCtx<C>, req: StackRequest) -> Option<StackRequest> {
    let node_id = match &req {
        StackRequest::Read { node_id, .. }
        | StackRequest::Invoke { node_id, .. }
        | StackRequest::Interview { node_id, .. }
        | StackRequest::OpenWindow { node_id, .. }
        | StackRequest::DeviceFabrics { node_id, .. } => *node_id,
        StackRequest::ReadReport { req, .. } => req.node_id,
        StackRequest::Write { req, .. } => req.node_id,
        StackRequest::InvokeBatch { req, .. } => req.node_id,
        _ => return Some(req),
    };
    if ctx.icd.awake(node_id) {
        return Some(req);
    }

    let limit = ctx.icd.wakes_within(node_id);
    tracing::info!("node {node_id} is asleep, holding a request for up to {}s", limit.as_secs());
    let timer = Timer::after(Duration::from_secs(limit.as_secs()));
    if let Either::First(()) = select(ctx.icd.until_awake(node_id), timer).await {
        return Some(req);
    }
    let e = StackError::new(StackErrorKind::Timeout, asleep_message(node_id, limit));
    match req {
        StackRequest::Read { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::ReadReport { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::InvokeBatch { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::Write { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::Invoke { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::Interview { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::OpenWindow { reply, .. } => drop(reply.send(Err(e))),
        StackRequest::DeviceFabrics { reply, .. } => drop(reply.send(Err(e))),
        _ => {}
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_matter::crypto::default_crypto;
    use rs_matter::dm::devices::test::DAC_PRIVKEY;

    const KEY: [u8; 16] = [7; 16];

    fn sealed(counter: u32, app_data: &[u8]) -> Vec<u8> {
        let mut buf = [0; 256];
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        CheckIn::new(CanonAeadKeyRef::new(&KEY)).generate(&crypto, counter, app_data, &mut buf).unwrap().to_vec()
    }

    #[test]
    fn only_the_right_key_opens_an_intact_check_in() {
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        let payload = sealed(0x0102_0304, &5000u16.to_le_bytes());
        assert_eq!(open(&crypto, &KEY, &payload), Some((0x0102_0304, Some(5000))));
        assert_eq!(open(&crypto, &[8; 16], &payload), None);
        assert_eq!(open(&crypto, &[7; 15], &payload), None, "no key at all");
        for i in 0..payload.len() {
            let mut forged = payload.clone();
            forged[i] ^= 1;
            assert_eq!(open(&crypto, &KEY, &forged), None, "byte {i}");
            assert_eq!(open(&crypto, &KEY, &payload[..i]), None, "cut off at {i}");
        }
        assert_eq!(open(&crypto, &KEY, &sealed(1, &[])), Some((1, None)), "no application data");
        assert_eq!(open(&crypto, &KEY, &sealed(1, &[0; 200])), None, "too long");
    }

    /// Made by matter.js 0.18.2, so that this is not rs-matter agreeing with itself.
    #[test]
    fn a_check_in_of_matter_js_opens() {
        let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
        // `CheckInMessage.encodeIcd(crypto, KEY, 1000, 5000)`
        let payload = [
            0xbb, 0x29, 0x58, 0x74, 0xae, 0x48, 0x74, 0x83, 0x0f, 0xe6, 0x90, 0xb9, 0x97, 0x40, 0x61, 0xfd,
            0xcc, 0x55, 0x42, 0xea, 0x9a, 0x48, 0x0a, 0x54, 0xa9, 0x43, 0x33, 0xc2, 0xb5, 0xf1, 0x62, 0xdf,
            0xfd, 0x1f, 0x3c,
        ];
        assert_eq!(open(&crypto, &KEY, &payload), Some((1000, Some(5000))));
    }
}
