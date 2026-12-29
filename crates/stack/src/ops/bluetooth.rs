//! Commissioning when Bluetooth is available.
//!
//! The device is looked for over Bluetooth and on the IP network at the same time,
//! as in matter.js: a pairing code does not say where the device is. Whichever
//! gets a PASE session with it first wins. If that is Bluetooth, the device also has to be
//! given a network ([`super::network`]), and is then found again there, over mDNS.

use core::num::NonZeroU8;
use core::pin::pin;

use embassy_futures::select::{select, Either};
use embassy_time::{Duration, Instant, Timer};
use matter_rs_controller::stack_api::{
    CommissionFailure, CommissionRequest, NetworkCredentials, StackError, StackErrorKind,
};
use rs_matter::crypto::Crypto;
use rs_matter::error::ErrorCode;
use rs_matter::transport::exchange::Exchange;
use rs_matter::transport::network::mdns::CommissionableFilter;
use rs_matter::transport::network::Address;

use crate::ble::{within, Ble, Connection, Peripheral, Radio};
use crate::ctx::{map_err, map_err_established, StackCtx, COMMISSION_TIMEOUT_SECS};
use crate::noc::NocGenerator;
use crate::ops::commission::{find_on_network, first_reachable, over_session, pase_failed, Commissioned};
use crate::ops::commissioner::{self, arm_fail_safe, PaseSession, FAIL_SAFE_SECS};
use crate::ops::network::{self, Interface, Join};
use crate::ops::addr_to_string;

/// How long to look for the device if the client does not say, as in matter.js.
const SEARCH: Duration = Duration::from_secs(180);

/// How much longer to look once a device was found but could not be used. Another
/// one that also matches has most likely been heard by then.
const SEARCH_ON: Duration = Duration::from_secs(15);

/// How long to wait for the other way to the device once one has failed with it.
const OTHER_WAY: Duration = Duration::from_secs(30);

/// How long if one cannot be tried at all: what the network alone gets as well.
const ONLY_WAY: Duration = Duration::from_secs(90);

/// Attempts at one device over Bluetooth; radio links fail for no reason.
const ATTEMPTS: usize = 2;

/// Why one of the two ways did not lead to the device.
struct Miss {
    kind: MissKind,
    error: StackError,
}

/// Ordered by how much it says when both ways fail.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MissKind {
    NotFound,
    /// There is no Bluetooth, for example.
    CannotSearch,
    Failed,
}

impl Miss {
    /// How much longer the other way may take.
    fn patience(&self) -> Duration {
        match self.kind {
            // As long as it wants, which is less than this.
            MissKind::NotFound => Duration::from_secs(3600),
            MissKind::CannotSearch => ONLY_WAY,
            MissKind::Failed => OTHER_WAY,
        }
    }
}

pub(super) async fn commission<C: Crypto>(
    ctx: &StackCtx<C>,
    ble: &Ble,
    credentials: &NetworkCredentials,
    (passcode, filter): (u32, &CommissionableFilter),
    req: &CommissionRequest,
    noc_generator: &mut NocGenerator<'_>,
) -> Result<Commissioned, StackError> {
    let node_id = req.node_id;
    let search = req.discovery_timeout.map_or(SEARCH, |t| Duration::from_millis(t.as_millis() as u64));
    ble.with_radio(async |radio: &Radio<'_>| {
        let network = async { on_network(ctx, filter, passcode, search).await.map(Either::First) };
        let bluetooth = async { over_bluetooth(ctx, radio, filter, passcode, search).await.map(Either::Second) };
        match race(network, bluetooth).await? {
            Either::First(reached) => {
                over_session(ctx, reached, noc_generator, node_id).await
            }
            Either::Second((connection, pase)) => {
                set_up(ctx, connection, pase, credentials, noc_generator, node_id).await
            }
        }
    })
    .await
}

/// The first of the two to succeed. One that fails gives the other a chance.
async fn race<T>(
    network: impl core::future::Future<Output = Result<T, Miss>>,
    bluetooth: impl core::future::Future<Output = Result<T, Miss>>,
) -> Result<T, StackError> {
    let mut network = pin!(network);
    let mut bluetooth = pin!(bluetooth);
    let (first, other) = match select(network.as_mut(), bluetooth.as_mut()).await {
        Either::First(Ok(won)) | Either::Second(Ok(won)) => return Ok(won),
        Either::First(Err(miss)) => {
            let patience = miss.patience();
            (miss, within(patience, bluetooth).await)
        }
        Either::Second(Err(miss)) => {
            tracing::info!("no luck over Bluetooth: {}", miss.error.message);
            let patience = miss.patience();
            (miss, within(patience, network).await)
        }
    };
    match other {
        Some(Ok(won)) => Ok(won),
        Some(Err(second)) if second.kind > first.kind => Err(second.error),
        _ => Err(first.error),
    }
}

/// Find the device on the IP network and set up a PASE session with it.
async fn on_network<C: Crypto>(
    ctx: &StackCtx<C>,
    filter: &CommissionableFilter,
    passcode: u32,
    search: Duration,
) -> Result<(PaseSession, Address), Miss> {
    let addrs = find_on_network(ctx, filter, search).await.map_err(|error| Miss {
        kind: if error.kind == StackErrorKind::NodeUnreachable {
            MissKind::NotFound
        } else {
            MissKind::CannotSearch
        },
        error,
    })?;

    let budget = Duration::from_secs(COMMISSION_TIMEOUT_SECS);
    let reached = first_reachable(&addrs, |addr| PaseSession::establish(ctx, addr, passcode));
    let error = match within(budget, reached).await {
        Some(Ok(reached)) => return Ok(reached),
        Some(Err(e)) => pase_failed(e),
        None => timed_out("the PASE session"),
    };
    Err(Miss { kind: MissKind::Failed, error })
}

/// Find the device over Bluetooth and set up a PASE session with it.
async fn over_bluetooth<C: Crypto>(
    ctx: &StackCtx<C>,
    radio: &Radio<'_>,
    filter: &CommissionableFilter,
    passcode: u32,
    search: Duration,
) -> Result<(Connection, PaseSession), Miss> {
    let mut deadline = Instant::now() + search;
    let mut tried: Vec<String> = Vec::new();
    let mut given_up: Vec<String> = Vec::new();
    let mut last = None;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let device = match within(left, radio.find(filter, &given_up)).await {
            Some(Ok(device)) => device,
            Some(Err(reason)) => {
                let error = StackError::new(StackErrorKind::NodeUnreachable, reason);
                return Err(last.unwrap_or(Miss { kind: MissKind::CannotSearch, error }));
            }
            None => {
                let error = StackError::new(
                    StackErrorKind::NodeUnreachable,
                    "no matching device was found over Bluetooth or on the network",
                )
                .with_reason(CommissionFailure::NotDiscovered);
                return Err(last.unwrap_or(Miss { kind: MissKind::NotFound, error }));
            }
        };

        tracing::info!("found a commissionable device over Bluetooth at {}", device.name);
        let (error, is_final) = match reach(ctx, radio, &device, passcode).await {
            Ok(reached) => return Ok(reached),
            Err(failed) => failed,
        };
        tracing::warn!("cannot pair with {} over Bluetooth: {}", device.name, error.message);
        last = Some(Miss { kind: MissKind::Failed, error });
        deadline = deadline.min(Instant::now() + SEARCH_ON);
        tried.push(device.name.clone());
        if is_final || tried.iter().filter(|name| **name == device.name).count() >= ATTEMPTS {
            given_up.push(device.name);
        }
        // Give it a moment to start advertising again.
        Timer::after(Duration::from_secs(1)).await;
    }
}

/// Connect to `device` and run PASE. The flag in the error says that another
/// attempt would end the same way.
async fn reach<C: Crypto>(
    ctx: &StackCtx<C>,
    radio: &Radio<'_>,
    device: &Peripheral,
    passcode: u32,
) -> Result<(Connection, PaseSession), (StackError, bool)> {
    let failed = |message: String| (StackError::new(StackErrorKind::Sdk, message), false);
    let mut connection = radio.connect(device).await.map_err(failed)?;
    let pase = PaseSession::establish(ctx, connection.addr, passcode);
    match select(within(Duration::from_secs(COMMISSION_TIMEOUT_SECS), pase), connection.ended()).await {
        Either::First(Some(Ok(pase))) => Ok((connection, pase)),
        // `Invalid` is what rs-matter makes of a wrong passcode, see `pase_failed`.
        Either::First(Some(Err(e))) => {
            let wrong_passcode = e.code() == ErrorCode::Invalid;
            Err((pase_failed(e), wrong_passcode))
        }
        Either::First(None) => Err((timed_out("the PASE session"), false)),
        Either::Second(reason) => Err(failed(reason)),
    }
}

/// Everything after PASE over Bluetooth.
async fn set_up<C: Crypto>(
    ctx: &StackCtx<C>,
    mut connection: Connection,
    pase: PaseSession,
    credentials: &NetworkCredentials,
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<Commissioned, StackError> {
    let result = async {
        let budget = Duration::from_secs(COMMISSION_TIMEOUT_SECS);
        let configured = configure(ctx, &pase, credentials, noc_generator, node_id);
        let (network, device_fabric_index) =
            match select(within(budget, configured), connection.ended()).await {
                Either::First(Some(result)) => result?,
                Either::First(None) => return Err(timed_out("commissioning")),
                Either::Second(reason) => return Err(StackError::new(StackErrorKind::Sdk, reason)),
            };
        if let Some(network) = &network {
            network::join(ctx, &pase, &mut connection, network).await?;
        }
        let addr = appear(ctx, node_id).await?;
        Ok(Commissioned { device_fabric_index, addr })
    }
    .await;

    if result.is_err() {
        // Roll back, so that the next attempt need not wait for the fail-safe. Best
        // effort: there may be no Bluetooth connection any more.
        let disarm = within(Duration::from_secs(5), arm_fail_safe(ctx, &pase, 0));
        select(disarm, connection.ended()).await;
    }
    result
}

/// Put the device on our fabric, and pick the network it is to join, if any.
async fn configure<'a, C: Crypto>(
    ctx: &StackCtx<C>,
    pase: &PaseSession,
    credentials: &'a NetworkCredentials,
    noc_generator: &mut NocGenerator<'_>,
    node_id: u64,
) -> Result<(Option<Join<'a>>, NonZeroU8), StackError> {
    let interface = Interface::read(ctx, pase).await.map_err(map_err_established)?;
    let network = match &interface {
        Some(interface) => interface.choose(credentials)?,
        None => None,
    };
    let fabric_index = async {
        arm_fail_safe(ctx, pase, FAIL_SAFE_SECS).await?;
        if let Some(interface) = &interface {
            interface.set_regulatory_config(ctx, pase).await?;
        }
        commissioner::add_to_fabric(ctx, pase, noc_generator, node_id).await
    }
    .await
    .map_err(map_err_established)?;
    Ok((network, fabric_index))
}

/// Wait for the device on its new network, and complete commissioning there.
async fn appear<C: Crypto>(ctx: &StackCtx<C>, node_id: u64) -> Result<Address, StackError> {
    let mut last = map_err(ErrorCode::NotFound.into());
    let attempts = async {
        loop {
            match Exchange::resolve_operational_addrs(ctx.matter, ctx.fab_idx, node_id).await {
                Ok(addrs) => {
                    for &addr in &addrs {
                        match commissioner::complete_via_case(ctx, addr, node_id).await {
                            Ok(()) => return Ok(addr),
                            // The device says no, such as that its fail-safe expired.
                            Err(e) if e.code() == ErrorCode::Failure => {
                                return Err(StackError::new(
                                    StackErrorKind::Sdk,
                                    "the device refused to complete commissioning",
                                ))
                            }
                            Err(e) => {
                                tracing::info!("cannot complete commissioning at {}: Error::{e}", addr_to_string(&addr));
                                last = map_err(e);
                            }
                        }
                    }
                }
                Err(e) => tracing::debug!("node {node_id} is not on the network yet: Error::{e}"),
            }
            Timer::after(Duration::from_secs(1)).await;
        }
    };
    match within(Duration::from_secs(network::APPEAR_SECS.into()), attempts).await {
        Some(result) => result,
        None => Err(StackError::new(
            StackErrorKind::Timeout,
            format!(
                "the device was set up over Bluetooth, but could not be reached on the network \
                 within {}s: {}",
                network::APPEAR_SECS, last.message
            ),
        )),
    }
}

fn timed_out(what: &str) -> StackError {
    let message = format!("{what} timed out after {COMMISSION_TIMEOUT_SECS}s");
    StackError::new(StackErrorKind::Timeout, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use embassy_futures::block_on;

    fn miss(kind: MissKind, message: &str) -> Miss {
        Miss { kind, error: StackError::new(StackErrorKind::Sdk, message) }
    }

    fn run(network: Result<&str, Miss>, bluetooth: Result<&str, Miss>) -> Result<String, String> {
        block_on(race(async { network }, async { bluetooth })).map(String::from).map_err(|e| e.message)
    }

    #[test]
    fn either_way_will_do() {
        assert_eq!(run(Err(miss(MissKind::Failed, "n")), Ok("bluetooth")), Ok("bluetooth".into()));
        assert_eq!(run(Ok("network"), Err(miss(MissKind::CannotSearch, "b"))), Ok("network".into()));
    }

    #[test]
    fn the_error_that_says_most_is_reported() {
        use MissKind::*;
        for (network, bluetooth, reported) in [
            (NotFound, Failed, "bluetooth"),
            (NotFound, CannotSearch, "bluetooth"),
            (Failed, CannotSearch, "network"),
            (Failed, NotFound, "network"),
        ] {
            let result = run(Err(miss(network, "network")), Err(miss(bluetooth, "bluetooth")));
            assert_eq!(result, Err(reported.into()));
        }
    }
}
