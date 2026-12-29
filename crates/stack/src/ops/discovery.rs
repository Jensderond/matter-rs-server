//! Commissionable-device discovery (`discover` / `discover_commissionable_nodes`),
//! plus the bounded single-browse primitive the commissioning flow shares.
//!
//! rs-matter's `Transport::browse` listens for a whole window and then reports
//! the *instance ids* of what it heard; the address of each takes a resolve of
//! its own. Finding devices therefore means browsing in short windows until there
//! is something new, and resolving that.

use core::pin::pin;

use embassy_futures::select::{select, Either};
use embassy_time::{Duration, Instant, Timer};
use matter_rs_controller::stack_api::{CommissionableTxt, DiscoveredDevice, StackError, StackErrorKind};
use rs_matter::crypto::Crypto;
use rs_matter::error::{Error, ErrorCode};
use rs_matter::transport::network::mdns::{
    CommissionableFilter, MdnsBrowseMatch, MdnsBrowseQuery,
};
use rs_matter::transport::network::Address;

use crate::ctx::{map_err, StackCtx};
use crate::ops::addr_to_string;

/// Hard cap on one sweep. It dates from an rs-matter whose browse could not
/// exclude more devices than this; the current one has no such limit.
const MAX_SWEEP: usize = 6;

/// How long one browse listens before what it heard is looked at.
///
/// rs-matter reports nothing earlier, so this is also the least a discovery
/// takes. It has to exceed a second: a responder must not multicast a record
/// again within one (RFC 6762 §6), so it ignores a resolve that comes sooner
/// after the answer to the browse. The rest is for that answer to arrive.
const BROWSE_WINDOW: Duration = Duration::from_millis(1500);

/// How long to wait for one resolve.
///
/// Shorter than rs-matter's own 5s, as it asks only once: when somebody else's
/// query made the device answer just before ours, it ignores ours too, and the
/// next window has to ask again. Includes waiting for the single resolve slot,
/// which the lookup of a node that is offline holds for 5s.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn browse<C: Crypto>(
    ctx: &StackCtx<C>,
    timeout_ms: u32,
) -> Result<Vec<DiscoveredDevice>, StackError> {
    // Only devices actually in commissioning mode (`_CM` subtype); every other
    // field wildcard, since this is an enumeration and not a search.
    let filter = CommissionableFilter { commissioning_mode_only: true, ..Default::default() };

    // `timeout_ms` bounds the whole sweep, not each browse in it. Deriving every
    // per-call budget from what is left of this deadline is what enforces that:
    // `browse_new` is hard-bounded by the value it is given, so N iterations can
    // never together outlast the deadline. Without it, `timeout_ms` applied
    // per-iteration and a 3s request could take 21s over six slow devices.
    let deadline = deadline_after(Instant::now(), Duration::from_millis(u64::from(timeout_ms)));

    let mut sweep = Sweep::default();
    loop {
        if sweep.is_full() {
            // Say so, because someone setting up seven devices otherwise sees
            // six with no hint that the list was cut.
            tracing::info!(
                "commissionable browse stopped at {MAX_SWEEP} devices; any further devices are \
                 not reported"
            );
            break;
        }

        let remaining = remaining_budget(deadline, Instant::now());
        if remaining.as_ticks() == 0 {
            tracing::debug!(
                "commissionable browse spent its {timeout_ms}ms budget after {} device(s)",
                sweep.len()
            );
            break;
        }

        // Pushed whatever the outcome: a browse that ran out of time in the middle
        // of resolving still found the devices before that.
        let mut found = Vec::new();
        let result = browse_new(
            ctx,
            &filter,
            sweep.exclude(),
            MAX_SWEEP - sweep.len(),
            remaining,
            &mut found,
        )
        .await;
        for (addrs, instance) in found {
            // Never empty, see `browse_until_found`.
            sweep.push(addrs.iter().map(addr_to_string).collect(), instance, ctx.adverts.get(instance));
        }

        if let Err(e) = result {
            // Degrade rather than fail: the devices already found are useful,
            // and the common terminator is the browse simply timing out with
            // nothing new to report.
            report_sweep_end(&e, sweep.len());
            break;
        }
    }

    Ok(sweep.into_devices())
}

/// The addresses, best first and never empty, and instance id of the first device
/// matching `filter`, or `NodeUnreachable` when none turned up within `budget`.
pub(crate) async fn browse_one<C: Crypto>(
    ctx: &StackCtx<C>,
    filter: &CommissionableFilter,
    budget: Duration,
) -> Result<(Vec<Address>, u64), StackError> {
    let mut found = Vec::new();
    browse_new(ctx, filter, &[], 1, budget, &mut found).await?;
    // `Ok` means at least one was found.
    found.pop().ok_or_else(|| map_err(ErrorCode::NotFound.into()))
}

/// Browse until a device not in `exclude` turns up, and append its addresses and
/// instance id to `found` — along with those of any others heard at the same
/// time, up to `limit`.
///
/// The outer bound is not redundant with the deadline [`browse_until_found`]
/// keeps: acquiring the single browse rendezvous slot is a bare, *untimed* wait
/// inside `Transport::browse`. A `commission` sitting in its 30s browse can
/// therefore park a concurrent `discover` for as long as one of its windows, and
/// without the bound this would be the one transport operation in the crate with
/// no upper bound at all (`ctx.rs`, `with_timeout`).
async fn browse_new<C: Crypto>(
    ctx: &StackCtx<C>,
    filter: &CommissionableFilter,
    exclude: &[u64],
    limit: usize,
    budget: Duration,
    found: &mut Vec<(Vec<Address>, u64)>,
) -> Result<(), StackError> {
    // The outer timer is derived from the same `ms` as the inner budget rather than
    // from `budget` directly, so the two are always comparable.
    let ms = budget_ms(budget);
    let inner = Duration::from_millis(u64::from(inner_budget_ms(ms)));
    let fut = pin!(browse_until_found(ctx, filter, exclude, limit, inner, found));
    let timer = pin!(Timer::after(Duration::from_millis(u64::from(ms))));

    match select(fut, timer).await {
        Either::First(r) => r.map_err(map_err),
        Either::Second(()) => Err(StackError::new(
            StackErrorKind::Timeout,
            format!(
                "mDNS browse timed out after {ms}ms without getting a turn (another discovery, \
                 commissioning or node lookup was holding the mDNS slot)"
            ),
        )),
    }
}

/// The loop behind [`browse_new`]; `NotFound` once `budget` is spent.
async fn browse_until_found<C: Crypto>(
    ctx: &StackCtx<C>,
    filter: &CommissionableFilter,
    exclude: &[u64],
    limit: usize,
    budget: Duration,
    found: &mut Vec<(Vec<Address>, u64)>,
) -> Result<(), Error> {
    let transport = ctx.matter.transport();
    let query = MdnsBrowseQuery::Commissionable(filter.clone());
    let deadline = deadline_after(Instant::now(), budget);

    loop {
        let window = remaining_budget(deadline, Instant::now()).min(BROWSE_WINDOW);
        if window.as_millis() == 0 {
            return Err(ErrorCode::NotFound.into());
        }

        let mut ids = Vec::new();
        transport
            .browse(&query, window.as_millis() as u32, |m| {
                if let MdnsBrowseMatch::Commissionable { id } = m {
                    if !exclude.contains(&id) {
                        ids.push(id);
                    }
                }
            })
            .await?;

        for id in ids {
            // One that does not resolve must not hide the others; the next window
            // finds it again.
            let timeout = remaining_budget(deadline, Instant::now()).min(RESOLVE_TIMEOUT);
            let resolve = pin!(transport.resolve_commissionable_addrs(id));
            match select(resolve, Timer::after(timeout)).await {
                Either::First(Ok(addrs)) if !addrs.is_empty() => found.push((addrs.to_vec(), id)),
                Either::First(Ok(_)) => {
                    tracing::debug!("commissionable {id:016X} resolved without an address");
                }
                Either::First(Err(e)) => {
                    tracing::debug!("commissionable {id:016X} did not resolve: Error::{e}");
                }
                Either::Second(()) => {
                    tracing::debug!("commissionable {id:016X} did not resolve in time");
                }
            }
            if found.len() >= limit {
                break;
            }
        }

        if !found.is_empty() {
            return Ok(());
        }
    }
}

/// Margin, in ms, by which the inner browse's budget is cut short of the outer
/// timer's. Large enough that ordinary slot acquisition (a single `Signal` poll)
/// never eats it, small enough to be invisible in a 30s browse.
const SLOT_MARGIN_MS: u32 = 100;

/// The budget to hand [`browse_until_found`], given the caller's.
///
/// It must be *strictly shorter* than the outer timer's. With equal budgets the
/// outer timer can fire first, and then an ordinary "nothing is advertising" comes
/// back to the client as `NodeNotResolving` with "another discovery or
/// commissioning was holding the browse slot". Which is how a first e2e run against a wedged virtual device
/// reported a contended slot on an otherwise idle stack.
///
/// Shaving the margin off makes the inner call win whenever it did get the slot
/// promptly, so `NotFound` (correctly `NodeUnreachable`) is what a client sees for
/// an empty network, and the contention message means contention. The floor at
/// half the budget keeps a deliberately short browse from collapsing to nothing.
///
/// `ms == 0` is the one input with no strictly-shorter answer, which is why
/// [`budget_ms`] never produces it.
fn inner_budget_ms(ms: u32) -> u32 {
    ms.saturating_sub(SLOT_MARGIN_MS).max(ms / 2)
}

/// A browse budget in whole milliseconds, at least 1.
///
/// The floor is what keeps `inner_budget_ms(0) == 0` — the one case where the inner
/// budget is not strictly shorter than the outer timer, making a zero budget a coin
/// flip between `NotFound` and the contention message — off the boot path. It is
/// reachable: `browse` only checks that the remaining budget is a non-zero number of
/// *ticks*, so a sub-millisecond remainder does get here. Rounding it up overruns
/// the sweep deadline by under a millisecond, once, after which the loop terminates
/// on the next `remaining_budget`.
fn budget_ms(budget: Duration) -> u32 {
    u32::try_from(budget.as_millis()).unwrap_or(u32::MAX).max(1)
}

/// Log the error that ended a sweep.
///
/// The empty case is the one that needs saying: the caller is about to be handed
/// "no commissionable devices found", and this line is the only way to tell that
/// apart from discovery being broken — no mDNS responder running,
/// `ResourceExhausted`, an interface fault. `NotFound` is *also* what a genuinely
/// empty network produces (it is the browse timeout), so it cannot be classified
/// further from here and gets `info` rather than `warn`; every other code means
/// something is actually wrong and gets `warn`.
fn report_sweep_end(e: &StackError, found: usize) {
    if found > 0 {
        tracing::debug!("commissionable browse ended after {found} device(s): {}", e.message);
    } else if e.kind == StackErrorKind::NodeUnreachable {
        // What `map_err` makes of `ErrorCode::NotFound`.
        tracing::info!("commissionable browse found nothing: {}", e.message);
    } else {
        tracing::warn!(
            "commissionable browse failed and is reporting an empty list: {}",
            e.message
        );
    }
}

/// `now + total`, saturating. Cannot overflow at any `u32` millisecond budget
/// (~49 days); saturating rather than unwrapping so it stays a total function.
fn deadline_after(now: Instant, total: Duration) -> Instant {
    now.checked_add(total).unwrap_or(Instant::MAX)
}

/// What is left of the sweep budget, `0` once the deadline has passed.
fn remaining_budget(deadline: Instant, now: Instant) -> Duration {
    deadline.saturating_duration_since(now)
}

/// The accumulation half of [`browse`], separated from the await so the
/// exclude-list feedback and the cap are testable without a network.
#[derive(Debug, Default)]
struct Sweep {
    out: Vec<DiscoveredDevice>,
    exclude: Vec<u64>,
}

impl Sweep {
    fn push(&mut self, addresses: Vec<String>, instance: u64, txt: Option<CommissionableTxt>) {
        // Upper-case hex, 16 digits: Node's `instance_name` shape.
        self.out.push(DiscoveredDevice {
            instance_name: format!("{instance:016X}"),
            addresses,
            txt,
        });
        self.exclude.push(instance);
    }

    fn exclude(&self) -> &[u64] {
        &self.exclude
    }

    fn is_full(&self) -> bool {
        self.exclude.len() >= MAX_SWEEP
    }

    fn len(&self) -> usize {
        self.out.len()
    }

    fn into_devices(self) -> Vec<DiscoveredDevice> {
        self.out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every found instance must be fed back as an exclusion, otherwise the very
    /// next browse returns the same device and the sweep never advances.
    #[test]
    fn each_result_is_excluded_from_the_next_query() {
        let mut s = Sweep::default();
        assert!(s.exclude().is_empty(), "the first query excludes nothing");
        s.push(vec!["192.168.1.50:5540".into()], 0x1122_3344_5566_7788, None);
        assert_eq!(s.exclude(), [0x1122_3344_5566_7788]);
        s.push(vec!["192.168.1.51:5540".into()], 1, None);
        assert_eq!(s.exclude(), [0x1122_3344_5566_7788, 1]);
    }

    #[test]
    fn instance_name_is_16_upper_hex_digits() {
        let mut s = Sweep::default();
        s.push(vec!["192.168.1.50:5540".into()], 0xabcd, None);
        s.push(vec!["[fe80::1%2]:5540".into()], u64::MAX, None);
        let names: Vec<String> = s.into_devices().into_iter().map(|d| d.instance_name).collect();
        assert_eq!(names, ["000000000000ABCD", "FFFFFFFFFFFFFFFF"]);
    }

    #[test]
    fn the_sweep_stops_at_the_exclude_list_capacity() {
        let mut s = Sweep::default();
        for i in 0..MAX_SWEEP {
            assert!(!s.is_full(), "room for device {i}");
            s.push(vec!["192.168.1.50:5540".into()], i as u64, None);
        }
        assert!(s.is_full());
        assert_eq!(s.len(), MAX_SWEEP);
    }

    #[test]
    fn an_empty_network_yields_an_empty_list_not_an_error() {
        let s = Sweep::default();
        assert_eq!(s.len(), 0);
        assert!(s.into_devices().is_empty());
    }

    /// The inner budget must be strictly shorter than the outer timer's, or the
    /// outer one always wins the race and an empty network is reported as slot
    /// contention (the Task 19 e2e's first failure mode).
    #[test]
    fn the_inner_browse_budget_always_expires_before_the_outer_timer() {
        for ms in [1u32, 2, 100, 200, 3_000, 30_000, u32::MAX] {
            let inner = inner_budget_ms(ms);
            assert!(inner < ms, "inner {inner} must beat outer {ms}");
        }
        // …while still leaving most of a normal browse to the browse itself.
        assert_eq!(inner_budget_ms(30_000), 29_900);
        assert_eq!(inner_budget_ms(3_000), 2_900);
        // A deliberately short browse keeps half rather than collapsing to zero.
        assert_eq!(inner_budget_ms(100), 50);
        assert_eq!(inner_budget_ms(2), 1);
        // 1ms in, 0ms out: an immediate `NotFound`, the right answer for a budget
        // already gone.
        assert_eq!(inner_budget_ms(1), 0);
        // The single input with no strictly-shorter answer, which is exactly what
        // `budget_ms` exists to keep off the boot path.
        assert_eq!(inner_budget_ms(0), 0);
        for sub_ms in [Duration::from_ticks(1), Duration::from_micros(500), Duration::MIN] {
            assert_eq!(budget_ms(sub_ms), 1, "a sub-millisecond budget must not floor to 0");
        }
        assert_eq!(budget_ms(Duration::from_millis(30_000)), 30_000);
        // The invariant the two functions only hold together: whatever a caller's
        // `Duration` is, the inner budget ends up strictly shorter than the outer.
        let floored = budget_ms(Duration::from_ticks(1));
        assert!(inner_budget_ms(floored) < floored);
    }

    /// The whole point of the budget arithmetic: successive browses share one
    /// deadline, so the sweep cannot outlast the caller's request.
    #[test]
    fn per_call_budgets_are_carved_out_of_one_deadline() {
        let start = Instant::from_ticks(0);
        let deadline = deadline_after(start, Duration::from_millis(3_000));

        // Nothing spent yet: the first browse may use the whole budget.
        assert_eq!(remaining_budget(deadline, start).as_millis(), 3_000);
        // Two slow devices later, the third browse gets only what is left —
        // rather than a fresh 3s each, which is how a 3s request became 21s.
        let after_two = start + Duration::from_millis(2_500);
        assert_eq!(remaining_budget(deadline, after_two).as_millis(), 500);
    }

    /// Zero is the loop's termination signal, so an expired or exactly-met
    /// deadline must produce it and never wrap into a huge budget.
    #[test]
    fn an_expired_deadline_leaves_no_budget() {
        let start = Instant::from_ticks(0);
        let deadline = deadline_after(start, Duration::from_millis(1_000));
        assert_eq!(remaining_budget(deadline, deadline).as_ticks(), 0);
        assert_eq!(
            remaining_budget(deadline, start + Duration::from_millis(5_000)).as_ticks(),
            0
        );
        // A zero-millisecond request is legal and must not sweep at all.
        let none = deadline_after(start, Duration::from_millis(0));
        assert_eq!(remaining_budget(none, start).as_ticks(), 0);
    }

    #[test]
    fn the_deadline_saturates_instead_of_overflowing() {
        assert_eq!(deadline_after(Instant::MAX, Duration::from_millis(1)), Instant::MAX);
        // The largest budget the WS API can ask for is still ~49 days out.
        let far = deadline_after(Instant::from_ticks(0), Duration::from_millis(u64::from(u32::MAX)));
        assert!(far < Instant::MAX);
    }

    /// The failure that used to be discarded entirely: an empty sweep must always
    /// leave a trace, and a transport fault must be louder than an empty network.
    #[test]
    fn an_empty_sweep_always_reports_why() {
        // Not asserting on log output (no subscriber here); asserting on the
        // classification the levels are chosen from, which is the part that can
        // regress.
        let not_found = map_err(ErrorCode::NotFound.into());
        assert_eq!(not_found.kind, StackErrorKind::NodeUnreachable);
        let broken = map_err(ErrorCode::ResourceExhausted.into());
        assert_ne!(broken.kind, StackErrorKind::NodeUnreachable);

        // Exercised for the panic-freedom of every branch.
        report_sweep_end(&not_found, 0);
        report_sweep_end(&broken, 0);
        report_sweep_end(&not_found, 3);
    }
}
