//! The host's time zone as the TimeSynchronization cluster wants it: standard
//! offsets (SetTimeZone) plus daylight saving deltas (SetDSTOffset). Both come from
//! one scan of the zone, so at every instant the two add up to the real offset.
//!
//! Adapted from matterjs-server, `packages/ws-controller/src/util/hostTimeZone.ts`,
//! Copyright 2025-2026 Open Home Foundation, SPDX-License-Identifier: Apache-2.0.
//! Changed: written in Rust, on chrono-tz instead of Node's Intl, and in seconds.
//!
//! All instants are Unix seconds.

use chrono::{DateTime, Offset, TimeZone};
use chrono_tz::Tz;

const DAY: i64 = 86_400;
/// Reaches back past the start of a daylight saving period that is still running
/// (238 days in the US), so that its window has a real start.
const SCAN_BACK: i64 = 400 * DAY;
const SCAN_FORWARD: i64 = 550 * DAY;
/// Longer than any seasonal cycle: no change within it means a permanent offset.
const PROBE: i64 = 400 * DAY;

/// The zone of this host: `TZ` when set, else the system's setting, else UTC.
pub fn host_zone() -> Tz {
    let name = match std::env::var("TZ") {
        Ok(tz) if !tz.is_empty() => tz.trim_start_matches(':').to_owned(),
        _ => match iana_time_zone::get_timezone() {
            Ok(name) => name,
            Err(_) => return Tz::UTC,
        },
    };
    name.parse().unwrap_or_else(|_| {
        tracing::warn!("The time zone \"{name}\" of this host is not a known zone name, using UTC");
        Tz::UTC
    })
}

pub fn offset_at(zone: Tz, at: i64) -> i32 {
    // Out of chrono's range only for instants hundreds of thousands of years away.
    let utc = DateTime::from_timestamp(at, 0).unwrap_or_default().naive_utc();
    zone.offset_from_utc_datetime(&utc).fix().local_minus_utc()
}

/// The first second after `before` with another offset; `after` has one already.
fn transition_between(zone: Tz, before: i64, after: i64) -> i64 {
    let (mut lo, mut hi) = (before, after);
    let offset = offset_at(zone, lo);
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if offset_at(zone, mid) == offset { lo = mid } else { hi = mid }
    }
    hi
}

fn next_transition(zone: Tz, from: i64, until: i64) -> Option<i64> {
    let offset = offset_at(zone, from);
    let mut previous = from;
    while previous + DAY <= until {
        let next = previous + DAY;
        if offset_at(zone, next) != offset {
            return Some(transition_between(zone, previous, next));
        }
        previous = next;
    }
    None
}

/// A period with one offset. `None`: beyond the scanned range on that side.
#[derive(Debug, Clone, Copy)]
struct Segment {
    offset: i32,
    start: Option<i64>,
    end: Option<i64>,
}

fn segments(zone: Tz, now: i64) -> Vec<Segment> {
    let mut segments = Vec::new();
    let mut start = None;
    let mut from = now - SCAN_BACK;
    while let Some(end) = next_transition(zone, from, now + SCAN_FORWARD) {
        segments.push(Segment { offset: offset_at(zone, from), start, end: Some(end) });
        start = Some(end);
        from = end;
    }
    let end = start.and_then(|s| next_transition(zone, s, s + PROBE));
    segments.push(Segment { offset: offset_at(zone, from), start, end });
    segments
}

/// One entry of the TimeZone list. `valid_from` is `None` for the first one only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StandardOffset {
    pub offset: i32,
    pub valid_from: Option<i64>,
}

/// One entry of the DSTOffset list, on top of the standard offset at that time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DstWindow {
    pub offset: i32,
    /// `None`: already in effect, with no known start.
    pub valid_starting: Option<i64>,
    /// `None`: never ends.
    pub valid_until: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZonePlan {
    pub standard: Vec<StandardOffset>,
    pub dst: Vec<DstWindow>,
}

impl ZonePlan {
    /// The next instant after `now` at which the offset changes.
    pub fn next_change(&self, now: i64) -> Option<i64> {
        self.standard.iter().map(|s| s.valid_from)
            .chain(self.dst.iter().flat_map(|w| [w.valid_starting, w.valid_until]))
            .flatten()
            .filter(|at| *at > now)
            .min()
    }
}

fn base(run: &[Segment]) -> i32 {
    run.iter().map(|s| s.offset).min().unwrap_or(0)
}

/// Where the zone changes its standard offset for good. A seasonal change returns to
/// its base; a permanent one does not. The last segment must be open-ended, or
/// "does not return" may only mean that the scan ended.
fn permanent_change(covered: &[Segment]) -> Option<usize> {
    if covered.last()?.end.is_some() {
        return None;
    }
    (1..covered.len()).find(|&i| {
        let (before, after) = covered.split_at(i);
        let old = base(before);
        old != base(after) && after.iter().all(|s| s.offset != old)
    })
}

/// Splits the offsets of `zone` from `now` on into the two lists, for a device that
/// holds `max_standard` time zone entries (the cluster allows 1 to 2) and `max_dst`
/// daylight saving entries (at least 1).
pub fn plan(zone: Tz, now: i64, max_standard: u64, max_dst: u64) -> ZonePlan {
    // Without the past, a permanent change that is over cannot influence the base.
    let covered: Vec<Segment> = segments(zone, now).into_iter()
        .filter(|s| s.end.is_none_or(|end| end > now))
        .collect();
    let max_dst = max_dst.max(1) as usize;

    let whole = vec![covered.as_slice()];
    let split = if max_standard >= 2 { permanent_change(&covered) } else { None };
    let runs = match split {
        Some(i) => {
            let runs = vec![&covered[..i], &covered[i..]];
            // Two bases can need more deltas than the device holds, and a missing one
            // would leave it on a wrong offset.
            let needed: usize = runs.iter()
                .map(|run| run.iter().filter(|s| s.offset != base(run)).count())
                .sum();
            if needed > max_dst { whole } else { runs }
        }
        None => whole,
    };

    let standard = runs.iter().enumerate()
        .map(|(i, run)| StandardOffset {
            offset: base(run),
            valid_from: if i == 0 { None } else { run[0].start },
        })
        .collect();
    let mut dst: Vec<DstWindow> = runs.iter()
        .flat_map(|run| run.iter().filter(|s| s.offset != base(run)).map(|s| DstWindow {
            offset: s.offset - base(run),
            valid_starting: s.start,
            valid_until: s.end,
        }))
        .take(max_dst)
        .collect();
    // A device drops the list when its last window ends, and then has no local time.
    // A spare entry says that the standard offset applies from there on.
    if let Some(DstWindow { valid_until: Some(end), .. }) = dst.last().copied() {
        if dst.len() < max_dst {
            dst.push(DstWindow { offset: 0, valid_starting: Some(end), valid_until: None });
        }
    }
    ZonePlan { standard, dst }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn at(y: i32, m: u32, d: u32, h: u32) -> i64 {
        Utc.with_ymd_and_hms(y, m, d, h, 0, 0).unwrap().timestamp()
    }

    fn zone(name: &str) -> Tz { name.parse().unwrap() }

    /// The offset a device computes from the plan: the last entry of each list that
    /// has started, and no delta once that window has ended.
    fn device_offset(plan: &ZonePlan, at: i64) -> i32 {
        let started = |from: Option<i64>| from.is_none_or(|f| f <= at);
        let standard = plan.standard.iter().rfind(|s| started(s.valid_from)).unwrap().offset;
        let dst = plan.dst.iter().rfind(|w| started(w.valid_starting))
            .filter(|w| w.valid_until.is_none_or(|until| until > at))
            .map_or(0, |w| w.offset);
        standard + dst
    }

    #[test]
    fn a_seasonal_zone_gets_the_next_two_windows() {
        let plan = plan(zone("Europe/Amsterdam"), at(2026, 1, 15, 0), 2, 2);
        assert_eq!(plan.standard, [StandardOffset { offset: 3600, valid_from: None }]);
        assert_eq!(plan.dst, [
            DstWindow { offset: 3600, valid_starting: Some(at(2026, 3, 29, 1)), valid_until: Some(at(2026, 10, 25, 1)) },
            DstWindow { offset: 3600, valid_starting: Some(at(2027, 3, 28, 1)), valid_until: Some(at(2027, 10, 31, 1)) },
        ]);
        assert_eq!(plan.next_change(at(2026, 1, 15, 0)), Some(at(2026, 3, 29, 1)));
        assert_eq!(plan.next_change(at(2026, 7, 1, 0)), Some(at(2026, 10, 25, 1)));
    }

    #[test]
    fn a_running_window_keeps_its_real_start() {
        let plan = plan(zone("America/New_York"), at(2026, 10, 1, 12), 2, 1);
        assert_eq!(plan.dst, [DstWindow {
            offset: 3600, valid_starting: Some(at(2026, 3, 8, 7)), valid_until: Some(at(2026, 11, 1, 6)),
        }]);
    }

    #[test]
    fn a_spare_entry_says_that_daylight_saving_is_over() {
        let plan = plan(zone("Europe/Amsterdam"), at(2026, 1, 15, 0), 2, 3);
        assert_eq!(plan.dst[2],
            DstWindow { offset: 0, valid_starting: plan.dst[1].valid_until, valid_until: None });
    }

    #[test]
    fn a_zone_without_daylight_saving_has_no_windows() {
        let plan = plan(zone("America/Phoenix"), at(2026, 1, 15, 0), 2, 2);
        assert_eq!(plan.standard, [StandardOffset { offset: -25200, valid_from: None }]);
        assert!(plan.dst.is_empty());
        assert_eq!(plan.next_change(at(2026, 1, 15, 0)), None);
    }

    #[test]
    fn a_permanent_change_is_a_second_standard_offset() {
        // Kazakhstan went from +06 to +05 for good on 2024-03-01.
        let now = at(2024, 1, 15, 0);
        let two = plan(zone("Asia/Almaty"), now, 2, 2);
        assert_eq!(two.standard, [
            StandardOffset { offset: 21600, valid_from: None },
            StandardOffset { offset: 18000, valid_from: Some(at(2024, 2, 29, 18)) },
        ]);
        assert!(two.dst.is_empty());
        // A device with room for one entry gets it as a delta.
        let one = plan(zone("Asia/Almaty"), now, 1, 2);
        assert_eq!(one.standard, [StandardOffset { offset: 18000, valid_from: None }]);
        assert_eq!(one.dst[0].offset, 3600);
        // And once it is over, only the new offset is left.
        let later = plan(zone("Asia/Almaty"), at(2024, 6, 1, 0), 2, 2);
        assert_eq!(later.standard, [StandardOffset { offset: 18000, valid_from: None }]);
    }

    #[test]
    fn a_split_that_needs_too_many_windows_is_not_made() {
        // Yukon had summer time until it moved to -07 for good in 2020.
        let now = at(2018, 9, 10, 12);
        assert_eq!(plan(zone("America/Dawson"), now, 2, 4).standard.len(), 2);
        let tight = plan(zone("America/Dawson"), now, 2, 1);
        assert_eq!(tight.standard, [StandardOffset { offset: -28800, valid_from: None }]);
        assert_eq!(tight.next_change(now), Some(at(2018, 11, 4, 9)));
    }

    #[test]
    fn a_device_computes_the_real_offset_for_300_days() {
        for (name, now) in [
            ("Europe/Amsterdam", at(2026, 1, 15, 0)),
            ("Europe/Amsterdam", at(2026, 7, 1, 0)),
            ("Australia/Sydney", at(2026, 1, 15, 0)),
            ("Pacific/Chatham", at(2026, 4, 5, 6)),
            ("America/Asuncion", at(2024, 1, 1, 12)),
            ("Europe/Istanbul", at(2016, 1, 15, 0)),
            ("Europe/Istanbul", at(2016, 11, 1, 0)),
            ("Asia/Kolkata", at(2026, 1, 15, 0)),
        ] {
            let plan = plan(zone(name), now, 2, 2);
            for hour in 0..300 * 24 {
                let t = now + hour * 3600;
                assert_eq!(device_offset(&plan, t), offset_at(zone(name), t), "{name} from {now} at {t}");
            }
        }
    }
}
