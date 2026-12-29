//! The built-in mDNS responder/browser, ported from `spike/src/mdns.rs` (which
//! in turn adapts rs-matter's `examples/src/common/mdns.rs`, Apache-2.0, Project
//! CHIP Authors). Linux-only paths kept.
//!
//! Three deliberate changes against the spike:
//!
//! 1. the `SPIKE_IFACE` environment variable became an [`Option<&str>`]
//!    parameter, fed from `--primary-interface`;
//! 2. the published hostname is [`DEFAULT_HOSTNAME`], unless configured otherwise;
//! 3. `log` became `tracing`.
//!
//! The multicast-join-failure-is-a-warning behaviour is kept verbatim, and so is
//! the reason for it: on a host with IPv6 disabled, or inside a container with an
//! unusual bridge, one of the two joins fails while the other works — and one
//! working family is enough to discover and be discovered.

use std::net::UdpSocket;

use embassy_time::{Duration, Instant, Timer};
use rs_matter::crypto::Crypto;
use rs_matter::error::{Error, ErrorCode};
use rs_matter::transport::network::{Ipv4Addr, Ipv6Addr};
use rs_matter::Matter;

use crate::advert::{Adverts, Tap};

/// The hostname published in the A/AAAA records backing our mDNS services.
///
/// Only ever seen by other Matter nodes resolving us, and a fixed string is what
/// makes a packet capture readable.
///
/// **Known limitation:** because it is fixed and `BuiltinMdns` does no
/// name-conflict resolution, two matter-rs-server instances on one LAN segment
/// publish conflicting records for `matter-rs-server.local` and resolution
/// between them becomes a coin flip. Deliberately not repaired here: the plan
/// specifies this exact string and changing it unilaterally would be a silent
/// deviation. The obvious fix, if it ever bites, is to suffix the
/// `compressed_fabric_id` (already carried on `crate::ReadyInfo`), which is
/// unique per controller identity.
///
/// Test runs do pass another one (`crate::StackConfig::mdns_hostname`): a developer
/// machine must not announce the name of the production server on its LAN.
pub(crate) const DEFAULT_HOSTNAME: &str = "matter-rs-server";

/// The interface addresses mDNS binds and advertises on.
#[derive(Debug)]
pub(crate) struct Iface {
    /// Interface name, for logging only.
    pub(crate) name: String,
    pub(crate) ipv4: std::net::Ipv4Addr,
    ipv6: std::net::Ipv6Addr,
    pub(crate) index: u32,
}

/// Delay before the first new attempt, doubled for every further failure in a row.
const RETRY_MIN: Duration = Duration::from_secs(2);

/// Longest delay between two attempts. Also how long a run has to last to count
/// as a good one, after which the delays start over.
const RETRY_MAX: Duration = Duration::from_secs(60);

/// Keep the built-in mDNS runner going; never returns.
///
/// Every attempt lists the interfaces and binds anew, because the usual failure is
/// a server that boots before its interface has an IPv4 address. Giving up on that
/// would leave every node unreachable until a restart: a node is found over mDNS
/// whenever there is no live session to it, and at boot there are none.
pub(crate) async fn run<C: Crypto>(
    matter: &Matter<'_>,
    crypto: &C,
    iface: Option<&str>,
    hostname: &str,
    adverts: &Adverts,
) {
    let mut delay = None;
    loop {
        let started = Instant::now();
        let outcome = run_builtin_mdns(matter, crypto, iface, hostname, adverts).await;
        let next = retry_delay(delay, started.elapsed());
        delay = Some(next);

        let reason = match outcome {
            Ok(()) => "it exited".to_string(),
            Err(e) => format!("Error::{e}"),
        };
        tracing::warn!(
            "mDNS is down ({reason}); nodes without a live session cannot be reached, retrying \
             in {}s",
            next.as_secs()
        );
        Timer::after(next).await;
    }
}

/// How long to wait after an attempt that lasted `ran_for`; `last` is the delay
/// before that attempt, `None` for the first one.
fn retry_delay(last: Option<Duration>, ran_for: Duration) -> Duration {
    match last {
        Some(last) if ran_for < RETRY_MAX => (last * 2).min(RETRY_MAX),
        _ => RETRY_MIN,
    }
}

/// An interface problem, with the explanation in the error itself: [`run`] logs one
/// line per failure.
fn iface_error(message: String) -> Error {
    Error::new_with_details(ErrorCode::StdIoError, message.into())
}

/// Run the built-in mDNS responder until it fails.
async fn run_builtin_mdns<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    iface: Option<&str>,
    hostname: &str,
    adverts: &Adverts,
) -> Result<(), Error> {
    let all = if_addrs::get_if_addrs()
        .map_err(|e| iface_error(format!("enumerating network interfaces failed: {e}")))?;
    tracing::debug!("available network interfaces: {all:?}");

    let selected = current_interface(&all, iface)?;
    tracing::info!(
        "using network interface {} with {}/{} for mDNS",
        selected.name,
        selected.ipv4,
        selected.ipv6
    );

    let ipv4_addr: Ipv4Addr = selected.ipv4.octets().into();
    let ipv6_addr: Ipv6Addr = selected.ipv6.octets().into();
    let interface = selected.index;

    use rs_matter::transport::network::mdns::builtin::{BuiltinMdns, Host};
    use rs_matter::transport::network::mdns::{
        MDNS_IPV4_BROADCAST_ADDR, MDNS_IPV6_BROADCAST_ADDR, MDNS_SOCKET_DEFAULT_BIND_ADDR,
    };

    let (socket, has_ipv6) = crate::runtime::udp_socket()?;
    socket.set_reuse_address(true)?;
    // Share port 5353 with a system mDNS daemon (avahi, mDNSResponder).
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    let bind_addr = if has_ipv6 {
        MDNS_SOCKET_DEFAULT_BIND_ADDR
    } else {
        (std::net::Ipv4Addr::UNSPECIFIED, MDNS_SOCKET_DEFAULT_BIND_ADDR.port()).into()
    };
    socket.bind(&bind_addr.into())?;
    let socket = async_io::Async::<UdpSocket>::new_nonblocking(socket.into())?;

    // Tolerate partial multicast setup (e.g. no IPv6 on the interface, or an odd
    // container/VM network): one working family is enough to discover.
    if has_ipv6 {
        if let Err(e) = socket
            .get_ref()
            .join_multicast_v6(&MDNS_IPV6_BROADCAST_ADDR, interface)
        {
            tracing::warn!("join_multicast_v6 on ifindex {interface} failed: {e}");
        }
    }
    if let Err(e) = socket
        .get_ref()
        .join_multicast_v4(&MDNS_IPV4_BROADCAST_ADDR, &ipv4_addr)
    {
        tracing::warn!("join_multicast_v4 on {ipv4_addr} failed: {e}");
    }

    BuiltinMdns::new()
        .run(
            &socket,
            Tap { socket: &socket, adverts },
            &Host { hostname, ip: ipv4_addr, ipv6: &[ipv6_addr] },
            Some(ipv4_addr),
            has_ipv6.then_some(interface),
            matter,
            crypto,
        )
        .await
}

/// Whether `ip` is in `fe80::/10`.
///
/// Hand-rolled because `std::net::Ipv6Addr::is_unicast_link_local` is still
/// unstable, and this crate builds on stable.
fn is_unicast_link_local(ip: std::net::Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xffc0) == 0xfe80
}

/// Pick the interface to bind mDNS to.
///
/// `forced` (from `--primary-interface`) short-circuits the heuristic and is a
/// hard error when it does not match: silently falling back would advertise the
/// wrong addresses, which is exactly what the operator passed the flag to
/// prevent.
///
/// Otherwise the interface of the default route, which on a home network is the
/// one that leads to the LAN. A tunnel is skipped: with a VPN that takes all
/// traffic, the default route says nothing about where the devices are.
///
/// Failing that, an interface that has *both* an IPv6 and a non-loopback IPv4
/// address, preferring link-local IPv6. The last resort is any non-loopback
/// `eth*`/`eno*`, which gives a usable IPv4-only advertisement.
///
/// Takes the interfaces and the route rather than looking them up, so the choice is
/// testable without a network.
fn select_interface(
    all: &[if_addrs::Interface],
    forced: Option<&str>,
    default_route: Option<&str>,
) -> Result<Iface, Error> {
    if let Some(forced) = forced {
        let v4 = all.iter().find_map(|ia| match ia.addr {
            if_addrs::IfAddr::V4(ref v4) if ia.name == forced => Some((v4.ip, ia.index.unwrap_or(0))),
            _ => None,
        });
        let v6 = all.iter().find_map(|ia| match ia.addr {
            if_addrs::IfAddr::V6(ref v6) if ia.name == forced => Some(v6.ip),
            _ => None,
        });
        let (ipv4, index) = v4.ok_or_else(|| {
            iface_error(format!("--primary-interface {forced} not found or has no IPv4 address"))
        })?;
        return Ok(Iface {
            name: forced.to_string(),
            ipv4,
            ipv6: v6.unwrap_or(std::net::Ipv6Addr::UNSPECIFIED),
            index,
        });
    }

    let on_default_route = || {
        let name = default_route?;
        let mut addrs = all.iter().filter(|ia| ia.name == name && !ia.is_p2p).peekable();
        let index = addrs.peek()?.index.unwrap_or(0);
        let (mut ipv4, mut ipv6) = (None, std::net::Ipv6Addr::UNSPECIFIED);
        for ia in addrs {
            match ia.addr {
                if_addrs::IfAddr::V4(ref v4) => ipv4 = ipv4.or(Some(v4.ip)),
                if_addrs::IfAddr::V6(ref v6) => {
                    if ipv6.is_unspecified() || (is_unicast_link_local(v6.ip) && !is_unicast_link_local(ipv6)) {
                        ipv6 = v6.ip;
                    }
                }
            }
        }
        Some(Iface { name: name.to_string(), ipv4: ipv4?, ipv6, index })
    };

    let find_ipv6_candidate = |ipv6_filter: fn(std::net::Ipv6Addr) -> bool| {
        all.iter()
            .filter(|ia| !ia.is_loopback())
            .filter_map(|ia| match ia.addr {
                if_addrs::IfAddr::V6(ref v6) if ipv6_filter(v6.ip) => {
                    Some((ia.name.clone(), v6.ip, ia.index.unwrap_or(0)))
                }
                _ => None,
            })
            .find_map(|(iname, ipv6, index)| {
                all.iter()
                    .filter(|ia2| ia2.name == iname)
                    .find_map(|ia2| match ia2.addr {
                        if_addrs::IfAddr::V4(ref v4) => {
                            Some(Iface { name: iname.clone(), ipv4: v4.ip, ipv6, index })
                        }
                        _ => None,
                    })
            })
    };

    let find_fallback_candidate = || {
        all.iter()
            .filter(|ia| !ia.is_loopback())
            .filter(|ia| ia.name.starts_with("eth") || ia.name.starts_with("eno"))
            .map(|ia| match ia.addr {
                if_addrs::IfAddr::V4(ref v4) => Iface {
                    name: ia.name.clone(),
                    ipv4: v4.ip,
                    ipv6: std::net::Ipv6Addr::UNSPECIFIED,
                    index: ia.index.unwrap_or(0),
                },
                if_addrs::IfAddr::V6(ref v6) => Iface {
                    name: ia.name.clone(),
                    ipv4: std::net::Ipv4Addr::UNSPECIFIED,
                    ipv6: v6.ip,
                    index: ia.index.unwrap_or(0),
                },
            })
            .next()
    };

    on_default_route()
        .or_else(|| find_ipv6_candidate(is_unicast_link_local))
        .or_else(|| find_ipv6_candidate(|_| true))
        .or_else(|| {
            find_fallback_candidate().inspect(|_| {
                tracing::warn!("no network interface with a suitable IPv6 address found");
            })
        })
        .ok_or_else(|| iface_error("no network interface suitable for mDNS".to_string()))
}

/// [`select_interface`] with the default route as it is now.
pub(crate) fn current_interface(all: &[if_addrs::Interface], forced: Option<&str>) -> Result<Iface, Error> {
    let default_route = if forced.is_none() { default_route_interface() } else { None };
    select_interface(all, forced, default_route.as_deref())
}

/// The interface of the IPv4 default route. `None` when there is none, and on
/// systems without `/proc`.
fn default_route_interface() -> Option<String> {
    default_route_in(&std::fs::read_to_string("/proc/net/route").ok()?)
}

/// `/proc/net/route` has a heading and then one route a line: interface,
/// destination, gateway, flags, refcount, use, metric, mask. The default route has
/// destination and mask 0; of several, the kernel uses the one with the lowest metric.
fn default_route_in(table: &str) -> Option<String> {
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            let is_default = f.get(1) == Some(&"00000000") && f.get(7) == Some(&"00000000");
            is_default.then(|| Some((f.get(6)?.parse::<u32>().ok()?, f[0].to_string())))?
        })
        .min_by_key(|(metric, _)| *metric)
        .map(|(_, name)| name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use if_addrs::{IfAddr, IfOperStatus, Interface, Ifv4Addr, Ifv6Addr};
    use std::net::{Ipv4Addr as V4, Ipv6Addr as V6};

    fn v4(name: &str, ip: V4, index: u32) -> Interface {
        Interface {
            name: name.into(),
            addr: IfAddr::V4(Ifv4Addr {
                ip,
                netmask: V4::new(255, 255, 255, 0),
                prefixlen: 24,
                broadcast: None,
            }),
            index: Some(index),
            oper_status: IfOperStatus::Up,
            is_p2p: false,
        }
    }

    fn v6(name: &str, ip: V6, index: u32) -> Interface {
        Interface {
            name: name.into(),
            addr: IfAddr::V6(Ifv6Addr {
                ip,
                netmask: V6::UNSPECIFIED,
                prefixlen: 64,
                broadcast: None,
            }),
            index: Some(index),
            oper_status: IfOperStatus::Up,
            is_p2p: false,
        }
    }

    #[test]
    fn retries_back_off_to_a_minute_and_start_over_after_a_good_run() {
        let secs = Duration::from_secs;
        let mut delay = None;
        let mut after = |ran_for| {
            let next = retry_delay(delay, ran_for);
            delay = Some(next);
            next.as_secs()
        };
        // An interface that is not there yet fails at once, every time.
        let failing: Vec<u64> = (0..7).map(|_| after(secs(0))).collect();
        assert_eq!(failing, [2, 4, 8, 16, 32, 60, 60]);
        // A short-lived run is just another failure...
        assert_eq!(after(secs(59)), 60);
        // ...while one that worked for a while is not held against the next.
        assert_eq!(after(secs(3_600)), 2);
        assert_eq!(after(secs(0)), 4);
        // The first run is allowed to last, too.
        assert_eq!(retry_delay(None, secs(3_600)).as_secs(), 2);
    }

    /// The reason has to be in the error: it is all the one warning per failure
    /// gets to print.
    #[test]
    fn an_interface_error_says_what_is_wrong() {
        let all = [v6("eth0", "fe80::1".parse().expect("literal"), 2)];
        let e = select_interface(&all, Some("eth0"), None).expect_err("no IPv4 address yet");
        assert_eq!(
            e.to_string(),
            "StdIoError: --primary-interface eth0 not found or has no IPv4 address"
        );
    }

    #[test]
    fn link_local_detection_covers_the_whole_fe80_10_block() {
        assert!(is_unicast_link_local("fe80::1".parse().expect("literal")));
        assert!(is_unicast_link_local("febf::1".parse().expect("literal")));
        assert!(!is_unicast_link_local("fec0::1".parse().expect("literal")));
        assert!(!is_unicast_link_local("2001:db8::1".parse().expect("literal")));
        assert!(!is_unicast_link_local(V6::LOCALHOST));
    }

    /// The heuristic's whole point: a docker bridge with only IPv4 must lose to
    /// the interface that also has a link-local IPv6 address.
    #[test]
    fn a_dual_stack_interface_beats_an_ipv4_only_bridge() {
        let all = [
            v4("docker0", V4::new(172, 17, 0, 1), 3),
            v4("eth0", V4::new(192, 168, 1, 10), 2),
            v6("eth0", "fe80::1".parse().expect("literal"), 2),
        ];
        let picked = select_interface(&all, None, None).expect("a dual-stack interface exists");
        assert_eq!(picked.name, "eth0");
        assert_eq!(picked.ipv4, V4::new(192, 168, 1, 10));
        assert_eq!(picked.index, 2);
    }

    /// Docker gives its bridges a link-local IPv6 address once a container is up, so
    /// that alone does not tell a bridge from the LAN.
    #[test]
    fn the_default_route_beats_a_bridge_with_ipv6() {
        let ll = "fe80::2".parse().expect("literal");
        let all = [
            v4("docker0", V4::new(172, 17, 0, 1), 3),
            v6("docker0", "fe80::1".parse().expect("literal"), 3),
            v6("enp3s0", "2001:db8::1".parse().expect("literal"), 2),
            v6("enp3s0", ll, 2),
            v4("enp3s0", V4::new(192, 168, 1, 10), 2),
        ];
        let picked = select_interface(&all, None, Some("enp3s0")).expect("a usable interface");
        assert_eq!((picked.name.as_str(), picked.ipv6, picked.index), ("enp3s0", ll, 2));
        // What was picked before, and still is without a default route.
        assert_eq!(select_interface(&all, None, None).expect("a candidate").name, "docker0");
        // An explicit choice still wins.
        let forced = select_interface(&all, Some("docker0"), Some("enp3s0")).expect("it exists");
        assert_eq!(forced.name, "docker0");
    }

    #[test]
    fn a_default_route_through_a_tunnel_or_without_ipv4_is_not_the_lan() {
        let mut tunnel = v4("wg0", V4::new(10, 8, 0, 2), 9);
        tunnel.is_p2p = true;
        let all = [
            tunnel,
            v6("enp4s0", "fe80::3".parse().expect("literal"), 4),
            v4("eth0", V4::new(192, 168, 1, 10), 2),
        ];
        for route in ["wg0", "enp4s0", "gone0"] {
            assert_eq!(select_interface(&all, None, Some(route)).expect("eth0").ipv4, V4::new(192, 168, 1, 10));
        }
    }

    #[test]
    fn the_default_route_is_the_one_with_the_lowest_metric() {
        let table = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n\
            docker0\t000011AC\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0\n\
            wlan0\t00000000\t0101A8C0\t0003\t0\t0\t600\t00000000\t0\t0\t0\n\
            eth0\t00000000\t0101A8C0\t0003\t0\t0\t100\t00000000\t0\t0\t0\n\
            tun0\t00000000\t00000000\t0001\t0\t0\t0\t00000080\t0\t0\t0\n";
        assert_eq!(default_route_in(table).as_deref(), Some("eth0"));
        assert_eq!(default_route_in("Iface\tDestination\n"), None);
        assert_eq!(default_route_in(""), None);
    }

    /// A global IPv6 address is second choice, not no choice.
    #[test]
    fn a_global_ipv6_interface_is_used_when_no_link_local_one_exists() {
        let all = [
            v4("eth0", V4::new(192, 168, 1, 10), 2),
            v6("eth0", "2001:db8::1".parse().expect("literal"), 2),
        ];
        let picked = select_interface(&all, None, None).expect("a dual-stack interface exists");
        assert_eq!(picked.ipv6, "2001:db8::1".parse::<V6>().expect("literal"));
    }

    /// IPv4-only hosts still have to be able to advertise.
    #[test]
    fn an_ipv4_only_ethernet_interface_is_the_last_resort() {
        let all = [
            v4("lo", V4::LOCALHOST, 1),
            v4("docker0", V4::new(172, 17, 0, 1), 3),
            v4("eth0", V4::new(192, 168, 1, 10), 2),
        ];
        let picked = select_interface(&all, None, None).expect("eth0 is a fallback candidate");
        assert_eq!(picked.name, "eth0");
        assert_eq!(picked.ipv6, V6::UNSPECIFIED);
    }

    #[test]
    fn nothing_usable_is_an_error_not_a_loopback_advertisement() {
        let all = [v4("lo", V4::LOCALHOST, 1)];
        let e = select_interface(&all, None, None).expect_err("loopback is not usable for mDNS");
        assert_eq!(e.code(), ErrorCode::StdIoError);
    }

    #[test]
    fn primary_interface_overrides_the_heuristic() {
        let all = [
            v4("eth0", V4::new(192, 168, 1, 10), 2),
            v6("eth0", "fe80::1".parse().expect("literal"), 2),
            v4("wlan0", V4::new(10, 0, 0, 5), 4),
        ];
        // wlan0 has no IPv6 at all, so the heuristic would never pick it.
        let picked = select_interface(&all, Some("wlan0"), None).expect("wlan0 has an IPv4 address");
        assert_eq!(picked.name, "wlan0");
        assert_eq!(picked.ipv4, V4::new(10, 0, 0, 5));
        assert_eq!(picked.ipv6, V6::UNSPECIFIED);
        assert_eq!(picked.index, 4);
    }

    /// Explicit beats convenient: a misspelled `--primary-interface` must fail
    /// loudly rather than silently advertise a different interface's addresses.
    #[test]
    fn an_unknown_primary_interface_is_an_error_not_a_fallback() {
        let all = [
            v4("eth0", V4::new(192, 168, 1, 10), 2),
            v6("eth0", "fe80::1".parse().expect("literal"), 2),
        ];
        let e = select_interface(&all, Some("eth1"), None).expect_err("eth1 does not exist");
        assert_eq!(e.code(), ErrorCode::StdIoError);
    }

    /// An interface that exists but is IPv6-only cannot carry the A record the
    /// `Host` needs, so it is treated as "not found" too.
    #[test]
    fn a_primary_interface_without_ipv4_is_rejected() {
        let all = [v6("eth0", "fe80::1".parse().expect("literal"), 2)];
        select_interface(&all, Some("eth0"), None).expect_err("no IPv4 address to advertise");
    }
}
