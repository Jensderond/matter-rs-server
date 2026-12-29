//! `--listen-address`: IP addresses, and interface names that stand for all the
//! addresses of that interface, as in matterjs-server.

use std::net::IpAddr;

/// The addresses to bind. Empty means all interfaces.
pub fn addresses(given: &[String]) -> std::io::Result<Vec<String>> {
    // An empty environment variable gives one empty value.
    let given: Vec<&str> = given.iter().map(|a| a.trim()).filter(|a| !a.is_empty()).collect();
    if given.iter().all(|a| a.parse::<IpAddr>().is_ok()) {
        return Ok(given.into_iter().map(str::to_owned).collect());
    }
    Ok(expand(&given, &if_addrs::get_if_addrs()?))
}

/// An address from [`addresses`] with a port, the way it is bound and connected to.
pub fn socket_address(address: &str, port: u16) -> String {
    if address.contains(':') { format!("[{address}]:{port}") } else { format!("{address}:{port}") }
}

fn expand(given: &[&str], interfaces: &[if_addrs::Interface]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for name in given {
        let mut found: Vec<String> = interfaces.iter().filter(|i| i.name == *name).map(address).collect();
        if found.is_empty() {
            // A host name, for one. Binding reports it when it is nothing at all.
            found.push((*name).to_owned());
        }
        for address in found {
            // An interface next to its own address would bind that one twice.
            if !out.contains(&address) {
                out.push(address);
            }
        }
    }
    out
}

/// A link-local address works only together with its interface.
fn address(interface: &if_addrs::Interface) -> String {
    match (interface.ip(), interface.index) {
        (IpAddr::V6(ip), Some(index)) if ip.segments()[0] & 0xffc0 == 0xfe80 => format!("{ip}%{index}"),
        (ip, _) => ip.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interface(name: &str, ip: &str) -> if_addrs::Interface {
        let addr = match ip.parse().unwrap() {
            IpAddr::V4(ip) => if_addrs::IfAddr::V4(if_addrs::Ifv4Addr {
                ip, netmask: std::net::Ipv4Addr::UNSPECIFIED, prefixlen: 0, broadcast: None,
            }),
            IpAddr::V6(ip) => if_addrs::IfAddr::V6(if_addrs::Ifv6Addr {
                ip, netmask: std::net::Ipv6Addr::UNSPECIFIED, prefixlen: 0, broadcast: None,
            }),
        };
        if_addrs::Interface {
            name: name.into(), addr, index: Some(2),
            oper_status: if_addrs::IfOperStatus::Up, is_p2p: false,
        }
    }

    #[test]
    fn an_interface_stands_for_its_addresses() {
        let all = [
            interface("lo", "127.0.0.1"), interface("eth0", "192.168.1.5"),
            interface("eth0", "fe80::1"), interface("eth0", "fd12::5"),
        ];
        assert_eq!(expand(&["lo", "eth0"], &all), ["127.0.0.1", "192.168.1.5", "fe80::1%2", "fd12::5"]);
        assert_eq!(expand(&["192.168.1.5", "eth0"], &all), ["192.168.1.5", "fe80::1%2", "fd12::5"]);
        assert_eq!(expand(&["localhost"], &all), ["localhost"]);
        // The scope has to survive the way `main` writes an address and a port.
        assert!("[fe80::1%2]:5580".parse::<std::net::SocketAddr>().is_ok());
    }

    #[test]
    fn empty_values_mean_all_interfaces() {
        assert!(addresses(&["".into(), " ".into()]).unwrap().is_empty());
        assert_eq!(addresses(&["::1".into(), "".into()]).unwrap(), ["::1"]);
    }
}
