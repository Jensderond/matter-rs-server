//! `--health-check`: ask the server that runs on this machine how it is. For the
//! health check of a container, whose image has nothing else to ask with.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use crate::config::Config;
use crate::listen;

const TIMEOUT: Duration = Duration::from_secs(3);

/// Where the server configured by `config` can be reached from here.
fn target(config: &Config) -> Result<SocketAddr, String> {
    let given = listen::addresses(&config.listen_address).map_err(|e| format!("--listen-address: {e}"))?;
    let Some(address) = given.first() else {
        return Ok((Ipv4Addr::LOCALHOST, config.port).into());
    };
    let mut target = listen::socket_address(address, config.port)
        .to_socket_addrs()
        .map_err(|e| format!("--listen-address {address}: {e}"))?
        .next()
        .ok_or_else(|| format!("--listen-address {address} has no address"))?;
    if target.ip().is_unspecified() {
        target.set_ip(if target.is_ipv4() { Ipv4Addr::LOCALHOST.into() } else { Ipv6Addr::LOCALHOST.into() });
    }
    Ok(target)
}

/// The body of `GET /health`, or what went wrong.
pub fn run(config: &Config) -> Result<String, String> {
    let addr = target(config)?;
    let ask = || -> std::io::Result<String> {
        let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        write!(stream, "GET /health HTTP/1.0\r\nHost: {addr}\r\n\r\n")?;
        let mut response = String::new();
        // The answer is a line of JSON; whatever else listens there may send more.
        stream.take(64 * 1024).read_to_string(&mut response)?;
        Ok(response)
    };
    let response = ask().map_err(|e| format!("http://{addr}/health: {e}"))?;
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    let status = head.lines().next().unwrap_or_default();
    if status.split(' ').nth(1) == Some("200") {
        Ok(body.to_string())
    } else {
        Err(format!("http://{addr}/health answered {status:?}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(listen: &[&str]) -> Config {
        use clap::Parser;
        let mut args = vec!["matter-rs-server", "--port", "5580"];
        for a in listen { args.extend(["--listen-address", a]); }
        Config::try_parse_from(args).unwrap()
    }

    #[test]
    fn asks_where_the_server_listens() {
        let _guard = crate::test_env::lock();
        for (listen, expected) in [
            (&[][..], "127.0.0.1:5580"),
            (&["0.0.0.0"], "127.0.0.1:5580"),
            (&["::"], "[::1]:5580"),
            (&["192.168.1.5", "127.0.0.1"], "192.168.1.5:5580"),
        ] {
            assert_eq!(target(&config(listen)).unwrap().to_string(), expected);
        }
        assert!(target(&config(&["not-an-interface.invalid"])).is_err());
        let loopback = if_addrs::get_if_addrs().unwrap().into_iter().find(|i| i.is_loopback()).unwrap().name;
        assert!(target(&config(&[&loopback])).unwrap().ip().is_loopback());
    }
}
