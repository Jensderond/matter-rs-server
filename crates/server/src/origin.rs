//! `Origin` check on WebSocket upgrades.
//!
//! The WS API has no authentication, and the same-origin policy does not cover
//! WebSockets: any web page opened in a browser on the LAN could connect and
//! unlock the door. A browser does always say which page is connecting, in
//! `Origin`, and scripts cannot change that. Other clients leave it out; Home
//! Assistant's does, as aiohttp's `ws_connect` only sends it when given an
//! `origin`. This is not access control: whoever can reach the port without a
//! browser can still connect.

use axum::http::{header, HeaderMap};

/// `scheme://host[:port]` the way a browser sends it: lowercase, no default port,
/// no trailing slash. Also the `value_parser` of `--allowed-origin`, so that a
/// value which could never match stops the server instead of being ignored.
pub fn parse(origin: &str) -> Result<String, String> {
    let origin = origin.trim().trim_end_matches('/').to_ascii_lowercase();
    let invalid = || "expected scheme://host[:port], as in http://192.168.1.10:8123".to_string();
    let (scheme, authority) = origin.split_once("://").ok_or_else(invalid)?;
    if scheme.is_empty() || authority.is_empty() || authority.contains(['/', '?', '#', '@', ' ', '*']) {
        return Err(invalid());
    }
    let authority = match scheme {
        "http" => authority.strip_suffix(":80").unwrap_or(authority),
        "https" => authority.strip_suffix(":443").unwrap_or(authority),
        _ => authority,
    };
    Ok(format!("{scheme}://{authority}"))
}

/// Whether an upgrade request with these headers may proceed: there is no
/// `Origin`, it is the host the request was sent to (port included, a page on
/// another port is another origin), or it is in `allowed` (parsed by [`parse`]).
/// Everything else is refused, such as the `null` of sandboxed and `file://` pages.
pub fn is_allowed(headers: &HeaderMap, allowed: &[String]) -> bool {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let Some(origin) = origins.next() else { return true };
    if origins.next().is_some() {
        return false;
    }
    let Some(origin) = origin.to_str().ok().and_then(|o| parse(o).ok()) else { return false };
    if allowed.contains(&origin) {
        return true;
    }
    // The Host header has no scheme, so read it under the one of the origin: a
    // default port may be left out on either side.
    let (scheme, _) = origin.split_once("://").unwrap_or_default();
    headers.get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .and_then(|host| parse(&format!("{scheme}://{host}")).ok())
        .is_some_and(|host| host == origin)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(origin: Option<&str>, host: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, host.parse().unwrap());
        if let Some(origin) = origin { h.insert(header::ORIGIN, origin.parse().unwrap()); }
        h
    }

    #[test]
    fn only_a_foreign_origin_is_refused() {
        let cases: &[(Option<&str>, &str, bool)] = &[
            (None, "192.168.1.10:5580", true),
            (Some("http://192.168.1.10:5580"), "192.168.1.10:5580", true),
            (Some("http://Matter.local:5580"), "matter.LOCAL:5580", true),
            (Some("http://[fd12::5]:5580"), "[fd12::5]:5580", true),
            // Behind a TLS proxy: neither side spells out the default port.
            (Some("https://matter.example"), "matter.example", true),
            (Some("https://matter.example"), "matter.example:443", true),
            (Some("https://matter.example"), "matter.example:80", false),
            (Some("http://evil.example"), "192.168.1.10:5580", false),
            (Some("http://192.168.1.10:8123"), "192.168.1.10:5580", false),
            (Some("http://192.168.1.10:5580.evil.example"), "192.168.1.10:5580", false),
            (Some("null"), "192.168.1.10:5580", false),
            (Some(""), "192.168.1.10:5580", false),
        ];
        for (origin, host, expected) in cases {
            assert_eq!(is_allowed(&headers(*origin, host), &[]), *expected, "{origin:?} on {host}");
        }

        let mut two = headers(Some("http://a:1"), "a:1");
        two.append(header::ORIGIN, "http://evil.example".parse().unwrap());
        assert!(!is_allowed(&two, &[]));
        let mut no_host = headers(Some("http://a:1"), "a:1");
        no_host.remove(header::HOST);
        assert!(!is_allowed(&no_host, &[]));
    }

    #[test]
    fn a_listed_origin_is_allowed_exactly() {
        let allowed = [parse("http://HA.local:8123/").unwrap(), parse("https://ha.example:443").unwrap()];
        let ok = |origin| is_allowed(&headers(Some(origin), "192.168.1.10:5580"), &allowed);
        assert!(ok("http://ha.local:8123"));
        assert!(ok("https://ha.example"));
        assert!(!ok("https://ha.local:8123"));
        assert!(!ok("http://ha.local"));
        assert!(!ok("http://ha.local:81230"));
    }

    #[test]
    fn values_that_can_never_match_do_not_parse() {
        for bad in ["", "*", "ha.local", "ha.local:8123", "http://", "http://ha.local/path", "http://*", "null"] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }
}
