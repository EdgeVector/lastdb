//! Pure presigned URL and header validation rules shared by every relay client.
//!
//! No I/O and no DNS resolution: runtime DNS-rebinding guards in `relay_transfer` pair these
//! rules (`loopback_relay_host`, `strip_ipv6_brackets`, `is_forbidden_ip`) with a custom
//! `reqwest::dns::Resolve` implementation.

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::collections::BTreeMap;

use url::Url;

use crate::{MAX_HEADER_NAME_BYTES, MAX_HEADER_VALUE_BYTES, MAX_PRESIGNED_HEADERS};

/// Extract the lowercase bare host of `relay_base` when the relay itself is configured on a
/// loopback host (`localhost`, `localhost.`, or a loopback IP literal).
#[must_use]
pub fn loopback_relay_host(relay_base: &str) -> Option<String> {
    let base = Url::parse(relay_base).ok()?;
    if !matches!(base.scheme(), "http" | "https") {
        return None;
    }
    let bare = strip_ipv6_brackets(base.host_str()?);
    (is_localhost_domain(bare) || bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()))
        .then(|| bare.to_ascii_lowercase())
}

/// Reject a presigned upload or download URL that violates scheme, origin, or IP-range rules.
///
/// Plain `http://` is permitted only when `relay_base` itself is on loopback and `presigned_url`
/// shares its exact `(scheme, host, port)` origin (local `reference_relay`). Every other presigned
/// URL must use `https://`, carry no userinfo or fragment, and not target localhost or a
/// non-public IP literal.
///
/// # Errors
///
/// Returns a descriptive error string if any rule is violated.
pub fn validate_presigned_url(relay_base: &str, presigned_url: &str) -> Result<(), String> {
    let parsed = Url::parse(presigned_url)
        .map_err(|_| "relay returned an invalid presigned URL".to_owned())?;
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.fragment().is_some() {
        return Err("relay presigned URL carries credentials or a fragment".into());
    }
    let Some(raw_host) = parsed.host_str() else {
        return Err("relay presigned URL has no host".into());
    };
    if is_same_loopback_origin(relay_base, &parsed) {
        return Ok(());
    }
    if parsed.scheme() != "https" {
        return Err("relay presigned URL must use https".into());
    }
    let bare = strip_ipv6_brackets(raw_host);
    if is_localhost_domain(bare) {
        return Err("relay presigned URL targets localhost".into());
    }
    if bare.parse::<IpAddr>().is_ok_and(is_forbidden_ip) {
        return Err("relay presigned URL targets a non-public IP address".into());
    }
    Ok(())
}

/// Validate relay-supplied presigned request headers against the count, length, syntax, and
/// forbidden-header denylist rules.
///
/// For uploads (`is_upload == true`), a relay-supplied `content-length` header is omitted because
/// the caller sets the exact byte length itself.
///
/// # Errors
///
/// Returns a descriptive error string when the header map violates any cap or denylist rule.
pub fn validate_presigned_headers(
    headers: &BTreeMap<String, String>,
    is_upload: bool,
) -> Result<Vec<(&str, &str)>, String> {
    if headers.len() > MAX_PRESIGNED_HEADERS {
        return Err("relay returned invalid presigned headers".into());
    }
    let mut out = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        if is_upload && name.eq_ignore_ascii_case("content-length") {
            continue;
        }
        if !is_allowed_header_name(name) || value.len() > MAX_HEADER_VALUE_BYTES {
            return Err(format!(
                "relay returned disallowed presigned header '{name}'"
            ));
        }
        if !is_valid_header_name_syntax(name) {
            return Err("relay returned an invalid presigned header name".into());
        }
        if !is_valid_header_value_syntax(value) {
            return Err("relay returned an invalid presigned header value".into());
        }
        out.push((name.as_str(), value.as_str()));
    }
    Ok(out)
}

/// Strip surrounding `[` and `]` brackets from an IPv6 host string, if present.
#[must_use]
pub fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

/// True for `localhost` or `localhost.` (ASCII case-insensitive).
#[must_use]
pub fn is_localhost_domain(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case("localhost.")
}

/// True for any IP address that must not be reached via a presigned URL outside a matching
/// loopback relay origin (loopback, unspecified, private, link-local, CGNAT, multicast,
/// broadcast, unique-local, and IPv4-mapped equivalents).
#[must_use]
pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

fn is_same_loopback_origin(relay_base: &str, parsed: &Url) -> bool {
    let Ok(base) = Url::parse(relay_base) else {
        return false;
    };
    if !matches!(base.scheme(), "http" | "https") || parsed.origin() != base.origin() {
        return false;
    }
    let Some(base_host) = base.host_str() else {
        return false;
    };
    let bare = strip_ipv6_brackets(base_host);
    is_localhost_domain(bare) || bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn is_forbidden_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    ip.is_loopback()
        || ip.is_unspecified()
        || octets[0] == 0
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_multicast()
        || ip.is_broadcast()
        // RFC 6598 carrier-grade NAT (100.64.0.0/10).
        || (octets[0] == 100 && (octets[1] & 0xc0) == 64)
}

fn is_forbidden_ipv6(ip: Ipv6Addr) -> bool {
    let seg0 = ip.segments()[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        // Link-local fe80::/10 and unique-local fc00::/7.
        || (seg0 & 0xffc0) == 0xfe80
        || (seg0 & 0xfe00) == 0xfc00
        || ip
            .to_ipv4_mapped()
            .or_else(|| ip.to_ipv4())
            .is_some_and(is_forbidden_ipv4)
}

fn is_allowed_header_name(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_HEADER_NAME_BYTES {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    if lower.starts_with("x-aws-ec2-metadata") {
        return false;
    }
    !matches!(
        lower.as_str(),
        "host"
            | "content-length"
            | "transfer-encoding"
            | "connection"
            | "keep-alive"
            | "upgrade"
            | "te"
            | "trailer"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "proxy-connection"
            | "cookie"
            | "metadata"
            | "metadata-flavor"
            | "x-google-metadata-request"
    )
}

fn is_valid_header_name_syntax(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn is_valid_header_value_syntax(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b == b'\t' || (0x20..=0x7e).contains(&b))
}
