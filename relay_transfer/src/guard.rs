//! Runtime DNS-rebinding guard and `reqwest` header conversion backed by
//! [`relay_protocol::presigned`].

use std::collections::BTreeMap;
use std::io;
use std::net::ToSocketAddrs;
use std::sync::Arc;

use reqwest::header::{HeaderName, HeaderValue};

pub use relay_protocol::presigned::validate_presigned_url;

struct PublicDnsResolver {
    loopback_host: Option<String>,
}

/// Build a `reqwest` DNS resolver that refuses any hostname resolving to a non-public IP address
/// (except the configured loopback relay's own host for local `reference_relay`). Because `reqwest`
/// connects directly to the returned addresses, there is no DNS-rebinding TOCTOU window.
#[must_use]
pub fn dns_resolver(relay_base: &str) -> Arc<dyn reqwest::dns::Resolve> {
    Arc::new(PublicDnsResolver {
        loopback_host: relay_protocol::presigned::loopback_relay_host(relay_base),
    })
}

fn dns_error(
    kind: io::ErrorKind,
    message: impl Into<String>,
) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(io::Error::new(kind, message.into()))
}

impl reqwest::dns::Resolve for PublicDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        let allow_loopback = self.loopback_host.as_deref().is_some_and(|allowed| {
            allowed.eq_ignore_ascii_case(relay_protocol::presigned::strip_ipv6_brackets(&host))
        });
        Box::pin(async move {
            let addrs = tokio::task::spawn_blocking(move || {
                (host.as_str(), 0)
                    .to_socket_addrs()
                    .map(Iterator::collect::<Vec<_>>)
            })
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(io::Error::other(format!("dns lookup task failed: {e}")))
            })?
            .map_err(|e| dns_error(e.kind(), e.to_string()))?;
            if addrs.is_empty() {
                return Err(dns_error(
                    io::ErrorKind::NotFound,
                    "presigned URL host resolved to no addresses",
                ));
            }
            if !allow_loopback
                && addrs
                    .iter()
                    .any(|addr| relay_protocol::presigned::is_forbidden_ip(addr.ip()))
            {
                return Err(dns_error(
                    io::ErrorKind::PermissionDenied,
                    "presigned URL resolved to a non-public IP address",
                ));
            }
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

/// Validate relay-supplied presigned request headers through [`relay_protocol::presigned`] and
/// convert them into `reqwest` header pairs.
///
/// # Errors
///
/// Returns a descriptive error string when the header map violates protocol caps, denylist rules,
/// or HTTP header syntax.
pub fn presigned_headers(
    headers: &BTreeMap<String, String>,
    is_upload: bool,
) -> Result<Vec<(HeaderName, HeaderValue)>, String> {
    let checked = relay_protocol::presigned::validate_presigned_headers(headers, is_upload)?;
    let mut out = Vec::with_capacity(checked.len());
    for (name, value) in checked {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| "relay returned an invalid presigned header name".to_owned())?;
        let header_value = HeaderValue::from_str(value)
            .map_err(|_| "relay returned an invalid presigned header value".to_owned())?;
        out.push((header_name, header_value));
    }
    Ok(out)
}
