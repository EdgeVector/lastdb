//! One place that turns a failed HTTP send into a message a person can act on.
//!
//! reqwest reports every transport failure as "error sending request", and the
//! useful cause sits several `source()` levels down. This module walks that
//! chain, names the host and the kind of failure, and says whether the request
//! can have reached the server.

use std::error::Error;

/// Appended to a message when the request never left this machine, so the
/// server cannot have acted on it. Callers use it to choose careful wording.
pub const REQUEST_NOT_SENT: &str = "The request did not reach the server.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetKind {
    Dns,
    ConnectRefused,
    Timeout,
    Tls,
    Other,
}

fn chain_text(e: &reqwest::Error) -> String {
    let mut out = e.to_string().to_lowercase();
    let mut cur: Option<&(dyn Error + 'static)> = e.source();
    while let Some(err) = cur {
        out.push_str(" | ");
        out.push_str(&err.to_string().to_lowercase());
        cur = err.source();
    }
    out
}

pub fn classify(e: &reqwest::Error) -> NetKind {
    let text = chain_text(e);
    let has = |needles: &[&str]| needles.iter().any(|n| text.contains(n));
    if has(&[
        "dns error",
        "failed to lookup address",
        "name or service not known",
        "nodename nor servname",
        "no such host",
        "temporary failure in name resolution",
    ]) {
        NetKind::Dns
    } else if has(&[
        "certificate",
        "handshake",
        "tls alert",
        "fatal alert",
        "ssl",
        "invalid peer",
    ]) {
        NetKind::Tls
    } else if e.is_timeout() || has(&["timed out", "deadline has elapsed"]) {
        NetKind::Timeout
    } else if has(&["connection refused"]) {
        NetKind::ConnectRefused
    } else {
        NetKind::Other
    }
}

/// True when the failure happened before any request bytes were sent: name
/// lookup, TCP connect (refused or timed out) or the TLS handshake.
pub fn request_not_sent(e: &reqwest::Error) -> bool {
    e.is_connect()
        || e.is_builder()
        || matches!(
            classify(e),
            NetKind::Dns | NetKind::ConnectRefused | NetKind::Tls
        )
}

/// The host of `url_hint` (a full URL), else the error's own URL, else the hint as given.
fn host_of(e: &reqwest::Error, url_hint: &str) -> String {
    reqwest::Url::parse(url_hint)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .or_else(|| e.url().and_then(|u| u.host_str().map(str::to_owned)))
        .unwrap_or_else(|| url_hint.to_owned())
}

/// A short, actionable message: the host, the kind of failure and the next step.
pub fn describe(e: &reqwest::Error, url_hint: &str) -> String {
    let host = host_of(e, url_hint);
    let kind = classify(e);
    let what = match kind {
        NetKind::Dns => format!("cannot reach {host}: DNS lookup failed"),
        NetKind::ConnectRefused => format!("cannot reach {host}: connection refused"),
        NetKind::Timeout if request_not_sent(e) => {
            format!("cannot reach {host}: connection timed out")
        }
        NetKind::Timeout => format!("{host} did not answer in time (timeout)"),
        NetKind::Tls => format!("cannot reach {host}: TLS or certificate error"),
        NetKind::Other if request_not_sent(e) => format!("cannot reach {host}: connect failed"),
        NetKind::Other => format!("request to {host} failed"),
    };
    let tail = if request_not_sent(e) {
        format!(" {REQUEST_NOT_SENT}")
    } else {
        String::new()
    };
    let advice = if kind == NetKind::Tls {
        "Check your system clock and network (a proxy or captive portal can break TLS), then retry."
    } else {
        "Check your network connection, then retry."
    };
    format!("{what}.{tail} {advice}")
}

/// A `map_err` closure: `"<what> failed: <describe>"`, for a request to `url`.
pub fn context<'a>(
    what: &'a str,
    url: &'a impl AsRef<str>,
) -> impl FnOnce(reqwest::Error) -> String + 'a {
    move |e| format!("{what} failed: {}", describe(&e, url.as_ref()))
}
