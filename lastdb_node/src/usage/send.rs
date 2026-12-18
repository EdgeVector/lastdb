//! The detached send. One thread per event, a 2 s cap, no retry, no logging.

use super::SEND_TIMEOUT;
use crate::profile::endpoints::{cloud_api_url_for, Environment};
use std::sync::mpsc::{self, Receiver};
use std::sync::Mutex;
use std::time::Instant;
use usage_events::PropValue;

static PENDING: Mutex<Vec<(Instant, Receiver<()>)>> = Mutex::new(Vec::new());

/// Resolve the loopback-only capture once. Invalid overrides never fall
/// back to the public endpoint, and setup and send use the same decision.
enum Destination {
    Cloud,
    Local(String),
    Disabled,
}

fn destination() -> &'static Destination {
    static DEST: std::sync::OnceLock<Destination> = std::sync::OnceLock::new();
    DEST.get_or_init(|| {
        let Some(value) = std::env::var_os("LASTDB_USAGE_BASE_URL") else {
            return Destination::Cloud;
        };
        let Some(url) = value.to_str().and_then(local_url) else {
            return Destination::Disabled;
        };
        Destination::Local(url)
    })
}

fn local_url(value: &str) -> Option<String> {
    let mut url = reqwest::Url::parse(value.trim()).ok()?;
    if url.scheme() != "http"
        || !matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
    {
        return None;
    }
    if url.host_str() == Some("localhost") {
        url.set_host(Some("127.0.0.1")).ok()?;
    }
    Some(url.origin().ascii_serialization())
}

pub(super) fn local_capture() -> bool {
    matches!(destination(), Destination::Local(_))
}

pub(super) fn disabled() -> bool {
    matches!(destination(), Destination::Disabled)
}

fn base_url(env: Environment) -> Option<String> {
    match destination() {
        Destination::Disabled => None,
        Destination::Local(url) => Some(url.clone()),
        Destination::Cloud => {
            let url = cloud_api_url_for(env);
            (!url.is_empty()).then(|| url.trim_end_matches('/').to_owned())
        }
    }
}

fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        _ => "x86_64",
    }
}

/// `(os, major version)`; the major is 0 when it cannot be read.
fn os_info() -> (&'static str, u64) {
    let major = |text: &str| {
        text.trim()
            .trim_matches('"')
            .split('.')
            .next()
            .and_then(|m| m.parse().ok())
            .unwrap_or(0)
    };
    if cfg!(target_os = "macos") {
        let out = std::process::Command::new("sw_vers")
            .arg("-productVersion")
            .output()
            .ok();
        let text = out.map(|o| String::from_utf8_lossy(&o.stdout).into_owned());
        return ("macos", text.map_or(0, |t| major(&t)));
    }
    let release = std::fs::read_to_string("/etc/os-release").unwrap_or_default();
    let id = release
        .lines()
        .find_map(|l| l.strip_prefix("VERSION_ID="))
        .map_or(0, major);
    ("linux", id)
}

fn channel(version: &str) -> &'static str {
    let plain = version
        .split('.')
        .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    if version.contains("-nightly.") {
        "nightly"
    } else if plain {
        "stable"
    } else {
        "dev"
    }
}

pub(super) fn development_build() -> bool {
    channel(crate::version::build_version()) == "dev"
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0))
}

/// The envelope fields of this process, for the checkout request (see [`super::checkout_link`]).
pub(super) fn link(install_id: String) -> lastdb_cloud_api::auth::UsageLink {
    let version = crate::version::build_version();
    let (os, os_major) = os_info();
    lastdb_cloud_api::auth::UsageLink {
        install_id,
        version: version.to_owned(),
        channel: channel(version).to_owned(),
        os: os.to_owned(),
        os_major,
        arch: arch().to_owned(),
    }
}

fn post(base: &str, install_id: &str, event: &str, props: &[(String, PropValue)]) -> Option<()> {
    let version = crate::version::build_version();
    let (os, os_major) = os_info();
    let env = usage_events::Envelope {
        install_id,
        ts_ms: now_ms(),
        version,
        channel: channel(version),
        os,
        os_major,
        arch: arch(),
    };
    let pairs: Vec<(&str, PropValue)> =
        props.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    let body = usage_events::build(&env, event, &pairs).ok()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    rt.block_on(async {
        // trace-egress: public — anonymous usage event; no account, no node key, no trace headers.
        let builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        let builder = if local_capture() {
            builder.no_proxy()
        } else {
            builder
        };
        let client = builder
            .timeout(SEND_TIMEOUT)
            .user_agent(concat!("lastdb/", env!("CARGO_PKG_VERSION")))
            .build()
            .ok()?;
        // The answer is ignored on purpose.
        let _ = client
            .post(format!("{base}{}", lastdb_cloud_api::auth::USAGE_PATH))
            .json(&body)
            .send()
            .await;
        Some(())
    })
}

pub(super) fn spawn(
    env: Environment,
    install_id: String,
    event: String,
    props: Vec<(String, PropValue)>,
) {
    let Some(base) = base_url(env) else {
        return;
    };
    let (tx, rx) = mpsc::channel();
    let started = Instant::now();
    let spawned = std::thread::Builder::new()
        .name("usage-ping".into())
        .spawn(move || {
            let _ = post(&base, &install_id, &event, &props);
            let _ = tx.send(());
        });
    if spawned.is_ok() {
        if let Ok(mut pending) = PENDING.lock() {
            pending.push((started, rx));
        }
    }
}

/// Wait for the events still in flight, at most [`SEND_TIMEOUT`] after each began.
/// Call once before a short-lived process exits.
pub fn finish() {
    let pending = PENDING
        .lock()
        .map(|mut p| std::mem::take(&mut *p))
        .unwrap_or_default();
    for (started, rx) in pending {
        let left = SEND_TIMEOUT.saturating_sub(started.elapsed());
        let _ = rx.recv_timeout(left);
    }
}
