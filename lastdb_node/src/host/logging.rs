//! Daemon event formatting and stdio log file rotation.
//!
//! Each line carries timestamp, severity and category. WARN and ERROR lines also
//! carry the event's message and `error` field, escaped onto one line and cut at
//! 2 KiB, so a failure in the log says what failed. INFO and lower lines carry no
//! text.

#[cfg(target_os = "macos")]
use std::ffi::CStr;
use std::fmt;
use std::io;
use std::os::fd::RawFd;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

struct PrivateFormat;

#[derive(Default)]
struct Metrics {
    nums: Vec<(&'static str, u64)>,
    category: Option<String>,
}

impl Visit for Metrics {
    fn record_u64(&mut self, f: &Field, v: u64) {
        if matches!(f.name(), "workers" | "queue_capacity") {
            self.nums.push((f.name(), v));
        }
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        if let Ok(v) = u64::try_from(v) {
            self.record_u64(f, v);
        }
    }
    fn record_str(&mut self, f: &Field, value: &str) {
        if f.name() == "category" && publish_category_allowed(value) {
            self.category = Some(value.to_owned());
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}

/// The words of a WARN or ERROR event: its message and its `error` field.
///
/// INFO and lower events keep severity and category only. Fault reports to Sentry
/// stay on their own allowlist and never carry this text.
#[derive(Default)]
struct Text {
    message: Option<String>,
    error: Option<String>,
}

const TEXT_MAX_BYTES: usize = 2048;

impl Text {
    fn put(&mut self, f: &Field, value: String) {
        match f.name() {
            "message" => self.message = Some(value),
            "error" => self.error = Some(value),
            _ => {}
        }
    }

    fn write_to(&self, w: &mut Writer<'_>) -> fmt::Result {
        for (name, value) in [("message", &self.message), ("error", &self.error)] {
            if let Some(value) = value.as_deref().filter(|v| !v.is_empty()) {
                write!(w, " {name}={:?}", bounded(value))?;
            }
        }
        Ok(())
    }
}

impl Visit for Text {
    fn record_str(&mut self, f: &Field, value: &str) {
        self.put(f, value.to_owned());
    }
    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        self.put(f, format!("{value:?}"));
    }
}

/// Cut `value` to at most [`TEXT_MAX_BYTES`] on a character boundary.
fn bounded(value: &str) -> &str {
    if value.len() <= TEXT_MAX_BYTES {
        return value;
    }
    let mut end = TEXT_MAX_BYTES;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn publish_category_allowed(value: &str) -> bool {
    let (head, tail) = match value.split_once(':') {
        Some((head, tail)) => (head, Some(tail)),
        None => (value, None),
    };
    if !matches!(head, "confirmed" | "refused" | "unconfirmed") {
        return false;
    }
    match tail {
        None => true,
        Some(tail) => {
            let http =
                (3..=5).contains(&tail.len()) && tail.bytes().all(|byte| byte.is_ascii_digit());
            let word = (1..=40).contains(&tail.len())
                && tail
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte == b'_');
            http || word
        }
    }
}

impl<S, N> FormatEvent<S, N> for PrivateFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _: &FmtContext<'_, S, N>,
        mut w: Writer<'_>,
        ev: &Event<'_>,
    ) -> fmt::Result {
        let meta = ev.metadata();
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let mut metrics = Metrics::default();
        if matches!(meta.target(), "lastdbd" | "lastdbd::log_sync") {
            ev.record(&mut metrics);
        }
        let saved = metrics.category.take();
        let cat = if meta.target() == "lastdb_node::cloud" {
            "cloud"
        } else if meta.target() == "lastdbd::log_sync" {
            saved.as_deref().unwrap_or("daemon")
        } else {
            "daemon"
        };
        write!(w, "timestamp={ts} severity={} category={cat}", meta.level())?;
        if meta.target() == "lastdbd" {
            for (name, value) in metrics.nums {
                write!(w, " {name}={value}")?;
            }
        }
        if matches!(*meta.level(), Level::WARN | Level::ERROR) {
            let mut text = Text::default();
            ev.record(&mut text);
            text.write_to(&mut w)?;
        }
        writeln!(w)
    }
}

pub fn init_daemon_logging(
    home: &Path,
) -> Result<observability::layers::error::SentryGuard, observability::ObsError> {
    let rot_on = !matches!(
        std::env::var("LASTDBD_STDIO_LOG_ROTATION").ok().as_deref(),
        Some("0" | "false" | "FALSE" | "off" | "OFF")
    );
    let max = fold_db::env_flag::var_or("LASTDBD_STDIO_LOG_MAX_BYTES", 10 * 1024 * 1024u64);
    if rot_on && max > 0 {
        let keep = fold_db::env_flag::var_or("LASTDBD_STDIO_LOG_KEEP", 5usize);
        let iv = Duration::from_secs(
            fold_db::env_flag::var_or("LASTDBD_STDIO_LOG_CHECK_SECONDS", 60u64).max(1),
        );
        for fd in [libc::STDOUT_FILENO, libc::STDERR_FILENO] {
            if let Some(p) = fd_regular_file_path(fd) {
                std::thread::spawn(move || loop {
                    let _ = rotate_fd_if_needed(fd, &p, max, keep);
                    std::thread::sleep(iv);
                });
            }
        }
    }
    observability::set_service_name("lastdbd");
    let filter = std::env::var("RUST_LOG")
        .ok()
        .and_then(|v| tracing_subscriber::EnvFilter::try_new(v.trim()).ok())
        .unwrap_or_else(|| tracing_subscriber::EnvFilter::new("info"));
    let (err_layer, guard) = observability::layers::error::build_user_error_layer(Some(home))?;
    let fmt = tracing_subscriber::fmt::layer()
        .with_writer(io::stderr)
        .with_ansi(false)
        .event_format(PrivateFormat);
    tracing_subscriber::registry()
        .with(filter)
        .with(fmt)
        .with(err_layer)
        .init();
    Ok(guard)
}

fn rotate_fd_if_needed(fd: RawFd, path: &Path, max: u64, keep: usize) -> io::Result<()> {
    let meta = std::fs::metadata(path)?;
    if !meta.is_file() || meta.len() <= max {
        return Ok(());
    }
    let name = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .unwrap_or("lastdbd.log");
    let rot = |i: usize| path.with_file_name(format!("{name}.{i}"));
    if keep > 0 {
        match std::fs::remove_file(rot(keep)) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        for i in (2..=keep).rev().filter(|&i| rot(i - 1).exists()) {
            std::fs::rename(rot(i - 1), rot(i))?;
        }
        std::fs::copy(path, rot(1))?;
        std::fs::set_permissions(rot(1), meta.permissions())?;
    }
    // SAFETY: `fd` is one of this process's stdio descriptors; `ftruncate` and `lseek` do not consume it.
    if unsafe { libc::ftruncate(fd, 0) } != 0 || unsafe { libc::lseek(fd, 0, libc::SEEK_SET) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn fd_regular_file_path(fd: RawFd) -> Option<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        let mut buf = [0 as libc::c_char; libc::MAXPATHLEN as usize];
        // SAFETY: `buf` is a writable MAXPATHLEN buffer as required by F_GETPATH.
        if unsafe { libc::fcntl(fd, libc::F_GETPATH, buf.as_mut_ptr()) } == 0 {
            // SAFETY: F_GETPATH writes a NUL-terminated path into `buf` on success.
            let p = PathBuf::from(
                unsafe { CStr::from_ptr(buf.as_ptr()) }
                    .to_string_lossy()
                    .into_owned(),
            );
            if std::fs::metadata(&p).is_ok_and(|m| m.is_file()) {
                return Some(p);
            }
        }
    }
    [format!("/dev/fd/{fd}"), format!("/proc/self/fd/{fd}")]
        .into_iter()
        .filter_map(|c| std::fs::read_link(c).ok())
        .find(|p| std::fs::metadata(p).is_ok_and(|m| m.is_file()))
}
