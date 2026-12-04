//! Code-derived labels for an event: the callsite and a fault code.
//!
//! Both come from the program, never from data: the callsite is the module, file name and
//! line of the `tracing` macro, and a fault code is a short lowercase identifier. Sentry
//! events (`fault`) and the daemon's private log format (`lastdbd`) use these same rules, so a
//! log line and a fault event name a problem the same way and neither carries a message.

use std::path::Path;

use tracing::field::{Field, Visit};
use tracing::{Event, Metadata};

/// `module::file.rs:line` of the event's macro. The file is its name only, without a directory.
pub fn location(meta: &Metadata<'_>) -> String {
    let file = meta.file().map_or("unknown", file_name);
    let line = meta.line().unwrap_or(0);
    let func = meta.module_path().unwrap_or("unknown");
    format!("{func}::{file}:{line}")
}

/// The last component of a source path.
pub fn file_name(path: &str) -> &str {
    Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(path)
}

/// `s` as a fault code: 1 to 96 bytes of `a-z 0-9 _ . -`, starting with a letter or digit.
pub fn fault_ident(s: &str) -> Option<String> {
    let s = s.trim();
    if s.is_empty() || s.len() > 96 {
        return None;
    }
    let ok = s.bytes().all(|b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.' || b == b'-'
    }) && s
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    ok.then(|| s.to_owned())
}

/// True when `name` is a field that carries an event's fault code.
pub fn is_code_field(name: &str) -> bool {
    matches!(name, "fault_code" | "error_code")
}

/// The fault code an event sets in `fault_code` or `error_code`, when it is a valid one.
pub fn event_fault_code(event: &Event<'_>) -> Option<String> {
    #[derive(Default)]
    struct Code(Option<String>);
    impl Visit for Code {
        fn record_str(&mut self, f: &Field, value: &str) {
            if is_code_field(f.name()) {
                if let Some(code) = fault_ident(value) {
                    self.0 = Some(code);
                }
            }
        }
        fn record_debug(&mut self, f: &Field, value: &dyn std::fmt::Debug) {
            if is_code_field(f.name()) {
                if let Some(code) = fault_ident(format!("{value:?}").trim_matches('"')) {
                    self.0 = Some(code);
                }
            }
        }
    }
    let mut code = Code::default();
    event.record(&mut code);
    code.0
}
