//! Canonical path and SBPL quoting helpers for `app_sandbox`.

use std::path::{Path, PathBuf};

pub(super) fn canonical_path(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    let mut missing = Vec::new();
    let mut cur = path;
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            missing.push(name);
        }
        if let Ok(mut real) = std::fs::canonicalize(parent) {
            for comp in missing.into_iter().rev() {
                real.push(comp);
            }
            return real;
        }
        cur = parent;
    }
    path.to_path_buf()
}

#[cfg(target_os = "macos")]
pub(super) fn quote(path: &Path) -> String {
    let text = path.to_string_lossy();
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

#[cfg(target_os = "macos")]
pub(super) fn regex_escape_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    let mut out = String::with_capacity(text.len() + 8);
    for ch in text.chars() {
        if matches!(
            ch,
            '\\' | '.'
                | '+'
                | '*'
                | '?'
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '^'
                | '$'
                | '|'
                | '"'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}
