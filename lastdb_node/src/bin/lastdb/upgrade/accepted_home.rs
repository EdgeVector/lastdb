//! Parse `lastdbd --accepted-home-format` stdout for the upgrade home-format check.

/// What a candidate build publishes: its home format and the minimum reader format of
/// homes it writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct AcceptedHome {
    pub(super) format: u32,
    pub(super) min_reader: u32,
}

/// Parse `format=<n>` and an optional `min_reader=<n>` line. An older build prints only
/// the format line; then `min_reader` equals `format`.
pub(super) fn parse_accepted_home(stdout: &[u8]) -> Option<AcceptedHome> {
    let text = std::str::from_utf8(stdout).ok()?.trim_end_matches('\n');
    let mut lines = text.lines();
    let format = keyed_u32(lines.next()?, "format")?;
    let min_reader = match lines.next() {
        Some(line) => keyed_u32(line, "min_reader")?,
        None => format,
    };
    if lines.next().is_some() || min_reader == 0 || min_reader > format {
        return None;
    }
    Some(AcceptedHome {
        format,
        min_reader,
    })
}

fn keyed_u32(line: &str, key: &str) -> Option<u32> {
    let digits = line.strip_prefix(&format!("{key}="))?;
    if digits.is_empty() || digits.starts_with('0') || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}
