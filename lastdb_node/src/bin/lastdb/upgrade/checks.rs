//! The checks a staged pair passes before it is installed. Hashes and sizes come
//! first. On macOS the code signature and notarization pass before any downloaded
//! binary runs; then `--version`, then the home format (design section 8, step 2).

use std::fs::{self, File};
use std::io::Read as _;
use std::path::Path;
use std::time::Duration;

use disk_format::versions::read_home_marker;
use fold_db::storage::disk_pack::{HOME_FORMAT_FILE, RETIRED_NODE_MARKER};
use sha2::{Digest as _, Sha256};

use super::list::Release;
use super::procs;
use super::stage::{refused, StageError};
use super::state::valid_version_dir;

pub(super) fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = File::open(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(fold_db::hex::hex_lower(hasher.finalize()))
}

/// The two binaries are regular files with the listed size and hash.
pub(super) fn check_binaries(dir: &Path, release: &Release) -> Result<(), StageError> {
    for binary in &release.binaries {
        let path = dir.join(&binary.name);
        let meta = fs::symlink_metadata(&path)
            .map_err(|e| refused(format!("{} is missing: {e}", binary.name)))?;
        if !meta.is_file() || meta.len() != binary.size {
            return Err(refused(format!(
                "{} is not a regular file of the listed size",
                binary.name
            )));
        }
        if sha256_file(&path).map_err(StageError::Refused)? != binary.sha256 {
            return Err(refused(format!(
                "{} does not match its listed hash",
                binary.name
            )));
        }
    }
    Ok(())
}

/// The archive holds exactly `lastdb` and `lastdbd`, as top-level names.
pub(super) fn check_archive_listing(archive: &Path) -> Result<(), StageError> {
    let archive_text = archive
        .to_str()
        .ok_or_else(|| refused("archive path is not UTF-8"))?;
    let out = procs::run(
        Path::new("/usr/bin/tar"),
        &["-tzf", archive_text],
        Duration::from_secs(120),
    )
    .map_err(StageError::Refused)?;
    if !out.ok {
        return Err(refused(format!(
            "the archive cannot be read: {}",
            out.stderr.trim()
        )));
    }
    let mut names: Vec<String> = out
        .stdout_text()
        .lines()
        .map(|l| l.trim().trim_start_matches("./").to_owned())
        .filter(|l| !l.is_empty())
        .collect();
    names.sort();
    if names != ["lastdb", "lastdbd"] {
        return Err(refused("the archive must hold exactly lastdb and lastdbd"));
    }
    Ok(())
}

fn team_identifier(detail: &str) -> Option<&str> {
    detail
        .lines()
        .find_map(|line| line.trim().strip_prefix("TeamIdentifier="))
        .map(str::trim)
        .filter(|id| !id.is_empty() && *id != "not set")
}

fn expected_team_identifier() -> Option<String> {
    if let Some(pinned) = option_env!("LASTDB_APPLE_TEAM_ID")
        .map(str::trim)
        .filter(|id| !id.is_empty())
    {
        return Some(pinned.to_owned());
    }
    let exe = std::env::current_exe().ok()?;
    let text = exe.to_str()?;
    let detail = procs::run(
        Path::new("/usr/bin/codesign"),
        &["-dvv", text],
        Duration::from_secs(15),
    )
    .ok()?;
    if !detail.ok || !detail.stderr.contains("Authority=Developer ID Application") {
        return None;
    }
    team_identifier(&detail.stderr).map(str::to_owned)
}

fn verify_team(
    name: &str,
    detail: &str,
    expected_team: Option<&str>,
    pair_team: &mut Option<String>,
) -> Result<(), StageError> {
    let Some(team) = team_identifier(detail) else {
        return Err(refused(format!("{name} has no Apple TeamIdentifier")));
    };
    if let Some(expected) = expected_team {
        if team != expected {
            return Err(refused(format!(
                "{name} is signed by Apple team {team}, expected {expected}"
            )));
        }
    }
    if let Some(prev) = pair_team.as_deref() {
        if prev != team {
            return Err(refused(format!(
                "lastdb and lastdbd are signed by different Apple teams ({prev} vs {team})"
            )));
        }
    } else {
        *pair_team = Some(team.to_owned());
    }
    Ok(())
}

/// Developer ID signature, Apple TeamIdentifier pin, then notarization. A `--pair` is only
/// code-sign verified: a local build is not notarized.
pub(super) fn check_code_signature(dir: &Path, notarized: bool) -> Result<(), StageError> {
    if !cfg!(target_os = "macos") {
        return Ok(());
    }
    let expected_team = if notarized {
        expected_team_identifier()
    } else {
        None
    };
    let mut pair_team: Option<String> = None;
    for name in ["lastdb", "lastdbd"] {
        let path = dir.join(name);
        let text = path.to_str().ok_or_else(|| refused("path is not UTF-8"))?;
        let verify = procs::run(
            Path::new("/usr/bin/codesign"),
            &["--verify", "--strict", text],
            Duration::from_secs(60),
        )
        .map_err(StageError::Refused)?;
        if !verify.ok {
            return Err(refused(format!("{name} fails codesign --verify --strict")));
        }
        if !notarized {
            continue;
        }
        let detail = procs::run(
            Path::new("/usr/bin/codesign"),
            &["-dvv", text],
            Duration::from_secs(60),
        )
        .map_err(StageError::Refused)?;
        if !detail.stderr.contains("Authority=Developer ID Application") {
            return Err(refused(format!("{name} is not signed with a Developer ID")));
        }
        verify_team(
            name,
            &detail.stderr,
            expected_team.as_deref(),
            &mut pair_team,
        )?;
        // `--type execute` only assesses app bundles and rejects every bare Mach-O ("does
        // not seem to be an app"); `--type open` with the primary-signature context assesses
        // the binary itself and names the notarization as its source.
        let assess = procs::run(
            Path::new("/usr/sbin/spctl"),
            &[
                "--assess",
                "--type",
                "open",
                "--context",
                "context:primary-signature",
                "-vv",
                text,
            ],
            Duration::from_secs(120),
        )
        .map_err(StageError::Transient)?;
        if !assess.ok || !assess.stderr.contains("source=Notarized Developer ID") {
            let stderr = assess.stderr.trim();
            if spctl_is_transient(stderr) {
                return Err(StageError::Transient(format!(
                    "{name} notarization check failed transiently (spctl --assess: {stderr})"
                )));
            }
            return Err(refused(format!(
                "{name} is not notarized (spctl --assess: {stderr})"
            )));
        }
    }
    Ok(())
}

fn spctl_is_transient(stderr: &str) -> bool {
    if stderr.is_empty() {
        return true;
    }
    let lower = stderr.to_ascii_lowercase();
    let hard_rejection = lower.contains("unnotarized")
        || lower.contains("no usable signature")
        || lower.contains("invalid signature")
        || lower.contains("revoked")
        || lower.contains("not signed");
    if hard_rejection {
        return false;
    }
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("network")
        || lower.contains("connection")
        || lower.contains("offline")
        || lower.contains("temporarily unavailable")
        || lower.contains("could not connect")
        || lower.contains("unable to contact")
        || lower.contains("service unavailable")
        || lower.contains("syspolicyd")
        || lower.contains("interrupted")
}

/// `build` as the daemon reports it equals the list version, up to a suffix after a
/// space, a plus or an opening bracket.
pub(super) fn build_matches(build: &str, version: &str) -> bool {
    build
        .split(|c: char| c.is_whitespace() || c == '+' || c == '(')
        .next()
        == Some(version)
}

/// Both binaries report the version. Returns it.
pub(super) fn check_versions(dir: &Path, expect: Option<&str>) -> Result<String, StageError> {
    let daemon = procs::version_word(&dir.join("lastdbd")).map_err(StageError::Refused)?;
    let cli = procs::version_word(&dir.join("lastdb")).map_err(StageError::Refused)?;
    if daemon != cli {
        return Err(refused(format!(
            "lastdb reports {cli} but lastdbd reports {daemon}"
        )));
    }
    if let Some(version) = expect {
        if !build_matches(&daemon, version) {
            return Err(refused(format!(
                "the pair reports version {daemon}, not the listed {version}"
            )));
        }
    }
    if !valid_version_dir(&daemon) {
        return Err(refused(
            "the pair reports a version that cannot name a folder",
        ));
    }
    Ok(daemon)
}

fn read_marker(path: &Path) -> Result<Option<Vec<u8>>, StageError> {
    match fs::read(path) {
        Ok(have) => Ok(Some(have)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(refused(format!(
            "cannot read the home format marker {}: {e}",
            path.display()
        ))),
    }
}

/// The home markers of every store of the home. A store of format 24 or older holds its
/// number in the retired marker, which is refused.
fn collect_markers(home: &Path) -> Result<Vec<Vec<u8>>, StageError> {
    let retired = || {
        refused(
            "this home is of an older home format, which no build of this line opens. Copy it once into a new home with `lastdb home` of the new build: https://github.com/EdgeVector/lastdb/blob/main/docs/home-format-change.md",
        )
    };
    if read_marker(&home.join("data").join(RETIRED_NODE_MARKER))?.is_some() {
        return Err(retired());
    }
    let mut markers = Vec::new();
    let dbs = home.join("databases");
    let entries = match fs::read_dir(&dbs) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(markers),
        Err(e) => {
            return Err(refused(format!(
                "cannot read databases folder {}: {e}",
                dbs.display()
            )));
        }
    };
    for entry in entries {
        let entry = entry.map_err(|e| refused(format!("cannot read databases entry: {e}")))?;
        if entry.path().is_dir() {
            let data = entry.path().join("data");
            if read_marker(&data.join(RETIRED_NODE_MARKER))?.is_some() {
                return Err(retired());
            }
            if let Some(have) = read_marker(&data.join(HOME_FORMAT_FILE))? {
                markers.push(have);
            }
        }
    }
    Ok(markers)
}

/// The build opens every store of the home: its home format (`lastdbd
/// --accepted-home-format`) is at least the `min_reader` of every home marker, and its
/// published `min_reader` is at most each store's `writer` (the home still holds that
/// shape; a raised minimum reader is a `lastdb home` move). A home with no marker anywhere
/// has never started, so there is nothing to compare. A marker that cannot be read or is
/// not the marker form is refused: the check is never skipped on a home that has one.
pub(super) fn check_home_format(dir: &Path, home: &Path) -> Result<(), StageError> {
    // A compatible store format alone cannot resume a direct upload queue.
    // Check the verified candidate while the current service is still running.
    if !matches!(home.join(lastdb_node::host::R2_MODE).symlink_metadata(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound)
    {
        let support = procs::run(
            &dir.join("lastdbd"),
            &["--supports-direct-r2-dev"],
            Duration::from_secs(15),
        )
        .map_err(StageError::Refused)?;
        if !support.ok {
            return Err(refused(
                "this home requires a signed DEV release supporting direct R2",
            ));
        }
    }
    let markers = collect_markers(home)?;
    let received = home
        .join("received-databases")
        .try_exists()
        .map_err(|e| refused(format!("cannot inspect the old received databases: {e}")))?;
    if received {
        return Err(refused(
            "this home holds the retired received-databases folder of an older home format. Copy it once into a new home with `lastdb home` of the new build: https://github.com/EdgeVector/lastdb/blob/main/docs/home-format-change.md",
        ));
    }
    if markers.is_empty() {
        return Ok(());
    }
    let out = procs::run(
        &dir.join("lastdbd"),
        &["--accepted-home-format"],
        Duration::from_secs(15),
    )
    .map_err(StageError::Refused)?;
    let accepted = if out.ok {
        super::accepted_home::parse_accepted_home(&out.stdout)
    } else {
        None
    };
    let Some(accepted) = accepted else {
        return Err(refused(
            "this build cannot say which home format it opens (`--accepted-home-format` printed no `format=<n>`); it is refused",
        ));
    };
    for have in markers {
        let Some(marker) = read_home_marker(&have) else {
            return Err(refused(
                "a home marker of this home is not `writer=<n>` and `min_reader=<n>`: the home is of an older home format or damaged, and this home is unchanged. Copy it once into a new home with `lastdb home` of the new build: https://github.com/EdgeVector/lastdb/blob/main/docs/home-format-change.md",
            ));
        };
        if !marker.opened_by(accepted.format) {
            return Err(refused(format!(
                "this home needs home format {} or newer and this build is home format {}; it would misread the home, so it is refused and this home is unchanged",
                marker.min_reader, accepted.format
            )));
        }
        if marker.writer < accepted.min_reader {
            return Err(refused(format!(
                "this build stores home format {} or newer and this home is home format {}; a release that raises the minimum reader is never an upgrade. Copy this home once into a new home with `lastdb home` of the new build: https://github.com/EdgeVector/lastdb/blob/main/docs/home-format-change.md",
                accepted.min_reader, marker.writer
            )));
        }
    }
    Ok(())
}
