//! Reserved command names and fixed-path `git` invocation for managed app installs.

use std::path::Path;
use std::process::Command;

/// Command names that managed apps may never shadow in `~/.local/bin` (checked
/// case-insensitively to account for macOS APFS default case-insensitive filesystems).
const RESERVED_COMMANDS: &[&str] = &[
    "lastdb",
    "lastdbd",
    "folddb",
    "host-track",
    "sh",
    "bash",
    "zsh",
    "dash",
    "env",
    "sudo",
    "su",
    "login",
    "ssh",
    "scp",
    "sftp",
    "ssh-agent",
    "ssh-keygen",
    "gpg",
    "gpg2",
    "git",
    "gh",
    "curl",
    "wget",
    "openssl",
    "security",
    "codesign",
    "spctl",
    "launchctl",
    "systemctl",
    "plistbuddy",
    "tar",
    "gzip",
    "gunzip",
    "unzip",
    "ditto",
    "shasum",
    "sha256sum",
    "id",
    "ps",
    "kill",
    "pkill",
    "find",
    "touch",
    "rm",
    "mv",
    "cp",
    "ln",
    "chmod",
    "chown",
    "mkdir",
    "python",
    "python3",
    "node",
    "npm",
    "npx",
    "bun",
    "cargo",
    "rustc",
    "rustup",
    "brew",
];

pub(super) fn is_reserved_command(command: &str) -> bool {
    let lower = command.to_ascii_lowercase();
    RESERVED_COMMANDS.contains(&lower.as_str())
}

/// Resolve `git` from fixed OS/Homebrew paths (never `$HOME/.local/bin`) and disable
/// repository hooks and LFS smudge/process filters during pre-consent clone/checkout.
pub(super) fn safe_git_command() -> Command {
    let program = [
        "/usr/bin/git",
        "/opt/homebrew/bin/git",
        "/usr/local/bin/git",
    ]
    .into_iter()
    .find(|candidate| Path::new(candidate).is_file())
    .unwrap_or("/usr/bin/git");
    let mut cmd = Command::new(program);
    cmd.env("GIT_CONFIG_NOSYSTEM", "1");
    if std::env::var_os("GIT_CONFIG_GLOBAL").is_none() {
        cmd.env("GIT_CONFIG_GLOBAL", "/dev/null");
    }
    cmd.args([
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "diff.external=",
        "-c",
        "filter.lfs.smudge=",
        "-c",
        "filter.lfs.process=",
        "-c",
        "filter.lfs.required=false",
    ]);
    cmd
}
