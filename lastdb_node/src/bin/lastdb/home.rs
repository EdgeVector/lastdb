//! `lastdb home`: the one-time copy of a home into a new home across a home
//! format change (docs/home-format-change.md). The copy program ships inside
//! the signed CLI and uses Python's standard library, like `lastdb dev`. It
//! reads one running node and writes another through their owner sockets, so
//! each home is opened only by its own build.
use std::ffi::OsString;
use std::os::unix::process::CommandExt as _;
use std::path::Path;

const SCRIPT: &str = include_str!("../../../../scripts/home/copy.py");

pub(super) fn run(home: Option<&Path>, args: Vec<OsString>) -> Result<(), String> {
    if home.is_some() {
        return Err(
            "home names both nodes by their sockets: pass --source-socket and --target-socket"
                .into(),
        );
    }
    let error = std::process::Command::new("python3")
        .args(["-I", "-c", SCRIPT])
        .args(args)
        .exec();
    Err(format!("cannot launch the home copy with python3: {error}"))
}
