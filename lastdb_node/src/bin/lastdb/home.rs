//! `lastdb home`: the one-time copy of a home into a new home across a home
//! format change (docs/home-format-change.md). The copy program ships inside
//! the signed CLI and uses Python's standard library, like `lastdb dev`. It
//! reads one running node and writes another through their owner sockets, so
//! each home is opened only by its own build.
use std::ffi::OsString;
use std::os::unix::process::CommandExt as _;
use std::path::Path;

const READS: &str = include_str!("../../../../scripts/home/reads.py");
const COPY: &str = include_str!("../../../../scripts/home/copy.py");

pub(super) fn run(home: Option<&Path>, args: Vec<OsString>) -> Result<(), String> {
    if home.is_some() {
        return Err(
            "home names both nodes by their sockets: pass --source-socket and --target-socket"
                .into(),
        );
    }
    let script = embedded_script()?;
    let error = std::process::Command::new("python3")
        .args(["-I", "-c"])
        .arg(&script)
        .args(args)
        .exec();
    Err(format!("cannot launch the home copy with python3: {error}"))
}

/// `python3 -I` does not put a script directory on the path, and `-c` has no file.
/// `copy.py` imports `reads`, so register that module from the embedded source first.
fn embedded_script() -> Result<String, String> {
    // The JSON string of each source is a Python string literal. `exec` compiles it.
    let reads = serde_json::to_string(READS).map_err(|error| error.to_string())?;
    let copy = serde_json::to_string(COPY).map_err(|error| error.to_string())?;
    Ok(format!(
        "import sys, types\n\
         _reads = types.ModuleType('reads')\n\
         exec({reads}, _reads.__dict__)\n\
         sys.modules['reads'] = _reads\n\
         exec({copy})\n"
    ))
}
