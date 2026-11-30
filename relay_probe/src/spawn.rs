//! A `reference_relay` process of the probe's own, for the step that restarts the relay.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// A spawned `reference_relay` on a data directory. Dropping it stops the process.
pub struct SpawnedRelay {
    pub base_url: String,
    child: Option<Child>,
    data_dir: PathBuf,
    relay_bin: PathBuf,
    /// Further options of the relay (its proof faults), kept across a restart.
    options: Vec<String>,
}

impl SpawnedRelay {
    /// Spawn `reference_relay --listen 127.0.0.1:0 --data-dir DIR`.
    pub fn spawn(relay_bin: &Path, data_dir: PathBuf) -> Result<Self, String> {
        Self::spawn_with(relay_bin, data_dir, &[])
    }

    /// [`Self::spawn`] with further options, for example `--download-bytes-per-second 262144`.
    pub fn spawn_with(
        relay_bin: &Path,
        data_dir: PathBuf,
        options: &[&str],
    ) -> Result<Self, String> {
        std::fs::create_dir_all(&data_dir).map_err(|e| format!("relay data-dir: {e}"))?;
        let options: Vec<String> = options.iter().map(|option| (*option).to_owned()).collect();
        let (child, addr) = start(relay_bin, &data_dir, &options)?;
        Ok(Self {
            base_url: format!("http://{addr}"),
            child: Some(child),
            data_dir,
            relay_bin: relay_bin.to_owned(),
            options,
        })
    }

    /// Stop the relay and start it again on the same data directory.
    pub fn restart(&mut self) -> Result<(), String> {
        self.stop();
        let (child, addr) = start(&self.relay_bin, &self.data_dir, &self.options)?;
        self.child = Some(child);
        self.base_url = format!("http://{addr}");
        Ok(())
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for SpawnedRelay {
    fn drop(&mut self) {
        self.stop();
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

fn start(relay_bin: &Path, data_dir: &Path, options: &[String]) -> Result<(Child, String), String> {
    let mut child = Command::new(relay_bin)
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--data-dir")
        .arg(data_dir)
        .args(options)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("spawn reference_relay: {e}"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "reference_relay has no stdout".to_owned())?;
    let addr = read_bound_addr(stdout)?;
    // The listener is bound before the address line; a short pause until it serves.
    std::thread::sleep(Duration::from_millis(100));
    Ok((child, addr))
}

/// The relay prints the address it bound as its first line.
fn read_bound_addr(stdout: impl std::io::Read) -> Result<String, String> {
    use std::io::{BufRead, BufReader};
    let mut line = String::new();
    match BufReader::new(stdout).read_line(&mut line) {
        Ok(0) => Err("reference_relay exited before it printed its address".into()),
        Ok(_) if !line.trim().is_empty() => Ok(line.trim().to_owned()),
        Ok(_) => Err("reference_relay printed an empty address line".into()),
        Err(e) => Err(format!("read the relay address: {e}")),
    }
}
