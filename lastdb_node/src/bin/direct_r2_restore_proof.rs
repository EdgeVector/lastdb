//! Opt-in fresh-home direct R2 restore qualification. Never starts normal sync or publishes a home.

use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::PathBuf;

use lastdb_cloud_api::scalar::AccountId;
use lastdb_node::host::IDENTITY_KEY_FILE;
use lastdb_node::log_sync::direct_r2::{restore_dev_through, DevRestorePermit, OwnerProgress};
use lastdb_node::profile::endpoints::Environment;
use mutation_log::{DatabaseId, NodeKey};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    account: String,
    signer: String,
    owner_locator: String,
    database: String,
    read_origin: String,
    through: OwnerProgress,
}

#[derive(Serialize)]
struct RestoreSummary {
    snapshot_revision: u64,
    applied_tail_files: u64,
    tail_requests: u64,
    elapsed_ms: u128,
}

struct Scratch(PathBuf);

impl Scratch {
    fn create() -> Result<Self, String> {
        let root = std::env::var_os("RUNNER_TEMP").ok_or("RUNNER_TEMP is required")?;
        let root = PathBuf::from(root);
        if !root.is_absolute()
            || root.canonicalize().map_err(|_| "invalid runner root")? != root
            || !root.is_dir()
        {
            return Err("runner root must be a canonical absolute directory".into());
        }
        let path = root.join(format!("direct-r2-proof-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .map_err(|_| "cannot create isolated direct R2 proof home")?;
        Ok(Self(path))
    }

    fn write_seed(&self, seed: &[u8; 32]) -> Result<(), String> {
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(self.0.join(IDENTITY_KEY_FILE))
            .and_then(|mut file| file.write_all(seed).and_then(|()| file.sync_all()))
            .map_err(|_| "cannot initialize isolated direct R2 proof identity".into())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Read the 32-byte synthetic seed from stdin; it never appears in arguments or output.
fn read_seed() -> Result<Zeroizing<[u8; 32]>, String> {
    let mut seed = Zeroizing::new([0; 32]);
    let mut stdin = std::io::stdin().lock();
    stdin
        .read_exact(&mut seed[..])
        .map_err(|_| "stdin must contain a 32-byte disposable seed")?;
    let mut excess = [0];
    if stdin
        .read(&mut excess)
        .map_err(|_| "cannot verify seed input")?
        != 0
    {
        return Err("stdin contains more than the disposable seed".into());
    }
    Ok(seed)
}

fn inputs() -> Result<Scope, String> {
    if std::env::var("LASTDB_DIRECT_R2_PROOF").as_deref() != Ok("1")
        || std::env::var_os("LASTDB_HOME").is_some()
        || std::env::var_os("LASTDB_PROD_RELAY_URL").is_some()
    {
        return Err("explicit proof opt-in and an isolated environment are required".into());
    }
    let mut args = std::env::args_os().skip(1);
    let path = args
        .next()
        .ok_or("usage: direct_r2_restore_proof <scope-json>")?;
    if args.next().is_some() {
        return Err("usage: direct_r2_restore_proof <scope-json>".into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(65_537).read_to_end(&mut bytes))
        .map_err(|_| "cannot read direct R2 proof scope")?;
    if bytes.len() > 65_536 {
        return Err("direct R2 proof scope exceeds the size limit".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid direct R2 proof scope".into())
}

async fn run() -> Result<(), String> {
    let scope = inputs()?;
    let origin = reqwest::Url::parse(&scope.read_origin).map_err(|_| "invalid DEV read origin")?;
    if origin.port().is_some()
        || origin
            .host_str()
            .is_none_or(|host| !host.ends_with(".dev.lastdb.com"))
    {
        return Err("direct R2 proof requires a dedicated LastDB DEV read origin".into());
    }
    let permit = DevRestorePermit::new(
        Environment::Dev,
        AccountId::try_from(scope.account).map_err(|_| "invalid disposable account")?,
        NodeKey::from_hex(&scope.signer).map_err(|_| "invalid disposable signer")?,
        &scope.owner_locator,
        DatabaseId::from_hex(&scope.database).map_err(|_| "invalid disposable database")?,
        &scope.read_origin,
    )?;
    let seed = read_seed()?;
    let scratch = Scratch::create()?;
    scratch.write_seed(&seed)?;
    let started = std::time::Instant::now();
    let restored = tokio::time::timeout(
        std::time::Duration::from_secs(120),
        restore_dev_through(&scratch.0, &seed, &permit, &scope.through),
    )
    .await
    .map_err(|_| "direct R2 restore proof timed out")?
    .map_err(|_| "direct R2 restore could not verify the expected checkpoint and tail")?;
    if restored.base.progress.streams != scope.through.streams {
        return Err("restored stream positions differ from the confirmed writer positions".into());
    }
    let summary = RestoreSummary {
        snapshot_revision: restored.base.snapshot_revision,
        applied_tail_files: restored.applied_files,
        tail_requests: restored.requests,
        elapsed_ms: started.elapsed().as_millis(),
    };
    let output = serde_json::to_string(&summary).map_err(|_| "cannot encode restore summary")?;
    println!("{output}");
    Ok(())
}

fn main() -> Result<(), String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot start direct R2 proof runtime".to_owned())?
        .block_on(run())
}
