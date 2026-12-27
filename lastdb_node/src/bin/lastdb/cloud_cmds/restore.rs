//! Offline signed cloud backup restore and source-free credential home recovery.

use super::enrollment_home::FreshHome;
use super::{print_backup, read_stdin_secret, BackupRestoreArgs, RecoverCredentialsArgs};
use base64::Engine as _;
use fold_db::security::Ed25519KeyPair;
use lastdb_api::cli::cloud::{
    CloudCredentialsRecoveryJson, CloudRestoreJson, CloudRestoredDatabase, CloudRestoredSnapshot,
    CREDENTIALS_RECOVERY_SCHEMA,
};
use lastdb_cloud_api::scalar::AccountId;
use lastdb_node::cloud::{register_native_device, SavedCredentials, CLOUD_CREDENTIALS_FILE};
use lastdb_node::host::{user_hash_from_pubkey, IDENTITY_KEY_FILE};
use lastdb_node::offline_home::DirInode;
use lastdb_node::profile::endpoints::{cloud_api_url_for, Environment};
use rustix::fs;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

#[cfg(feature = "direct-r2-dev")]
#[path = "restore/direct.rs"]
mod direct;

const INTENT: &str = disk_format::layout::NATIVE_BACKUP_REGISTRATION_FILE;
const RECOVERY_ERRS: [&str; 4] = [
    "registration result is uncertain; retain this credentials home and its device intent; do not retry automatically",
    "registered account differs; retain the device intent",
    "cannot encode paused credentials; retain the device intent",
    "cannot commit paused credentials; retain the device intent",
];

/// Restore databases into a new home from the recovery phrase and the relay. `home` is the
/// home named by `--data-dir`, if any. It is used only to find saved cloud credentials for
/// the relay URL.
pub(super) fn run(home: Option<&Path>, args: BackupRestoreArgs) -> Result<(), String> {
    #[cfg(feature = "direct-r2-dev")]
    if args.sync_mode.is_some() {
        return direct::run(home, &args);
    }
    let phrase = read_stdin_secret(4096, "recovery phrase")?;
    #[cfg(feature = "direct-r2-dev")]
    if direct::automatic(home, &args, &phrase)? {
        return Ok(());
    }
    let relay_override = args.relay_url;
    let env_override = args
        .env
        .as_deref()
        .map(|raw| {
            Environment::try_from_str(raw)
                .map_err(|_| "restore environment must be dev or prod".to_owned())
        })
        .transpose()?;
    let destination = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    let json = args.json;
    let parent = destination.parent().ok_or("missing recovery parent")?;
    FreshHome::preflight_empty(&destination)?;
    let relay_url = if let Some(url) = relay_override {
        url
    } else if let Some(env) = env_override {
        let url = cloud_api_url_for(env).trim_end_matches('/');
        if url.is_empty() {
            return Err(lastdb_node::profile::endpoints::dev_setting_not_configured(
                env,
                "LastDB Cloud API URL",
            ));
        }
        url.to_owned()
    } else {
        lastdb_node::log_sync::explicit_relay_url()
            .or_else(|| home.and_then(lastdb_node::log_sync::relay_base_url))
            .unwrap_or_else(|| {
                cloud_api_url_for(Environment::Prod)
                    .trim_end_matches('/')
                    .to_owned()
            })
    };
    let plan = SignedRestorePlan {
        phrase: &phrase,
        relay_url: &relay_url,
        databases: &args.databases,
        parent,
        destination: &destination,
    };
    let restored = signed_restore_worker(|| async { restore_into_staged(plan).await })?;
    let databases = restored
        .iter()
        .map(|report| CloudRestoredDatabase {
            database: report.database_id.clone(),
            devices: report.devices as u64,
            through: report.through,
            replayed: report.replayed,
            snapshot: report.snapshot.as_ref().map(|base| CloudRestoredSnapshot {
                seq: base.seq,
                files: base.files as u64,
                bytes: base.bytes,
                streams: base.streams() as u64,
                download_ms: base.download_ms,
            }),
        })
        .collect();
    print_backup(
        &CloudRestoreJson {
            databases,
            peak_memory_bytes: peak_memory_bytes(),
            destination: destination.to_string_lossy().into_owned(),
        },
        json,
    )?;
    if !json {
        let env_flag = env_override.unwrap_or(Environment::Prod).as_str();
        let default_home = lastdb_node::host::resolve_home(None).ok();
        let same_as_default = default_home.as_deref().is_some_and(|def| {
            def == destination
                || std::fs::canonicalize(def).ok() == std::fs::canonicalize(&destination).ok()
        });
        let flag = if same_as_default {
            String::new()
        } else {
            format!("--data-dir {} ", destination.display())
        };
        println!(
            "Next: start LastDB ('lastdb {flag}setup') and run 'lastdb {flag}cloud connect --env {env_flag}' to resume cloud sync."
        );
        println!(
            "Note: 'lastdb cloud restore' recovers your default personal database from the recovery phrase; it also recovers owned databases indexed in the personal snapshot. For older backups, supply '--database <id>' for each additional database. Joined databases require their share links or re-invitation."
        );
    }
    Ok(())
}

/// The peak resident memory of this process (`VmHWM`), where the system reports it.
fn peak_memory_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmHWM:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

struct SignedRestorePlan<'a> {
    phrase: &'a str,
    relay_url: &'a str,
    databases: &'a [String],
    parent: &'a Path,
    destination: &'a Path,
}

/// Make a home from the phrase, restore each named database into it, and publish it. The
/// recovery phrase is the only input: the node key, the id of the default database and the
/// read key of every database this node made come from it. A database is restored the same
/// way whichever it is: its newest snapshot is installed when the relay holds one, then every
/// stream is read after it.
async fn restore_into_staged(
    plan: SignedRestorePlan<'_>,
) -> Result<Vec<lastdb_node::log_sync::RestoreReport>, String> {
    let seed = Zeroizing::new(lastdb_node::cloud::seed_from_phrase(plan.phrase)?);
    let (staged, reports) = lastdb_node::log_sync::RestoreReport::restore_staged(
        &seed,
        plan.relay_url,
        plan.databases,
        || StagedHome::create(plan.parent, &seed),
    )
    .await?;
    staged.publish(plan.destination).map(|()| reports)
}

fn signed_restore_worker<T: Send, F>(make_future: impl FnOnce() -> F + Send) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>>,
{
    let stack = fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(64 * 1024 * 1024);
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("lastdb-signed-restore".to_owned())
            .stack_size(stack)
            .spawn_scoped(scope, move || {
                crate::block_on("signed restore", make_future())
            })
            .map_err(|_| "cannot start signed restore worker".to_owned())?
            .join()
            .map_err(|_| "signed restore worker stopped".to_owned())?
    })
}

struct StagedHome {
    path: PathBuf,
    inode: DirInode,
}

impl AsRef<Path> for StagedHome {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl StagedHome {
    fn create(parent: &Path, seed: &[u8; 32]) -> Result<Self, String> {
        let path = parent.join(format!(".lastdb-signed-restore-{}", uuid::Uuid::new_v4()));
        let mut fresh = FreshHome::preflight_empty(&path)?.create()?;
        fresh.write(IDENTITY_KEY_FILE, seed)?;
        fresh.commit()?;
        drop(fresh);
        let inode = DirInode::of_dir(&path).map_err(|_| "the staged recovery home changed")?;
        Ok(Self { path, inode })
    }

    fn publish(&self, destination: &Path) -> Result<(), String> {
        if !self.inode.matches_dir(&self.path) {
            return Err("the staged recovery home changed".into());
        }
        File::open(&self.path)
            .and_then(|f| f.sync_all())
            .map_err(|e| format!("cannot sync the staged recovery home: {e}"))?;
        fs::renameat_with(
            fs::CWD,
            &self.path,
            fs::CWD,
            destination,
            fs::RenameFlags::NOREPLACE,
        )
        .map_err(|e| format!("cannot publish the recovered home: {e}"))?;
        File::open(destination.parent().ok_or("missing recovery parent")?)
            .and_then(|f| f.sync_all())
            .map_err(|e| format!("cannot sync the recovered home parent: {e}"))
    }
}

impl Drop for StagedHome {
    fn drop(&mut self) {
        self.inode.remove_dir_if_owned(&self.path);
    }
}

pub(super) fn recover_credentials_home(
    source: Option<&Path>,
    args: RecoverCredentialsArgs,
) -> Result<(), String> {
    if source.is_some() || !args.identity_seed_stdin {
        return Err("recover-credentials-home requires seed stdin without --data-dir".into());
    }
    let env = Environment::try_from_str(&args.env)
        .map_err(|_| "credential environment must be dev or prod")?;
    let account =
        AccountId::try_from(args.expected_user_hash).map_err(|_| "invalid expected account")?;
    let (seed, pair) = verified_seed_pair(account.as_str())?;
    let into = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    let mut target = FreshHome::preflight_empty_parent(&into)?.create()?;
    let device = lastdb_node::cloud::recovery_device_id(&seed)?;
    let intent = serde_json::to_vec(&disk_format::dto_home::NativeBackupRegistrationFile {
        version: disk_format::versions::NATIVE_BACKUP_REGISTRATION_VERSION,
        account_id: account.as_str().to_owned(),
        environment: env.as_str().to_owned(),
        cloud_device: device.clone(),
        registration_attempted: true,
    })
    .map_err(|_| "cannot encode registration intent")?;
    target.write(IDENTITY_KEY_FILE, seed.as_ref())?;
    target.write(INTENT, &intent)?;
    target.commit()?;
    register_into(env, &pair, &device, account.as_str(), &mut target)
        .map_err(|i| RECOVERY_ERRS[i])?;
    if args.json {
        let receipt = CloudCredentialsRecoveryJson {
            schema: CREDENTIALS_RECOVERY_SCHEMA.to_owned(),
            environment: env.as_str().to_owned(),
            account_id: account.as_str().to_owned(),
            stream: device,
            credentials_only: true,
            cloud_sync_off: true,
            data_directory_created: false,
            local_store_opened: false,
            api_key_output: false,
            identity_seed_output: false,
        };
        serde_json::to_writer(std::io::stdout().lock(), &receipt)
            .map_err(|_| "cannot write recovery receipt")?;
        println!();
    } else {
        println!("Prepared credentials-only home; Cloud Sync stays Off.");
    }
    Ok(())
}

fn register_into(
    env: Environment,
    pair: &Ed25519KeyPair,
    device: &str,
    expected: &str,
    target: &mut FreshHome,
) -> Result<(), usize> {
    let (api_key, user_hash) = crate::block_on(
        "account registration",
        register_native_device(env, pair, device),
    )
    .map_err(|_| 0usize)?;
    if user_hash != expected {
        return Err(1);
    }
    let bytes = SavedCredentials::new(cloud_api_url_for(env), api_key)
        .to_json()
        .map_err(|_| 2usize)?;
    target
        .write(CLOUD_CREDENTIALS_FILE, &bytes)
        .and_then(|()| target.commit())
        .map_err(|_| 3usize)
}

fn verified_seed_pair(
    expected: &str,
) -> Result<(Zeroizing<[u8; 32]>, Ed25519KeyPair), &'static str> {
    let mut seed_buf = Zeroizing::new(Vec::new());
    std::io::stdin()
        .take(129)
        .read_to_end(&mut seed_buf)
        .map_err(|_| "cannot_read_seed_stdin")?;
    if seed_buf.len() > 128 {
        return Err("seed_stdin_exceeds_supported_size");
    }
    let text = std::str::from_utf8(&seed_buf).map_err(|_| "invalid_seed_encoding")?;
    let raw = Zeroizing::new(
        base64::engine::general_purpose::STANDARD
            .decode(text.trim())
            .map_err(|_| "invalid_seed_encoding")?,
    );
    let arr: [u8; 32] = raw.as_slice().try_into().map_err(|_| "invalid_seed_size")?;
    let seed = Zeroizing::new(arr);
    let pair =
        Ed25519KeyPair::from_secret_key(seed.as_ref()).map_err(|_| "invalid_identity_seed")?;
    let hash = user_hash_from_pubkey(&pair.public_key_base64())
        .map_err(|_| "cannot_derive_account_hash")?;
    (hash == expected)
        .then_some((seed, pair))
        .ok_or("identity_account_mismatch")
}
