//! One local, disposable owner. No default home, normal relay loop or cloud credential.
//! Only a build produced for an approved DEV run can proceed past offline staging.
//! The operator and admission server bind that run to the freshly generated owner.
use crate::log_sync::direct_r2::{stage_dev_genesis_fixture, DevGenesisJournal};
use crate::profile::endpoints::{cloud_api_url_for, environment_for_cloud_api_url, Environment};
use app_identity_crypto::hex_lower;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::io::{BufRead, IsTerminal, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::sync::mpsc::{sync_channel, Receiver};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Permit {
    run_id: u64,
    scope_sha256: String,
    api_id: String,
    api_url: String,
    account: String,
    bucket: String,
    read_origin: String,
    expires: u64,
    package_sha256: String,
    nonce: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Activation {
    run_id: u64,
    active: bool,
    scope_sha256: String,
}

fn prepare_directory(root: &Path) -> Result<(), String> {
    let parent = root.parent().ok_or("missing scratch parent")?;
    let scratch = std::env::temp_dir()
        .canonicalize()
        .map_err(|_| "invalid scratch")?;
    let meta = scratch.metadata().map_err(|_| "missing scratch")?;
    let forbidden = [
        "LASTDB_HOME",
        "LASTDB_SOCKET_PATH",
        "LASTDB_DATA_DIR",
        "LASTDB_RELAY_URL",
        "LASTDB_PROD_RELAY_URL",
        "LASTDB_DEV_ENVIRONMENTS_FILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ];
    if std::env::var("LASTDB_ENV").as_deref() != Ok("dev")
        || std::env::var("LASTDB_ISOLATED_COPY").as_deref() != Ok("1")
        || std::env::var("LASTDB_TELEMETRY").as_deref() != Ok("off")
        || forbidden.iter().any(|key| std::env::var_os(key).is_some())
        || !root.is_absolute()
        || parent != scratch
        || meta.mode() & 0o077 != 0
        || root.file_name().is_none()
        || std::io::stdin().is_terminal()
    {
        return Err("direct R2 needs private DEV scratch and an isolated operator pipe".into());
    }
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(root)
        .map_err(|_| "direct R2 requires a new, unused home".to_owned())
}

fn scope_digest(root: &Path) -> Result<String, String> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(root.join("direct-r2-scope.json"))
        .map_err(|_| "missing owner scope")?;
    let meta = file
        .metadata()
        .map_err(|_| "missing owner scope metadata")?;
    if !meta.is_file()
        || meta.mode() & 0o077 != 0
        || meta.nlink() != 1
        || !(1..=1024).contains(&meta.len())
    {
        return Err("invalid owner scope file".into());
    }
    let mut body = Vec::new();
    file.take(1025)
        .read_to_end(&mut body)
        .map_err(|_| "unreadable owner scope")?;
    if body.len() as u64 != meta.len() {
        return Err("owner scope changed".into());
    }
    Ok(hex_lower(&Sha256::digest(&body)))
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn valid_https_origin(value: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(value.trim_end_matches('/')).ok()?;
    (url.scheme() == "https"
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && url.path() == "/")
        .then_some(url)
}

fn valid_bucket_name(value: &str) -> bool {
    (3..=63).contains(&value.len())
        && !value.starts_with('-')
        && !value.ends_with('-')
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Permit {
    // These are captured at compilation, never taken from the running node's
    // environment. The private workflow builds after the protected job succeeds.
    // Even the public manual Mac build has no live authorization.
    fn approved_build(&self) -> bool {
        let Some(read_host) =
            valid_https_origin(&self.read_origin).and_then(|url| url.host_str().map(str::to_owned))
        else {
            return false;
        };
        if !valid_bucket_name(&self.bucket) {
            return false;
        }
        let client = option_env!("LASTDB_DIRECT_R2_CLIENT").unwrap_or_default();
        let infra = option_env!("GITHUB_SHA").unwrap_or_default();
        let run = self.run_id;
        let bound = format!(
            "lastdb-direct-r2-local-v1\n{client}\n{infra}\n{}\n{}\n{}\n{}\n{}\n{}\n{read_host}\n",
            self.package_sha256, self.api_id, self.account, self.expires, self.nonce, self.bucket
        );
        let digest = hex_lower(&Sha256::digest(bound.as_bytes()));
        lower_hex(client, 40)
            && lower_hex(infra, 40)
            && lower_hex(&self.package_sha256, 64)
            && lower_hex(&self.nonce, 64)
            && option_env!("GITHUB_ACTIONS") == Some("true")
            && option_env!("GITHUB_EVENT_NAME") == Some("workflow_dispatch")
            && option_env!("GITHUB_REF") == Some("refs/heads/main")
            && option_env!("GITHUB_REF_PROTECTED") == Some("true")
            && option_env!("GITHUB_WORKFLOW_SHA") == Some(infra)
            && option_env!("GITHUB_RUN_ATTEMPT") == Some("1")
            && option_env!("GITHUB_RUN_ID") == Some(run.to_string().as_str())
            && option_env!("LASTDB_DIRECT_R2_AUTHORIZED") == Some("LastDB-Direct-R2-DEV")
            && option_env!("LASTDB_DIRECT_R2_COMMITMENT") == Some(digest.as_str())
            && env!("FOLDDB_BUILD_VERSION") == format!("bench-{client}-direct-r2-{run}-1")
    }

    fn validate(&self, root: &Path) -> Result<&'static str, String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "invalid clock")?
            .as_secs();
        if self.run_id == 0
            || !(480..=2700).contains(&self.expires.saturating_sub(now))
            || self.scope_sha256 != scope_digest(root)?
            || self.api_id.len() != 10
            || !self
                .api_id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            || !lower_hex(&self.account, 32)
            || !self.approved_build()
            || std::env::var_os("LASTDB_DEV_ENVIRONMENTS_JSON").is_none()
        {
            return Err("unconfirmed local DEV scope or deadline".into());
        }
        let api = cloud_api_url_for(Environment::Dev);
        let expected_api = self.api_url.trim_end_matches('/');
        let Some(parsed_api) = valid_https_origin(expected_api) else {
            return Err("incorrect isolated DEV admission API".into());
        };
        let host_matches_id = parsed_api
            .host_str()
            .is_some_and(|host| host.starts_with(&format!("{}.", self.api_id)));
        if !host_matches_id
            || api.trim_end_matches('/') != expected_api
            || environment_for_cloud_api_url(api) != Some(Environment::Dev)
        {
            return Err("incorrect isolated DEV admission API".into());
        }
        Ok(api)
    }
}

// No private fields go to stdout. EOF before approval is an offline staging run.
fn commands() -> Receiver<Result<Vec<u8>, ()>> {
    let (send, receive) = sync_channel(0);
    std::thread::spawn(move || {
        let mut input = std::io::stdin().lock();
        for _ in 0..2 {
            let mut line = Vec::new();
            match input.by_ref().take(1025).read_until(b'\n', &mut line) {
                Ok(0) => break,
                Ok(1..=1024) if line.ends_with(b"\n") => {
                    if send.send(Ok(line)).is_err() {
                        break;
                    }
                }
                _ => {
                    let _ = send.send(Err(()));
                    break;
                }
            }
        }
    });
    receive
}

fn signal(message: &str) -> Result<(), String> {
    let mut output = std::io::stdout().lock();
    writeln!(output, "{message}")
        .and_then(|()| output.flush())
        .map_err(|_| "operator pipe closed".to_owned())
}

/// Stage a real native snapshot and record, then optionally publish and recover once.
///
/// # Errors
/// Refuse any existing home, bad handoff, missed deadline or unverified recovery.
pub fn run(root: &Path) -> Result<(), String> {
    prepare_directory(root)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot start the direct R2 runtime")?;
    let (_id, _lock) = rt
        .block_on(stage_dev_genesis_fixture(
            root,
            super::write_direct_r2_fixture_record,
        ))
        .map_err(|_| "direct R2 snapshot and record staging failed")?;
    let scope = scope_digest(root)?;
    signal("Staged one DEV snapshot and one native record")?;
    let messages = commands();
    let input = match messages.recv_timeout(Duration::from_secs(1800)) {
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return signal("Offline only"),
        Ok(Ok(line)) => line,
        _ => return Err("no valid DEV handoff".into()),
    };
    let permit: Permit = serde_json::from_slice(&input).map_err(|_| "invalid local DEV permit")?;
    let relay = permit.validate(root)?;
    if scope != permit.scope_sha256 {
        return Err("DEV owner changed".into());
    }
    rt.block_on(DevGenesisJournal::sign_local_creation(root, relay, &scope))
        .map_err(|_| "DEV creation signing failed")?;
    signal("Signed the private DEV creation")?;
    let active = messages
        .recv_timeout(Duration::from_secs(180))
        .ok()
        .and_then(Result::ok)
        .ok_or("missing activation")?;
    let ack: Activation = serde_json::from_slice(&active).map_err(|_| "invalid activation")?;
    if !ack.active || ack.run_id != permit.run_id || ack.scope_sha256 != scope {
        return Err("DEV activation mismatch".into());
    }
    let relay = permit.validate(root)?;
    let bucket = format!(
        "https://{}.r2.cloudflarestorage.com/{}",
        permit.account, permit.bucket
    );
    let read_origin = permit.read_origin.trim_end_matches('/').to_owned();
    rt.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(420),
            DevGenesisJournal::publish_and_recover_local(
                root,
                relay,
                &bucket,
                &read_origin,
                &scope,
                super::verify_local_r2_record,
            ),
        )
        .await
        .map_err(|_| "direct R2 recovery timed out")?
        .map_err(|_| "direct R2 publication or recovery unconfirmed")
    })?;
    signal("Verified DEV snapshot 1, first file, next miss and restored record")
}
