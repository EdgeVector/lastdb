//! Bounded native write/provider qualification from a disposable offline fixture.

use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use app_identity_crypto::{hex_lower, SigningKey};
use lastdb_node::host::IDENTITY_KEY_FILE;
use lastdb_node::log_sync::direct_r2::{
    DevGenesisJournal, DirectRead, DirectWriter, Fetch, PendingBundle,
};
use mutation_log::{DatabaseId, EntryId, NodeKey, StreamId};
use relay_protocol::r2_sync::{owner_locator, BundleCursor, WriteTarget, FIRST_BUNDLE_INDEX};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scope {
    account_id: String,
    signer: String,
    owner_locator: String,
    database: String,
}

#[derive(Deserialize)]
struct JournalScope {
    owner: String,
    database_id: String,
    generation: String,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path, limit: u64) -> Result<T, String> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(limit + 1).read_to_end(&mut bytes))
        .map_err(|_| "cannot read direct R2 fixture")?;
    if bytes.len() as u64 > limit {
        return Err("direct R2 proof fixture exceeds its size limit".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid direct R2 proof fixture".into())
}

fn root() -> Result<PathBuf, String> {
    if std::env::var("LASTDB_DIRECT_R2_PUBLISH_PROOF").as_deref() != Ok("1")
        || std::env::var_os("LASTDB_HOME").is_some()
        || std::env::var_os("LASTDB_PROD_RELAY_URL").is_some()
    {
        return Err("direct R2 publish proof requires explicit isolated DEV opt-in".into());
    }
    let mut args = std::env::args_os().skip(1);
    let root = PathBuf::from(args.next().ok_or("missing disposable fixture root")?);
    let runner = PathBuf::from(std::env::var_os("RUNNER_TEMP").ok_or("missing runner temp root")?);
    let meta = root
        .symlink_metadata()
        .map_err(|_| "missing disposable fixture root")?;
    if args.next().is_some()
        || !root.is_absolute()
        || root.canonicalize().map_err(|_| "invalid disposable root")? != root
        || root.parent() != Some(runner.as_path())
        || !meta.is_dir()
        || meta.permissions().mode() & 0o077 != 0
    {
        return Err("direct R2 fixture must be a private immediate runner temp child".into());
    }
    Ok(root)
}

fn endpoint(var: &str) -> Result<reqwest::Url, String> {
    let value = std::env::var(var).map_err(|_| "missing pinned direct R2 proof endpoint")?;
    let u = reqwest::Url::parse(&value).map_err(|_| "invalid pinned endpoint")?;
    if u.scheme() != "https"
        || !u.username().is_empty()
        || u.password().is_some()
        || u.port().is_some()
        || u.query().is_some()
        || u.fragment().is_some()
    {
        return Err("direct R2 endpoints must use exact HTTPS without URL credentials".into());
    }
    Ok(u)
}

fn pinned_id(var: &str, len: usize, hex: bool) -> Result<String, String> {
    let id = std::env::var(var).map_err(|_| "missing independently pinned DEV endpoint ID")?;
    if id.len() != len
        || !id
            .bytes()
            .all(|c| c.is_ascii_digit() || (c.is_ascii_lowercase() && (!hex || c <= b'f')))
    {
        return Err("invalid independently pinned DEV endpoint ID".into());
    }
    Ok(id)
}

fn enforce_scope(scope: &Scope, seed: &[u8; 32], journal: &JournalScope) -> Result<(), String> {
    let signer = SigningKey::from_bytes(seed).verifying_key().to_bytes();
    if scope.signer != hex_lower(&signer)
        || scope.owner_locator != owner_locator(seed)
        || scope.account_id != hex_lower(&Sha256::digest(signer)[..16])
        || journal.owner != scope.owner_locator
        || journal.database_id != scope.database
        || std::env::var("LASTDB_DIRECT_R2_PROOF_ACCOUNT").as_deref()
            != Ok(scope.account_id.as_str())
        || std::env::var("LASTDB_DIRECT_R2_PROOF_DATABASE").as_deref()
            != Ok(scope.database.as_str())
    {
        return Err("direct R2 fixture does not match the separately pinned DEV scope".into());
    }
    Ok(())
}

async fn run() -> Result<(), String> {
    let root = root()?;
    let scope: Scope = read_json(&root.join("direct-r2-scope.json"), 4096)?;
    let journal_path = root.join("direct-r2-genesis.json");
    let journal: JournalScope = read_json(&journal_path, 4 * 1024 * 1024)?;
    let mut seed = Zeroizing::new([0; 32]);
    let mut src =
        std::fs::File::open(root.join(IDENTITY_KEY_FILE)).map_err(|_| "missing disposable seed")?;
    src.read_exact(&mut seed[..])
        .map_err(|_| "invalid disposable seed")?;
    enforce_scope(&scope, &seed, &journal)?;
    let stream =
        std::env::var("LASTDB_DIRECT_R2_PROOF_STREAM").map_err(|_| "missing writer stream")?;
    let database = DatabaseId::from_hex(&scope.database).map_err(|_| "invalid DEV database")?;
    let cursor = BundleCursor {
        database,
        signer: NodeKey::from_hex(&scope.signer).map_err(|_| "invalid DEV signer")?,
        stream: StreamId::from_hex(&stream).map_err(|_| "invalid DEV stream")?,
        next_bundle_index: FIRST_BUNDLE_INDEX,
        next_mutation_seq: 1,
        previous: EntryId::from_bytes([0; 32]),
    };
    let db_bytes = relay_protocol::decode_hex32(&scope.database).ok_or("invalid database")?;
    let key = fold_db::crypto::unified::read_key(&seed, &db_bytes);
    let pending = PendingBundle::resume(
        &root.join("direct-r2-bundle.json"),
        &scope.owner_locator,
        &journal.generation,
        &key,
        cursor,
    )?
    .ok_or("offline fixture has no staged first bundle")?;
    let read = endpoint("LASTDB_DIRECT_R2_PROOF_READ_ORIGIN")?;
    let admission = endpoint("LASTDB_DIRECT_R2_PROOF_ADMISSION_ORIGIN")?;
    let s3 = endpoint("LASTDB_DIRECT_R2_PROOF_S3_BUCKET")?;
    let api_id = pinned_id("LASTDB_DIRECT_R2_PROOF_ADMISSION_API_ID", 10, false)?;
    let r2_account = pinned_id("LASTDB_DIRECT_R2_PROOF_R2_ACCOUNT_ID", 32, true)?;
    if read.as_str() != "https://sync-dev.lastdb.com/"
        || admission.as_str() != format!("https://{api_id}.execute-api.us-west-2.amazonaws.com/")
        || s3.as_str()
            != format!("https://{r2_account}.r2.cloudflarestorage.com/lastdb-direct-sync-dev/")
    {
        return Err("pinned endpoints do not name the dedicated DEV transport".into());
    }
    let reader = DirectRead::new(read.as_str())?;
    let writer = DirectWriter::new(
        admission.as_str(),
        s3.as_str(),
        SigningKey::from_bytes(&seed),
    )?;
    if !matches!(
        reader
            .poll_bundle(&scope.owner_locator, &journal.generation, &key, cursor)
            .await?,
        Fetch::Missing
    ) {
        return Err("the disposable key was not missing before publish".into());
    }
    DevGenesisJournal::load(&journal_path)?
        .ok_or("offline fixture has no genesis journal")?
        .publish(&writer)
        .await?;
    writer
        .put_bundle(
            WriteTarget::Bundle {
                database_id: scope.database,
                generation: journal.generation.clone(),
                stream,
                bundle_index: FIRST_BUNDLE_INDEX,
            },
            &pending,
        )
        .await?
        .into_receipt()?;
    let Fetch::Found(decoded) = reader
        .poll_bundle(&scope.owner_locator, &journal.generation, &key, cursor)
        .await?
    else {
        return Err("confirmed PUT was not visible on the immediately following exact read".into());
    };
    if decoded.next() != pending.decoded.next() || decoded.next().next_mutation_seq <= 2 {
        return Err("visible bundle differs from the unequal-range native fixture".into());
    }
    println!(
        "{{\"first_file\":1,\"next_file\":2,\"next_mutation\":{}}}",
        decoded.next().next_mutation_seq
    );
    Ok(())
}

fn main() -> Result<(), String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "could not create isolated direct R2 runtime".to_owned())?
        .block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(180), run())
                .await
                .map_err(|_| "direct R2 fixture exceeded its time limit")?
                .map_err(|_| {
                    "direct R2 provider proof did not pass; preserve fixture journals".into()
                })
        })
}
