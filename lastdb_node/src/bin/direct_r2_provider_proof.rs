//! Bounded native write/provider qualification from a disposable offline fixture.

use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use app_identity_crypto::{hex_lower, SigningKey};
use lastdb_cloud_api::scalar::AccountId;
use lastdb_node::host::{Host, IDENTITY_KEY_FILE};
use lastdb_node::log_sync::direct_r2::{
    restore_dev_through, DevDriver, DevDriverConfig, DevGenesisJournal, DevPaths, DevRestorePermit,
    DevSchedule, DirectRead, DirectWriter, MetadataIntent, OwnerProgress, PendingBundle,
    PreparedBundle,
};
use lastdb_node::profile::endpoints::Environment;
use mutation_log::{DatabaseId, EntryId, NodeKey, StreamId};
use relay_protocol::r2_sync::{
    owner_locator, BundleCursor, RegisteredStream, SnapshotCursor, WriteTarget, FIRST_BUNDLE_INDEX,
};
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
    creation_id: String,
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

struct StagedWriter {
    start: BundleCursor,
    bundle: PreparedBundle,
}

impl StagedWriter {
    fn load(
        journal: &Path,
        stream: &str,
        scope: &Scope,
        generation: &str,
        key: &[u8; 32],
    ) -> Result<Self, String> {
        let start = BundleCursor {
            database: DatabaseId::from_hex(&scope.database).map_err(|_| "invalid DEV database")?,
            signer: NodeKey::from_hex(&scope.signer).map_err(|_| "invalid DEV signer")?,
            stream: StreamId::from_hex(stream).map_err(|_| "invalid DEV stream")?,
            next_bundle_index: FIRST_BUNDLE_INDEX,
            next_mutation_seq: 1,
            previous: EntryId::ZERO,
        };
        let bundle = PendingBundle::resume(journal, &scope.owner_locator, generation, key, start)?
            .ok_or("offline fixture has no staged first bundle")?;
        Ok(Self { start, bundle })
    }

    async fn publish(
        &self,
        proof: &ProofTransport<'_>,
        resume: bool,
    ) -> Result<(SnapshotCursor, bool), String> {
        let missing = match proof.poll(self.start).await? {
            None => true,
            Some(existing) if resume && existing.next() == self.bundle.decoded.next() => false,
            Some(_) => return Err("the disposable key was not missing before publish".into()),
        };
        proof
            .writer
            .put_bundle(
                WriteTarget::Bundle {
                    database_id: self.start.database.to_hex(),
                    generation: proof.generation.to_owned(),
                    stream: self.start.stream.to_hex(),
                    bundle_index: FIRST_BUNDLE_INDEX,
                },
                &self.bundle,
            )
            .await?
            .into_receipt()?;
        let Some(visible) = proof.poll(self.start).await? else {
            return Err(
                "confirmed PUT was not visible on the immediately following exact read".into(),
            );
        };
        if visible.next() != self.bundle.decoded.next() {
            return Err("visible bundle differs from the writer-confirmed signed cursor".into());
        }
        Ok((SnapshotCursor::after_applied_bundle(&visible), missing))
    }
}

struct ProofTransport<'a> {
    reader: &'a DirectRead,
    writer: &'a DirectWriter,
    owner: &'a str,
    generation: &'a str,
    key: &'a [u8; 32],
}

impl ProofTransport<'_> {
    async fn poll(
        &self,
        start: BundleCursor,
    ) -> Result<Option<relay_protocol::r2_sync::DecodedBundle>, String> {
        self.reader
            .poll_bundle(self.owner, self.generation, self.key, start)
            .await
    }
}

async fn prove_next_native_file(
    host: &Host,
    driver: &mut DevDriver,
    transport: &ProofTransport<'_>,
    first: BundleCursor,
    a1: &SnapshotCursor,
) -> Result<SnapshotCursor, String> {
    let stream = first.stream.to_hex();
    let step = driver.step(host, true).await?;
    if step.clone_conflict || step.blocked != 0 || driver.progress().streams.get(&stream) != Some(a1)
    {
        return Err("native writer did not confirm A1 and advance its durable spool".into());
    }
    let next = BundleCursor {
        next_bundle_index: a1.next_bundle_index,
        next_mutation_seq: a1.next_mutation_seq,
        previous: EntryId::from_hex(a1.last_entry_id.as_deref().ok_or("A1 has no predecessor")?)
            .map_err(|_| "invalid A1 predecessor")?,
        ..first
    };
    if next.next_bundle_index.get() != 2 || next.next_mutation_seq <= 2 {
        return Err("A2 needs the next physical file number, not the next mutation sequence".into());
    }
    if transport.poll(next).await?.is_some() {
        return Err("A2 was not genuinely missing before the native append".into());
    }
    lastdb_node::exec::write_direct_r2_fixture_append(host).await?;
    let advanced = driver.step(host, true).await?;
    if advanced.clone_conflict || advanced.blocked != 0 {
        return Err("native A2 publication did not settle".into());
    }
    let read = transport
        .poll(next)
        .await?
        .ok_or("native A2 was not immediately visible after its confirmed write")?;
    let a2 = SnapshotCursor::after_applied_bundle(&read);
    if driver.progress().streams.get(&stream) != Some(&a2)
        || a2.next_bundle_index.get() != 3
        || a2.next_mutation_seq <= next.next_mutation_seq
    {
        return Err("A2 differs from confirmed native progress or did not advance both counters".into());
    }
    Ok(a2)
}

fn copy_first_outbox(paths: &DevPaths, root: &Path) -> Result<DevPaths, String> {
    let isolated = root.join("direct-r2-native-append");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&isolated)
        .map_err(|_| "native append needs a fresh private proof journal directory")?;
    let outbox = isolated.join("bundle.json");
    let cursor = isolated.join("progress.json");
    std::fs::copy(&paths.bundle_journal, &outbox)
        .and_then(|_| std::fs::File::open(&outbox)?.sync_all())
        .map_err(|_| "cannot preserve exact A1 bytes in the append proof journal")?;
    OwnerProgress::load(&paths.cursor_file)?.persist(&cursor)?;
    Ok(DevPaths {
        bundle_journal: outbox,
        cursor_file: cursor,
        metadata_journal: isolated.join("metadata.json"),
    })
}

async fn restore_fresh(
    root: &Path,
    seed: &[u8; 32],
    permit: &DevRestorePermit,
    through: &OwnerProgress,
    files: u64,
) -> Result<u64, String> {
    let home = root.join(format!("direct-r2-reader-c-{}", uuid::Uuid::new_v4()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&home)
        .map_err(|_| "cannot create the third fresh DEV home")?;
    std::fs::OpenOptions::new()
        .mode(0o600)
        .create_new(true)
        .write(true)
        .open(home.join(IDENTITY_KEY_FILE))
        .and_then(|mut file| file.write_all(seed).and_then(|()| file.sync_all()))
        .map_err(|_| "cannot seed the third fresh DEV home")?;
    let evidence = restore_dev_through(&home, seed, permit, through).await?;
    if evidence.applied_files != files || evidence.base.progress.streams != through.streams {
        return Err("the fresh DEV home did not apply both exact nonzero writer tails".into());
    }
    std::fs::remove_dir_all(home).map_err(|_| "cannot remove the disposable restored home")?;
    Ok(evidence.requests)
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
    let stream_a =
        std::env::var("LASTDB_DIRECT_R2_PROOF_STREAM").map_err(|_| "missing writer A")?;
    let stream_b =
        std::env::var("LASTDB_DIRECT_R2_PROOF_STREAM_B").map_err(|_| "missing writer B")?;
    if stream_a == stream_b {
        return Err("the proof requires two different native writers".into());
    }
    let db_bytes = relay_protocol::decode_hex32(&scope.database).ok_or("invalid database")?;
    let key = fold_db::crypto::unified::read_key(&seed, &db_bytes);
    let a = StagedWriter::load(
        &root.join("direct-r2-bundle.json"),
        &stream_a,
        &scope,
        &journal.generation,
        &key,
    )?;
    let b = StagedWriter::load(
        &root.join("direct-r2-writer-b").join("bundle.json"),
        &stream_b,
        &scope,
        &journal.generation,
        &key,
    )?;
    if a.bundle.decoded.next().next_mutation_seq <= 2 {
        return Err(
            "writer A must separate physical numbering from native mutation sequence".into(),
        );
    }
    let paths = DevPaths {
        cursor_file: root.join("direct-r2-progress.json"),
        bundle_journal: root.join("direct-r2-bundle.json"),
        metadata_journal: root.join("direct-r2-metadata.json"),
    };
    let mut through = OwnerProgress::load(&paths.cursor_file)?;
    if through.generation != journal.generation
        || through.creation_id != journal.creation_id
        || !through.streams.is_empty()
    {
        return Err("writer A fixture must have a known empty genesis baseline".into());
    }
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
    let permit = DevRestorePermit::new(
        Environment::Dev,
        AccountId::try_from(scope.account_id.clone()).map_err(|_| "invalid disposable account")?,
        a.start.signer,
        &scope.owner_locator,
        a.start.database,
        read.as_str(),
    )?;
    let genesis =
        DevGenesisJournal::load(&journal_path)?.ok_or("offline fixture has no genesis journal")?;
    if std::env::var("LASTDB_DIRECT_R2_PROOF_PLAN_ONLY").as_deref() == Ok("1") {
        println!("{{\"validated_two_staged_writers\":true,\"network_requests\":0}}");
        return Ok(());
    }

    let reader = DirectRead::new(read.as_str())?;
    let writer = DirectWriter::new(
        admission.as_str(),
        s3.as_str(),
        SigningKey::from_bytes(&seed),
    )?;
    let resume = std::env::var("LASTDB_DIRECT_R2_PROOF_RESUME").as_deref() == Ok("1");
    let append = std::env::var("LASTDB_DIRECT_R2_PROOF_APPEND").as_deref() == Ok("1");
    if append
        && (resume
            || std::env::var("LASTDB_ISOLATED_COPY").as_deref() != Ok("1")
            || std::env::var("LASTDB_DIRECT_R2_PROOF").as_deref() != Ok("1"))
    {
        return Err("native append needs a fresh fixture and explicit isolated proof flags".into());
    }
    let genesis_confirmed = root.join("direct-r2-genesis-confirmed");
    if genesis_confirmed
        .try_exists()
        .map_err(|_| "cannot check the genesis receipt marker")?
    {
        if !resume
            || std::fs::read(&genesis_confirmed)
                .map_err(|_| "cannot read the genesis receipt marker")?
                != journal.generation.as_bytes()
        {
            return Err("an existing genesis receipt requires matching explicit resume".into());
        }
    } else {
        genesis.publish(&writer).await?;
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&genesis_confirmed)
            .and_then(|mut file| {
                file.write_all(journal.generation.as_bytes())
                    .and_then(|()| file.sync_all())
            })
            .and_then(|()| std::fs::File::open(&root)?.sync_all())
            .map_err(|_| "cannot persist the genesis receipt marker")?;
    }
    if let Some(pending) = MetadataIntent::load(&paths.metadata_journal)? {
        if !resume {
            return Err("an unsettled registry intent requires explicit resume mode".into());
        }
        pending.publish(&paths.metadata_journal, &writer).await?;
    }
    let config = |paths| -> Result<DevDriverConfig, String> {
        Ok(DevDriverConfig {
            database_id: scope.database.clone(),
            read: DirectRead::new(read.as_str())?,
            write: DirectWriter::new(
                admission.as_str(),
                s3.as_str(),
                SigningKey::from_bytes(&seed),
            )?,
            attachment_relay: admission.to_string(),
            paths,
            schedule: DevSchedule::default(),
            signing_key: SigningKey::from_bytes(&seed),
            content_key: *key,
        })
    };
    let mut coordinator = DevDriver::open(config(paths.clone())?)?;
    coordinator
        .register_stream(RegisteredStream {
            stream: stream_b,
            signer: scope.signer.clone(),
            first_mutation_seq: 1,
        })
        .await?;
    let roster = coordinator.roster().ok_or("no verified writer registry")?;
    if roster.streams.len() != 2
        || !roster
            .streams
            .iter()
            .any(|stream| stream.stream == stream_a)
    {
        return Err("the verified DEV registry does not contain exactly two writers".into());
    }

    let transport = ProofTransport {
        reader: &reader,
        writer: &writer,
        owner: &scope.owner_locator,
        generation: &journal.generation,
        key: &key,
    };
    let (a_end, a_missing) = a.publish(&transport, resume).await?;
    let a_next_mutation = a_end.next_mutation_seq;
    let (a_end, files) = if append {
        let mut native_driver = DevDriver::open(config(copy_first_outbox(&paths, &root)?)?)?;
        let host = Host::boot_for_restore(&root).await?;
        let result =
            prove_next_native_file(&host, &mut native_driver, &transport, a.start, &a_end).await;
        let closed = host.shutdown_databases().await;
        let a2 = result?;
        closed?;
        (a2, 3)
    } else {
        (a_end, 2)
    };
    let (b_end, b_missing) = b.publish(&transport, resume).await?;
    let a_last_file = a_end.next_bundle_index.get() - 1;
    through.streams.insert(a_end.stream.clone(), a_end);
    through.streams.insert(b_end.stream.clone(), b_end);
    let reads = restore_fresh(&root, &seed, &permit, &through, files).await?;
    println!(
        "{{\"first_file\":1,\"next_file\":2,\"next_mutation\":{a_next_mutation},\"a_last_file\":{a_last_file},\"restored_writers\":2,\"tail_reads\":{reads},\"fresh_miss_both\":{}}}",
        a_missing && b_missing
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
