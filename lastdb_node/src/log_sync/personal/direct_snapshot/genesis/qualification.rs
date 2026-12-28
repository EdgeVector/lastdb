//! Check the persisted first file offline, then optionally qualify the same
//! journal through the protected DEV runner. No daemon or relay fallback.
use super::{DevGenesisJournal, FixtureScope, SnapshotScope, StreamRegistry};
use crate::host::Host;
use crate::log_sync::direct_r2::{
    persist_new, DirectRead, DirectWriter, Fetch, OwnerProgress, OwnerTurn, PendingBundle,
    PreparedBundle,
};
use crate::profile::endpoints::{cloud_api_url_for, environment_for_cloud_api_url, Environment};
use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{BundleCursor, ObjectKey, WriteTarget, FIRST_BUNDLE_INDEX};
use mutation_log::{DatabaseId, EntryId, StreamId};
use os_compat::unix::fs::{MetadataExt as _, PermissionsExt as _};
use sha2::{Digest, Sha256};
use std::path::Path;
use zeroize::Zeroizing;

mod creation;
mod exchange;
mod local;

const RETAINED: &str = "direct-r2-first-confirmation.json";

// The ordinary owner turn retires its outbox as soon as the cursor is
// durable. Keep the same inode in private scratch for interrupted readback.
pub(super) fn retain_outbox(root: &Path) -> Result<(), String> {
    std::fs::hard_link(root.join("direct-r2-bundle.json"), root.join(RETAINED))
        .and_then(|()| std::fs::File::open(root)?.sync_all())
        .map_err(|_| "cannot retain staged first file".into())
}

fn committed(progress: &OwnerProgress, file: &PreparedBundle) -> Result<bool, String> {
    if progress.streams.is_empty() {
        return Ok(false);
    }
    let next = file.decoded.next();
    let stream = next.stream.to_hex();
    let cursor = progress
        .streams
        .get(&stream)
        .ok_or("missing durable first cursor")?;
    if progress.streams.len() != 1
        || cursor.stream != stream
        || cursor.next_bundle_index != next.next_bundle_index
        || cursor.next_mutation_seq != next.next_mutation_seq
        || cursor.last_entry_id.as_deref() != Some(next.previous.to_hex().as_str())
    {
        return Err("durable cursor differs from retained file".into());
    }
    Ok(true)
}

impl DevGenesisJournal {
    fn binding(&self, scope: &SnapshotScope<'_>) -> FixtureScope<'_> {
        let owner = scope.owner();
        FixtureScope {
            account_id: portable_formats::recovery::account_id(owner.as_bytes()),
            signer: owner.to_hex(),
            owner_locator: self.owner.clone(),
            database: &self.database_id,
            creation_id: &self.creation_id,
        }
    }

    pub(super) fn save_scope(&self, root: &Path, seed: &[u8; 32]) -> Result<(), String> {
        let binding = self.binding(&SnapshotScope::from_seed(seed));
        let path = root.join("direct-r2-scope.json");
        let nonce = hex_lower(&rand::random::<[u8; 32]>());
        if !persist_new(&path, &nonce, &binding)? {
            return Err("direct R2 fixture scope already exists".into());
        }
        Ok(())
    }

    pub(super) fn verify_fixture(
        &self,
        root: &Path,
        seed: &[u8; 32],
        expected: &StreamRegistry,
    ) -> Result<PreparedBundle, String> {
        let scope = SnapshotScope::from_seed(seed);
        let id = &self.database_id;
        let progress = OwnerProgress::load(&root.join("direct-r2-progress.json"))?;
        let [stream] = expected.streams.as_slice() else {
            return Err("genesis requires exactly one writer".into());
        };
        if scope.locator != self.owner
            || progress.creation_id != self.creation_id
            || progress.generation != self.generation
            || expected.creation_id != self.creation_id
            || expected.generation != self.generation
            || expected.revision != 1
            || stream.signer != scope.owner().to_hex()
            || stream.first_mutation_seq != 1
        {
            return Err("inconsistent DEV genesis scope".into());
        }
        let key = crate::host::owned::content_encryption_key(seed, id)?;
        let cursor = BundleCursor {
            database: DatabaseId::from_hex(id).map_err(|_| "invalid fixture database")?,
            signer: scope.owner(),
            stream: StreamId::from_hex(&stream.stream).map_err(|_| "invalid fixture stream")?,
            next_bundle_index: FIRST_BUNDLE_INDEX,
            next_mutation_seq: stream.first_mutation_seq,
            previous: EntryId::from_bytes([0; 32]),
        };
        let file = PendingBundle::resume(
            &root.join(RETAINED),
            &self.owner,
            &self.generation,
            &key,
            cursor,
        )?
        .ok_or("missing staged first file")?;
        if file.decoded.next().next_bundle_index.get() != 2
            || file.decoded.next().next_mutation_seq <= 2
        {
            return Err("first file must advance unequal file and mutation counters".into());
        }
        if !committed(&progress, &file)? {
            let pending = root
                .join("direct-r2-bundle.json")
                .symlink_metadata()
                .map_err(|_| "missing outbox")?;
            let retained = root
                .join(RETAINED)
                .symlink_metadata()
                .map_err(|_| "missing confirmation")?;
            if !pending.is_file()
                || pending.ino() != retained.ino()
                || pending.dev() != retained.dev()
            {
                return Err("active outbox differs from retained first file".into());
            }
        }
        Ok(file)
    }

    /// Publish one fixture from runner scratch and prove first-file visibility.
    /// Returns true only for uninterrupted miss, publication and readback.
    /// The protected workflow supplies a reviewed digest of the private scope file.
    ///
    /// # Errors
    /// Refuses ambient homes, scope drift, occupied keys, and unconfirmed writes.
    pub async fn qualify_first_file(root: &Path) -> Result<bool, String> {
        let runner = runner_scope(root)?;
        let journal = Self::load(&root.join("direct-r2-genesis.json"))?.ok_or("missing genesis")?;
        let host = Host::boot_for_restore(root).await?;
        let result = journal
            .run_first(
                root,
                &host,
                runner.relay,
                &runner.bucket,
                &runner.read_origin,
                &runner.digest,
            )
            .await;
        let closed = host.shutdown_databases().await;
        closed?;
        result
    }

    async fn run_first(
        &self,
        root: &Path,
        host: &Host,
        relay: &str,
        bucket: &str,
        read_origin: &str,
        approved: &str,
    ) -> Result<bool, String> {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let scope = SnapshotScope::from_seed(&seed);
        let owner = scope.owner();
        let id = &self.database_id;
        let binding = self.binding(&scope);
        let bytes = serde_json::to_vec(&binding).map_err(|_| "invalid fixture scope")?;
        if hex_lower(&Sha256::digest(bytes)) != approved || host.owned.default_id() != id {
            return Err("fixture differs from reviewed binding".into());
        }
        let registry = self
            .uploads
            .iter()
            .find(|upload| matches!(upload.target, WriteTarget::Streams { .. }))
            .ok_or("missing staged registry")?;
        let key = super::super::db_key(&seed, id)?;
        let roster: StreamRegistry = scope.read_metadata(
            &ObjectKey::streams(&self.owner, id)?,
            &key,
            &registry.sealed,
        )?;
        roster.validate()?;
        let file = self.verify_fixture(root, &seed, &roster)?;
        let author = crate::database_author::of(root, id).ok_or("missing fixture author")?;
        if author.identity().stream != file.decoded.next().stream
            || author.identity().signer != owner
        {
            return Err("fixture owner or device changed".into());
        }
        let writer = DirectWriter::for_proof(relay, bucket, SigningKey::from_bytes(&seed))?;
        let reader = DirectRead::new(read_origin)?;
        let progress = OwnerProgress::load(&root.join("direct-r2-progress.json"))?;
        let fresh_snapshot = if committed(&progress, &file)? {
            false
        } else {
            // The protected private bootstrap has already admitted the exact
            // creation. The isolated API exposes only direct begin and commit.
            self.verified_creation(host, &scope).await?;
            self.qualify_snapshot(root, &writer, &reader).await?
        };
        let inventory = scope
            .discover(&reader)
            .await?
            .ok_or("missing published inventory")?;
        let [db] = inventory.databases.as_slice() else {
            return Err("unexpected fixture inventory".into());
        };
        if db.database_id != *id || db.creation_id != self.creation_id {
            return Err("published inventory scope mismatch".into());
        }
        let selected = scope
            .select(&reader, db, None)
            .await?
            .ok_or("missing published snapshot")?;
        if selected.roster != roster || selected.latest.revision != 1 {
            return Err("published fixture metadata mismatch".into());
        }

        let journal = root.join("direct-r2-bundle.json");
        let cursor_file = root.join("direct-r2-progress.json");
        let owner_locator = writer.owner_locator().to_owned();
        let read_key = *crate::host::owned::content_encryption_key(&seed, id)?;
        let turn = OwnerTurn {
            database_id: id,
            read: &reader,
            write: &writer,
            attachment_relay: relay,
            journal: &journal,
            cursor_file: &cursor_file,
            owner: &owner_locator,
            read_key: &read_key,
            shared: false,
        };
        let fresh_file = confirm_first(&turn, host, &roster, &file, root).await?;
        Ok(fresh_snapshot && fresh_file)
    }
}

async fn confirm_first(
    turn: &OwnerTurn<'_>,
    host: &Host,
    roster: &StreamRegistry,
    file: &PreparedBundle,
    root: &Path,
) -> Result<bool, String> {
    // A restart may see the exact ciphertext after a lost PUT response. Only
    // accept this when the same upload previously observed a genuine 404.
    let marker = root.join(format!("miss-{}", file.upload_id));
    let mut progress = OwnerProgress::load(turn.cursor_file)?;
    let confirmed = committed(&progress, file)?;
    let fresh = if confirmed {
        false
    } else {
        match turn.read.get(&file.object, file.bytes.len()).await? {
            Fetch::Missing => persist_new(&marker, &file.upload_id, &file.blob_id)?,
            Fetch::Found(held) if held.bytes == file.bytes => false,
            Fetch::Found(_) => return Err("first file occupied, preserve local outbox".into()),
        }
    };
    let evidence = serde_json::to_vec(&file.blob_id).map_err(|_| "invalid miss marker")?;
    if std::fs::read(marker).map_err(|_| "missing original 404 evidence")? != evidence {
        return Err("miss evidence differs from staged bytes".into());
    }
    if !confirmed && turn.run(host, roster, &mut progress).await? != 1 {
        return Err("first upload did not advance".into());
    }
    let Fetch::Found(readback) = turn.read.get(&file.object, file.bytes.len()).await? else {
        return Err("confirmed upload is not immediately visible".into());
    };
    let saved = OwnerProgress::load(turn.cursor_file)?;
    if readback.bytes != file.bytes || !committed(&saved, file)? {
        return Err("first ciphertext or durable cursor mismatch".into());
    }
    Ok(fresh)
}

pub(super) struct RunnerScope {
    pub(super) relay: &'static str,
    pub(super) bucket: String,
    pub(super) read_origin: String,
    pub(super) digest: String,
}

fn runner_scope(root: &Path) -> Result<RunnerScope, String> {
    let setting = |key| std::env::var(key).unwrap_or_default();
    let scratch = std::path::PathBuf::from(setting("RUNNER_TEMP"));
    let relay = cloud_api_url_for(Environment::Dev);
    // The trusted runner pins the admission URL from the reviewed isolated stack.
    // The generic DEV endpoint alone must never authorize a proof.
    let admission_url = setting("LASTDB_DIRECT_R2_PROOF_ADMISSION_URL");
    let expected_relay = admission_url.trim().trim_end_matches('/');
    let valid_admission = reqwest::Url::parse(expected_relay).is_ok_and(|url| {
        url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
    });
    if !valid_admission || relay.strip_suffix('/').unwrap_or(relay) != expected_relay {
        return Err("expected the isolated DEV admission API".into());
    }
    let account = setting("LASTDB_DIRECT_R2_CF_ACCOUNT");
    let bucket = setting("LASTDB_DIRECT_R2_BUCKET");
    let valid_bucket = (3..=63).contains(&bucket.len())
        && !bucket.starts_with('-')
        && !bucket.ends_with('-')
        && bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let digest = setting("LASTDB_DIRECT_R2_SCOPE_SHA256");
    if setting("GITHUB_ACTIONS") != "true"
        || setting("GITHUB_EVENT_NAME") != "workflow_dispatch"
        || setting("GITHUB_REF") != "refs/heads/main"
        || setting("GITHUB_REF_PROTECTED") != "true"
        || setting("LASTDB_DIRECT_R2_ENVIRONMENT") != "LastDB-Direct-R2-DEV"
        || setting("LASTDB_DIRECT_R2_PROOF") != "1"
        || setting("LASTDB_ISOLATED_COPY") != "1"
        || setting("LASTDB_ENV") != "dev"
        || environment_for_cloud_api_url(relay) != Some(Environment::Dev)
        || ["LASTDB_HOME", "LASTDB_RELAY_URL", "LASTDB_PROD_RELAY_URL"]
            .iter()
            .any(|key| std::env::var_os(key).is_some())
        || !scratch.is_absolute()
        || root.parent() != Some(scratch.as_path())
        || root.canonicalize().map_err(|_| "invalid fixture root")? != root
        || root
            .metadata()
            .map_err(|_| "no fixture")?
            .permissions()
            .mode()
            & 0o077
            != 0
        || !matches!(root.join(crate::cloud::CLOUD_CREDENTIALS_FILE).symlink_metadata(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound)
        || !relay_protocol::is_hex64(&digest)
        || !valid_bucket
        || account.len() != 32
        || !account
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("protected isolated DEV publication required".into());
    }
    for name in [
        crate::host::IDENTITY_KEY_FILE,
        "direct-r2-scope.json",
        "direct-r2-progress.json",
        "direct-r2-genesis.json",
        RETAINED,
    ] {
        let meta = root
            .join(name)
            .symlink_metadata()
            .map_err(|_| "incomplete fixture")?;
        if !meta.is_file() || meta.permissions().mode() & 0o077 != 0 {
            return Err("fixture files must be private regular files".into());
        }
    }
    let path = root.join("direct-r2-scope.json");
    if path.metadata().map_err(|_| "missing scope")?.len() > 1024
        || hex_lower(&Sha256::digest(
            std::fs::read(path).map_err(|_| "cannot read scope")?,
        )) != digest
    {
        return Err("unapproved scope".into());
    }
    let read_origin = crate::log_sync::direct_r2::dev_read_origin()?;
    Ok(RunnerScope {
        relay,
        bucket: format!("https://{account}.r2.cloudflarestorage.com/{bucket}"),
        read_origin,
        digest,
    })
}
