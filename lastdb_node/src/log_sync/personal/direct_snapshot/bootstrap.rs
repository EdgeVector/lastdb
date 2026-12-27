//! DEV-only bootstrap into an unpublished fresh home. The protected runner
//! pulls the post-snapshot tail before reusing the CLI's NOREPLACE publication.

use std::collections::BTreeMap;
use std::io::Read as _;
use std::path::Path;

use cloud_log_storage::{owner_locator, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX};
use lastdb_api::cli::cloud::CloudRestoredSnapshot;
use lastdb_cloud_api::scalar::AccountId;
use mutation_log::{DatabaseId, NodeKey};
use zeroize::Zeroizing;

use super::{native_positions, LatestSnapshot, SelectedSnapshot, SnapshotScope};
use crate::host::{owned, Host, IDENTITY_KEY_FILE};
use crate::log_sync::direct_r2::{DirectRead, OwnerProgress};
use crate::log_sync::personal::{cited, restore};
use crate::profile::endpoints::Environment;

mod owner;
pub(in crate::log_sync) mod tail;

pub use owner::restore_dev_owner;
#[cfg(feature = "embedded")]
pub(crate) use owner::restore_dev_owner_from;

/// Explicit scope of a protected disposable DEV restore. The caller obtains the
/// dedicated read origin and identities from that qualification's approved config.
pub struct DevRestorePermit {
    account: AccountId,
    signer: NodeKey,
    locator: String,
    database: DatabaseId,
    origin: String,
    expected_snapshot: Option<LatestSnapshot>,
}

impl DevRestorePermit {
    /// Bind one disposable account/owner/database to its protected read origin.
    ///
    /// # Errors
    /// Refuses non-DEV or malformed scope and unsuitable origins.
    pub fn new(
        environment: Environment,
        account: AccountId,
        signer: NodeKey,
        locator: &str,
        database: DatabaseId,
        origin: &str,
    ) -> Result<Self, String> {
        if environment != Environment::Dev
            || relay_protocol::decode_hex32(locator).is_none()
            || portable_formats::recovery::account_id(signer.as_bytes()) != account.as_str()
        {
            return Err("invalid disposable DEV direct R2 restore scope".into());
        }
        DirectRead::new(origin)?;
        Ok(Self {
            account,
            signer,
            locator: locator.to_owned(),
            database,
            origin: origin.to_owned(),
            expected_snapshot: None,
        })
    }

    pub(super) fn expect_snapshot(&mut self, latest: LatestSnapshot) {
        self.expected_snapshot = Some(latest);
    }

    /// Direct reader for this permit's dedicated origin, without cloud credentials.
    ///
    /// # Errors
    /// Refuses a client setup failure.
    pub fn reader(&self) -> Result<DirectRead, String> {
        DirectRead::new(&self.origin)
    }

    fn check_seed(&self, seed: &[u8; 32], scope: &SnapshotScope<'_>) -> Result<(), String> {
        if scope.owner() != self.signer
            || owner_locator(seed) != self.locator
            || portable_formats::recovery::account_id(scope.owner().as_bytes())
                != self.account.as_str()
        {
            return Err("direct R2 restore seed does not match the disposable DEV scope".into());
        }
        Ok(())
    }
}

/// Authenticated baseline for the tail turn. The caller still owns the unpublished
/// staging home. The return value is not authority to publish it before the tail completes.
pub struct DevRestoredBase {
    pub database: DatabaseId,
    pub snapshot_revision: u64,
    pub progress: OwnerProgress,
    pub roster: StreamRegistry,
}

/// Install and adopt the snapshot in the runner's fresh, unpublished home. Only
/// this permit's single owned database is read; all other inventory entries are ignored.
///
/// # Errors
/// Refuses a scope mismatch, a non-fresh home, unverified data or failed native adoption.
pub async fn restore_dev_base(
    home: &Path,
    seed: &[u8; 32],
    permit: &DevRestorePermit,
) -> Result<DevRestoredBase, String> {
    let scope = SnapshotScope::from_seed(seed);
    let (base, _, _) = install(home, &scope, permit, false).await?;
    Ok(base)
}

async fn install(
    home: &Path,
    scope: &SnapshotScope<'_>,
    permit: &DevRestorePermit,
    single_database: bool,
) -> Result<(DevRestoredBase, LatestSnapshot, CloudRestoredSnapshot), String> {
    let seed = scope.seed;
    permit.check_seed(seed, scope)?;
    restore::require_fresh(home)?;
    verify_identity_file(home, seed)?;
    let reader = permit.reader()?;
    let id = permit.database.to_hex();
    let inventory = scope
        .discover(&reader)
        .await?
        .ok_or("direct R2 owner inventory is missing")?;
    if single_database && (inventory.databases.len() != 1 || scope.directory.get() != Some(&true)) {
        return Err(
            "direct R2 DEV restore requires a service directory for only the default database"
                .into(),
        );
    }
    let database = inventory
        .databases
        .iter()
        .find(|item| item.database_id == id)
        .ok_or("disposable DEV database is not in the verified direct R2 owner inventory")?;
    let selected = scope
        .select(&reader, database, None)
        .await?
        .ok_or("disposable DEV database has no verified direct R2 snapshot")?;
    // The proof expectation never directs discovery. Compare the independently
    // selected pointer before staging a single file in the fresh home.
    if permit
        .expected_snapshot
        .as_ref()
        .is_some_and(|expected| expected != &selected.latest)
    {
        return Err("fresh DEV restore selected another snapshot".into());
    }
    let progress = progress_of(&selected)?;
    let started = std::time::Instant::now();
    scope
        .stage(
            &reader,
            database,
            &selected,
            &owned::Tables::data_dir(home, &id),
        )
        .await?;
    let snapshot = CloudRestoredSnapshot {
        seq: selected.latest.revision,
        files: selected.manifest.files.len() as u64,
        bytes: selected.manifest.files.iter().try_fold(0u64, |sum, file| {
            sum.checked_add(file.bytes)
                .ok_or("direct R2 snapshot size overflow")
        })?,
        streams: selected.manifest.cursors.len() as u64,
        download_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    };
    owned::register_for_restore(home, seed, std::slice::from_ref(&id), &BTreeMap::new())?;
    let host = Host::boot_for_restore(home).await?;
    let adopted = adopt(&host, scope, database, &selected).await;
    let closed = host.shutdown_databases().await;
    adopted?;
    closed?;
    let base = DevRestoredBase {
        database: permit.database,
        snapshot_revision: selected.latest.revision,
        progress,
        roster: selected.roster,
    };
    Ok((base, selected.latest, snapshot))
}

fn verify_identity_file(home: &Path, seed: &[u8; 32]) -> Result<(), String> {
    let identity = std::fs::File::open(home.join(IDENTITY_KEY_FILE))
        .map_err(|_| "direct R2 restore needs a runner-created staged identity")?;
    let mut actual = Zeroizing::new(Vec::with_capacity(33));
    identity
        .take(33)
        .read_to_end(&mut actual)
        .map_err(|_| "cannot read direct R2 staged identity")?;
    if actual.as_slice() != seed {
        return Err("direct R2 staged home does not hold the recovery seed".into());
    }
    Ok(())
}

fn progress_of(selected: &SelectedSnapshot) -> Result<OwnerProgress, String> {
    let mut streams: BTreeMap<_, _> = selected
        .manifest
        .cursors
        .iter()
        .map(|cursor| (cursor.stream.clone(), cursor.clone()))
        .collect();
    for stream in &selected.roster.streams {
        if streams.contains_key(&stream.stream) {
            continue;
        }
        streams.insert(
            stream.stream.clone(),
            SnapshotCursor {
                stream: stream.stream.clone(),
                next_bundle_index: FIRST_BUNDLE_INDEX,
                next_mutation_seq: stream.first_mutation_seq,
                last_entry_id: None,
            },
        );
    }
    Ok(OwnerProgress {
        creation_id: selected.latest.creation_id.clone(),
        generation: selected.latest.generation.clone(),
        streams,
    })
}

async fn adopt(
    host: &Host,
    scope: &SnapshotScope<'_>,
    owned: &cloud_log_storage::OwnedDatabase,
    selected: &SelectedSnapshot,
) -> Result<(), String> {
    let database = restore::opened(host, &owned.database_id).await?;
    if database.is_shared()
        || cited::grant_book(&database.store)
            .await?
            .grants()
            .next()
            .is_some()
    {
        return Err("direct R2 DEV restore refuses a database with sharing grants".into());
    }
    let creation = scope.verify_staged_creation(owned, &database.store).await?;
    let runtime = database.store.db_ops().native_runtime();
    let heads = runtime
        .stream_head_rows()
        .await
        .map_err(|error| error.to_string())?;
    let positions = native_positions(&selected.manifest, &selected.roster, scope.owner(), &heads)?;
    let floor = positions
        .iter()
        .map(|position| position.time)
        .max()
        .unwrap_or(0)
        .max(creation.header().time_ms);
    // Reset the snapshot author's device-local rows; this is a fresh home with no
    // existing author spool. In-place replacement is deliberately not supported here.
    runtime
        .adopt_restored_snapshot(None)
        .await
        .map_err(|error| error.to_string())?;
    database
        .store
        .mutation_manager()
        .seed_restored_author_clock(floor, None)
        .await
        .map_err(|error| error.to_string())?;
    database
        .store
        .schema_manager()
        .recover_blocked_schemas()
        .await
        .map_err(|error| error.to_string())?;
    cited::keep_creation(&database.store, &creation).await?;
    Ok(())
}
