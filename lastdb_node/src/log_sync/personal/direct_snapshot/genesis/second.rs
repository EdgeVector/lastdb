//! Provider-free native restoration of the exact genesis journal into writer B.

use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

use super::super::{
    bootstrap, check_roster, db_key, files, native, validate_native, SelectedSnapshot,
};
use super::{DevGenesisJournal, ObjectKey, OwnedDatabase, SnapshotScope, StreamRegistry};
use crate::host::{owned, Host, IDENTITY_KEY_FILE};
use crate::log_sync::direct_r2::{DevPaths, OwnerProgress};
use relay_protocol::r2_sync::{DirectSnapshotManifest, LatestSnapshot, RegisteredStream};

pub(super) async fn stage_second_writer(
    root: &Path,
    seed: &[u8; 32],
    journal: &DevGenesisJournal,
    first_stream: &str,
    seed_schema: &impl std::ops::AsyncFn(&Host, &str) -> Result<(), String>,
    write_record: &impl std::ops::AsyncFn(&Host, &str, &str) -> Result<(), String>,
) -> Result<(), String> {
    let home = root.join("direct-r2-writer-b");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&home)
        .map_err(|_| "cannot reserve fresh writer B scratch")?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(home.join(IDENTITY_KEY_FILE))
        .and_then(|mut file| file.write_all(seed).and_then(|()| file.sync_all()))
        .map_err(|_| "cannot stage writer B owner identity")?;
    let scope = SnapshotScope::from_seed(seed);
    let owned_db = OwnedDatabase {
        database_id: journal.database_id.clone(),
        creation_id: journal.creation_id.clone(),
    };
    let selected = stage_exact_snapshot(&home, &scope, journal)?;
    owned::register_for_restore(
        &home,
        seed,
        std::slice::from_ref(&owned_db.database_id),
        &std::collections::BTreeMap::new(),
    )?;
    let host = Host::boot_for_restore(&home).await?;
    let result = write_second(
        &host,
        &home,
        &scope,
        &owned_db,
        selected,
        first_stream,
        seed_schema,
        write_record,
    )
    .await;
    let shutdown = host.shutdown_databases().await;
    result?;
    shutdown
}

fn stage_exact_snapshot(
    home: &Path,
    scope: &SnapshotScope<'_>,
    journal: &DevGenesisJournal,
) -> Result<SelectedSnapshot, String> {
    let db = &journal.database_id;
    let key = db_key(scope.seed, db)?;
    let find = |lookup: &ObjectKey| -> Result<&[u8], String> {
        journal
            .uploads
            .iter()
            .find(|entry| entry.target.key(&journal.owner).as_ref() == Ok(lookup))
            .map(|entry| entry.sealed.as_slice())
            .ok_or_else(|| "exact baseline object is missing from the offline journal".into())
    };
    let path = ObjectKey::latest(&journal.owner, db)?;
    let latest: LatestSnapshot = scope.read_metadata(&path, &key, find(&path)?)?;
    latest.validate()?;
    let path =
        ObjectKey::snapshot_manifest(&journal.owner, db, &latest.generation, &latest.manifest_id)?;
    let sealed = find(&path)?;
    latest.verify_manifest_bytes(sealed)?;
    let manifest: DirectSnapshotManifest = scope.read_metadata(&path, &key, sealed)?;
    latest.verify_manifest_identity(&manifest)?;
    validate_native(&manifest)?;
    let path = ObjectKey::streams(&journal.owner, db)?;
    let roster: StreamRegistry = scope.read_metadata(&path, &key, find(&path)?)?;
    check_roster(&manifest, &roster, scope.owner())?;
    let data = owned::Tables::data_dir(home, db);
    native::reserve_destination(&data).map_err(|error| error.to_string())?;
    native::create_layout(&data).map_err(|error| error.to_string())?;
    for file in &manifest.files {
        let path = scope.file_path(db, &manifest.generation, &key, file)?;
        files::install_verified_file(&data, file, &path, &key, find(&path)?)?;
    }
    native::sync_layout(&data).map_err(|error| error.to_string())?;
    Ok(SelectedSnapshot {
        latest,
        manifest,
        roster,
        latest_etag: None,
    })
}

async fn write_second(
    host: &Host,
    home: &Path,
    scope: &SnapshotScope<'_>,
    owned: &OwnedDatabase,
    selected: SelectedSnapshot,
    first_stream: &str,
    seed_schema: &impl std::ops::AsyncFn(&Host, &str) -> Result<(), String>,
    write_record: &impl std::ops::AsyncFn(&Host, &str, &str) -> Result<(), String>,
) -> Result<(), String> {
    bootstrap::adopt(host, scope, owned, &selected).await?;
    let id = &owned.database_id;
    let author = crate::database_author::of(home, id)
        .ok_or("writer B did not open its own native author")?;
    let identity = author.identity();
    let stream = identity.stream.to_hex();
    let progress = OwnerProgress::from_manifest(&selected.manifest)?;
    let mut roster = selected.roster;
    if stream == first_stream
        || roster.streams.len() != 1
        || roster.streams[0].stream != first_stream
        || identity.signer != scope.owner()
    {
        return Err("writer B must use a distinct owner stream from the same baseline".into());
    }
    roster.revision += 1;
    roster.streams.push(RegisteredStream {
        stream: stream.clone(),
        signer: identity.signer.to_hex(),
        first_mutation_seq: 1,
    });
    let paths = DevPaths {
        bundle_journal: home.join("bundle.json"),
        cursor_file: home.join("progress.json"),
        metadata_journal: home.join("metadata.json"),
    };
    progress.persist(&paths.cursor_file)?;
    seed_schema(host, "R2FixtureWriterBRecord").await?;
    write_record(host, "R2FixtureWriterBRecord", "writer-b-first").await?;
    write_record(host, "R2FixtureWriterBRecord", "writer-b-second").await?;
    let staged = stage_first_record(host, id, &roster, &paths).await?;
    if staged != stream {
        return Err("writer B did not stage its own native stream".into());
    }
    Ok(())
}

pub(super) async fn stage_first_record(
    host: &crate::host::Host,
    id: &str,
    roster: &StreamRegistry,
    paths: &crate::log_sync::direct_r2::DevPaths,
) -> Result<String, String> {
    let bundle =
        crate::log_sync::direct_r2::stage_dev_first_bundle(host, id, roster, paths).await?;
    let next = bundle.decoded.next();
    if next.next_bundle_index.get() != 2 || next.next_mutation_seq <= 2 {
        return Err(
            "offline fixture did not separate the file index from native edit sequence".into(),
        );
    }
    Ok(next.stream.to_hex())
}

pub(super) fn persist_fixture_scope(
    root: &Path,
    binding: &super::FixtureScope<'_>,
) -> Result<(), String> {
    let path = root.join("direct-r2-scope.json");
    let nonce = app_identity_crypto::hex_lower(&rand::random::<[u8; 32]>());
    if !crate::log_sync::direct_r2::persist_new(&path, &nonce, binding)? {
        return Err("direct R2 fixture scope already exists".into());
    }
    Ok(())
}

pub(super) async fn stage_first_writer(
    host: &Host,
    id: &str,
    roster: &StreamRegistry,
    paths: &DevPaths,
    seed_schema: &impl std::ops::AsyncFn(&Host, &str) -> Result<(), String>,
    write_record: &impl std::ops::AsyncFn(&Host, &str, &str) -> Result<(), String>,
) -> Result<String, String> {
    seed_schema(host, "R2FixtureRecord").await?;
    write_record(host, "R2FixtureRecord", "writer-a-first").await?;
    write_record(host, "R2FixtureRecord", "writer-a-second").await?;
    stage_first_record(host, id, roster, paths).await
}
