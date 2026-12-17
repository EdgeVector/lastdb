//! Native append and fresh-home restore steps for the opt-in provider proof.

use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

use lastdb_node::host::{Host, IDENTITY_KEY_FILE};
use lastdb_node::log_sync::direct_r2::{
    restore_dev_through, DevDriver, DevDriverConfig, DevPaths, DevRestorePermit, OwnerProgress,
};
use mutation_log::EntryId;
use relay_protocol::r2_sync::{BundleCursor, SnapshotCursor};

use super::ProofTransport;

pub(super) fn enabled(resume: bool) -> Result<bool, String> {
    let append = std::env::var("LASTDB_DIRECT_R2_PROOF_APPEND").as_deref() == Ok("1");
    if append
        && (resume
            || std::env::var("LASTDB_ISOLATED_COPY").as_deref() != Ok("1")
            || std::env::var("LASTDB_DIRECT_R2_PROOF").as_deref() != Ok("1"))
    {
        return Err("native append needs a fresh fixture and explicit isolated proof flags".into());
    }
    Ok(append)
}

pub(super) async fn publish(
    root: &Path,
    paths: &DevPaths,
    config: impl FnOnce(DevPaths) -> Result<DevDriverConfig, String>,
    transport: &ProofTransport<'_>,
    first: BundleCursor,
    a1: &SnapshotCursor,
) -> Result<(SnapshotCursor, u64), String> {
    let mut driver = DevDriver::open(config(copy_first_outbox(paths, root)?)?)?;
    let host = Host::boot_for_restore(root).await?;
    let result = prove_next_native_file(&host, &mut driver, transport, first, a1).await;
    let closed = host.shutdown_databases().await;
    let a2 = result?;
    closed?;
    Ok((a2, 3))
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
    if step.clone_conflict
        || step.blocked != 0
        || driver.progress().streams.get(&stream) != Some(a1)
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
        return Err(
            "A2 needs the next physical file number, not the next mutation sequence".into(),
        );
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
        return Err(
            "A2 differs from confirmed native progress or did not advance both counters".into(),
        );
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

pub(super) async fn restore_fresh(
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
