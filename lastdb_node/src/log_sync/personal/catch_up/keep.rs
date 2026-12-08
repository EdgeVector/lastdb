//! Step 2 of the catch-up: copy this device's own stream out of the store that the snapshot
//! replaces.

use std::sync::Arc;

use super::super::snapshot_manifest as manifest;
use super::super::snapshot_state::file_of;
use super::super::{cited, Ctx};
use super::mark::{entry_path, file_path, Own, Unsent, KEPT};
use crate::log_sync::relay::StreamHead as RelayStream;
use crate::profile::private_fs as disk;

/// The spool is read this many entries at a time.
const PAGE: u32 = relay_protocol::MAX_BATCH_U32;

/// Step 2: copy this device's own stream out of the store that the snapshot replaces. `None`
/// when the device signed no entry of the database. `relay` is the relay's head of the stream.
/// A device whose stream the relay does not hold as the device left it is refused.
pub(super) async fn keep(
    ctx: &Ctx<'_>,
    relay: Option<&RelayStream>,
) -> Result<Option<Own>, String> {
    const CANNOT: &str = "this device cannot continue its stream on this database";
    let head = ctx
        .store
        .mutation_manager()
        .local_stream_head()
        .await
        .map_err(|error| format!("{CANNOT}: {error}"))?;
    let Some(head) = head else {
        return Ok(None);
    };
    let status = ctx.runtime.accepted_status();
    if status.gap || status.head != head.seq {
        return Err(format!(
            "{CANNOT}: its spool ends at entry {} and the newest entry it signed is {}",
            status.head, head.seq
        ));
    }
    let relay_seq = relay.map_or(0, |stream| stream.head_seq);
    if relay_seq < status.acked || relay_seq > head.seq {
        return Err(format!(
            "{CANNOT}: the relay holds its entries through {relay_seq}, and the device sent \
             them through {} and signed them through {}",
            status.acked, head.seq
        ));
    }
    if let (Some(row), Some(relay)) = (ctx.own_head().await?, relay) {
        if row.seq == relay.head_seq && row.hash != relay.head_hash {
            return Err(format!(
                "{CANNOT}: the relay's head of this device's stream, entry {}, is not the entry \
                 in the device's own head row",
                row.seq
            ));
        }
    }
    let dir = file_of(&ctx.host.home, &ctx.database_id, KEPT);
    manifest::remove_tree(&dir)
        .and_then(|()| std::fs::create_dir_all(dir.parent().unwrap_or(&dir)))
        .and_then(|()| manifest::reserve_destination(&dir))
        .map_err(|error| format!("the own stream of this database cannot be kept: {error}"))?;
    let failed = |error: std::io::Error| format!("an unsent entry cannot be kept: {error}");
    let mut unsent = Vec::new();
    let mut after = status.acked;
    while after < head.seq {
        let runtime = Arc::clone(&ctx.runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool of this device could not be read: {error:?}"))?;
        if page.items.is_empty() {
            return Err(format!(
                "{CANNOT}: its spool holds no entry after {after}, and the stream ends at {}",
                head.seq
            ));
        }
        for item in page.items {
            disk::write_private(&entry_path(&dir, item.sequence), &item.signed).map_err(failed)?;
            if let Some(file) = &item.file {
                let sealed = std::fs::read(&file.path).map_err(failed)?;
                disk::write_private(&file_path(&dir, item.sequence), &sealed).map_err(failed)?;
            }
            unsent.push(Unsent {
                sequence: item.sequence,
                file: item.file.map(|file| (file.sha256, file.bytes)),
            });
            after = item.sequence;
        }
    }
    let mut mine = cited::mine_rows(&ctx.store).await?;
    mine.extend(grant_operation_rows(&ctx.store).await?);
    Ok(Some(Own {
        head,
        sent: status.acked,
        unsent,
        mine,
    }))
}

async fn grant_operation_rows(
    store: &fold_db::fold_db_core::FoldDB,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    const ROW_PAGE: usize = 500;
    let manager = store.mutation_manager();
    let prefix = crate::log_sync::grant_operation::PREFIX;
    let mut rows = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(prefix, after.as_deref(), ROW_PAGE)
            .await
            .map_err(|error| format!("grant operation rows could not be read: {error}"))?;
        let full = page.len() == ROW_PAGE;
        after = page.last().map(|(key, _)| key.clone()).or(after);
        rows.extend(page);
        if !full {
            return Ok(rows);
        }
    }
}
