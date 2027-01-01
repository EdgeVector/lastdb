//! What only this device has of a database, carried over to the store of a newer snapshot: its
//! place in its own stream, the writes that no log holds yet, and the rows about its own
//! proposals and grants.

use std::path::Path;
use std::sync::Arc;

use disk_format::kv::{SIGNED_LOG_GRANT_OPERATION_PREFIX, SIGNED_LOG_SHARE_MINE_PREFIX};
use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::{Entry, OwnStream};
use mutation_log::{Hex32, SignedEntry};

use crate::log_sync::personal::incoming::direct::apply_own;
use crate::log_sync::personal::Ctx;
use crate::log_sync::relay::RelayClient;

/// The spool is read this many entries at a time.
const PAGE: u32 = relay_protocol::MAX_BATCH_U32;
/// Signed-log rows read or written at a time.
const ROWS: usize = 500;

pub(super) struct Carried {
    /// The name of the stream of this device.
    stream: String,
    own: Option<OwnStream>,
    rows: Vec<LogRow>,
}

impl Carried {
    /// Read it from the store that is being replaced. Nothing writes to that store any more.
    /// Its files are in `live` now, and in `kept` when the spool of the new store is filled.
    /// The attachment relay holds the files of the writes through `files_through`.
    pub(super) async fn take(
        ctx: &Ctx<'_>,
        (live, kept): (&Path, &Path),
        files_through: u64,
    ) -> Result<Self, String> {
        let status = ctx.runtime.accepted_status();
        let head = ctx
            .store
            .mutation_manager()
            .local_stream_head()
            .await
            .map_err(|error| format!("the own stream of this device cannot be read: {error}"))?
            .filter(|head| head.seq != 0);
        let rows = own_rows(ctx).await?;
        let Some(head) = head else {
            return if status.head > status.acked {
                Err("writes of this device wait and its stream has no newest entry".into())
            } else {
                Ok(Self {
                    stream: ctx.own_stream.clone(),
                    own: None,
                    rows,
                })
            };
        };
        if status.gap || (status.head > status.acked && status.head != head.seq) {
            return Err("the spool of this device does not end at its newest entry".into());
        }
        let mut unsent: Vec<Entry> = Vec::new();
        let mut after = status.acked;
        while after < status.head {
            let runtime = Arc::clone(&ctx.runtime);
            let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, PAGE))
                .await
                .map_err(|_| "the spool reader stopped".to_owned())?
                .map_err(|error| format!("the spool of this device cannot be read: {error:?}"))?;
            if page.items.is_empty() {
                return Err("the spool of this device ends too early".into());
            }
            for mut entry in page.items {
                after = entry.sequence;
                for file in entry.file.iter_mut().chain(&mut entry.extra_files) {
                    if after > files_through {
                        return Err("a file was written during the catch-up".into());
                    }
                    let inside = file.path.strip_prefix(live);
                    file.path = kept.join(inside.map_err(|_| "a spooled file is elsewhere")?);
                }
                unsent.push(entry);
            }
        }
        let own = Some(OwnStream {
            head,
            sent: status.acked,
            unsent,
        });
        let stream = ctx.own_stream.clone();
        Ok(Self { stream, own, rows })
    }

    /// The newest entry of this device that `store` holds from a log or a snapshot.
    pub(super) async fn held_in(&self, store: &FoldDB) -> Result<Option<ReplayStreamHead>, String> {
        let mut rows = store
            .mutation_manager()
            .replay_stream_heads(std::slice::from_ref(&self.stream))
            .await
            .map_err(|error| format!("the own stream head could not be read: {error}"))?;
        Ok(rows.pop().flatten())
    }

    /// The stream of this device, as the store of the snapshot takes it. `held` is the newest
    /// entry of this device in the snapshot. It can be past what this device saw confirmed.
    pub(super) fn own_after(
        &self,
        held: Option<&ReplayStreamHead>,
    ) -> Result<Option<OwnStream>, String> {
        let Some(own) = &self.own else {
            return Ok(None);
        };
        let (mut sent, through) = (own.sent, held.map_or(0, |held| held.seq));
        if through > sent {
            let same = own.unsent.iter().find(|entry| entry.sequence == through);
            let same = same.map(signed).transpose()?;
            if same.map(|entry| entry.id().to_hex()) != held.map(|held| held.hash.clone()) {
                return Err("the snapshot holds other writes of this device".into());
            }
            sent = through;
        } else if through < sent && !own.unsent.is_empty() {
            return Err("the snapshot lacks writes that this device sent".into());
        }
        let rest = own.unsent.iter().filter(|entry| entry.sequence > sent);
        Ok(Some(OwnStream {
            head: own.head.clone(),
            sent,
            unsent: rest.cloned().collect(),
        }))
    }

    /// Write it to the store of the snapshot, which took `own_after` already.
    pub(super) async fn apply(&self, ctx: &Ctx<'_>, relay: &str) -> Result<(), String> {
        let manager = ctx.store.mutation_manager();
        for rows in self.rows.chunks(ROWS) {
            manager
                .stage_signed_log_rows(rows)
                .await
                .map_err(|error| format!("the own rows of this device were not kept: {error}"))?;
        }
        let held = ctx.own_head().await?;
        let Some(own) = self.own_after(held.as_ref())? else {
            return Ok(());
        };
        if own.unsent.is_empty() {
            return Ok(());
        }
        let entries: Vec<_> = own.unsent.iter().map(signed).collect::<Result<_, _>>()?;
        apply_own(ctx, &RelayClient::for_host(ctx.host, relay)?, &entries).await?;
        // The head row of the own stream names the last entry that was sent.
        let sent = held.unwrap_or(ReplayStreamHead {
            seq: 0,
            hash: Hex32::ZERO.to_hex(),
            time_ms: 0,
            paused: false,
        });
        manager
            .set_replay_stream_head(&ctx.own_stream, &sent)
            .await
            .map_err(|error| format!("the own stream head could not be written: {error}"))
    }
}

fn signed(entry: &Entry) -> Result<SignedEntry, String> {
    SignedEntry::from_frame(&entry.signed)
        .map_err(|_| "a spool entry is not a signed entry of this device".into())
}

async fn own_rows(ctx: &Ctx<'_>) -> Result<Vec<LogRow>, String> {
    let manager = ctx.store.mutation_manager();
    let mut rows = Vec::new();
    for prefix in [
        SIGNED_LOG_SHARE_MINE_PREFIX,
        SIGNED_LOG_GRANT_OPERATION_PREFIX,
    ] {
        let mut after: Option<String> = None;
        loop {
            let page = manager
                .signed_log_rows(prefix, after.as_deref(), ROWS)
                .await
                .map_err(|error| format!("the own rows of this device cannot be read: {error}"))?;
            let full = page.len() == ROWS;
            after = page.last().map(|(key, _)| key.clone());
            rows.extend(page.into_iter().map(|(key, value)| LogRow {
                key,
                value: Some(value),
            }));
            if !full {
                break;
            }
        }
    }
    Ok(rows)
}
