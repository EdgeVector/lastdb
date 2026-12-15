//! The LastDB versions this device saw on the streams it reads.
//!
//! Every signed change carries two versions in its header: `needs`, the oldest LastDB that
//! understands it, and `written_by`, the LastDB that signed it. For each stream this device
//! reads it keeps one small row, `share/versions/<signer>:<stream>`: the highest `needs` among
//! the entries it read there and the `written_by` of the newest. The status of the database
//! shows the rows beside this build's own version, so a person can see which devices and
//! members still run an older LastDB. Nothing here decides anything: `written_by` is never a
//! reason to accept or refuse an entry.
//!
//! The rows are kept once a turn, in one batch, from what the read of that turn saw.

use std::collections::BTreeMap;

use fold_db::fold_db_core::mutation_manager::LogRow;
use lastdb_api::{StatusStreamVersions, StatusVersions};
use mutation_log::{SeenVersions, SignedEntry, THIS_BUILD};

use super::Ctx;

const SEEN: &str = disk_format::kv::SIGNED_LOG_SHARE_VERSIONS_PREFIX;
const PAGE: usize = 1000;

/// What a read saw, by the head-row name of the stream: `<signer>:<stream>`.
pub(super) type Seen = BTreeMap<String, SeenVersions>;

/// Note the versions of `entry`, the newest entry read of `stream` so far.
pub(super) fn see(seen: &mut Seen, stream: &str, entry: &SignedEntry) {
    let header = entry.header();
    let one = SeenVersions::of(header.needs, header.written_by);
    seen.entry(stream.to_owned())
        .and_modify(|before| *before = before.then(one))
        .or_insert(one);
}

/// Add what a later pass of the same turn saw.
pub(super) fn merge(seen: &mut Seen, later: Seen) {
    for (stream, one) in later {
        seen.entry(stream)
            .and_modify(|before| *before = before.then(one))
            .or_insert(one);
    }
}

async fn kept(ctx: &Ctx<'_>) -> Result<Seen, String> {
    let manager = ctx.store.mutation_manager();
    let mut found = Seen::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(SEEN, after.as_deref(), PAGE)
            .await
            .map_err(|error| format!("the versions seen could not be read: {error}"))?;
        let full = page.len() == PAGE;
        after = page.last().map(|(key, _)| key.clone());
        for (key, value) in page {
            if let Some(one) = SeenVersions::from_bytes(&value) {
                found.insert(key.strip_prefix(SEEN).unwrap_or(&key).to_owned(), one);
            }
        }
        if !full {
            break;
        }
    }
    Ok(found)
}

async fn keep(ctx: &Ctx<'_>, seen: Option<&Seen>) -> Result<Seen, String> {
    let mut kept = kept(ctx).await?;
    let mut rows = Vec::new();
    for (stream, one) in seen.into_iter().flatten() {
        let next = kept.get(stream).map_or(*one, |before| before.then(*one));
        if kept.insert(stream.clone(), next) != Some(next) {
            rows.push(LogRow {
                key: format!("{SEEN}{stream}"),
                value: Some(next.to_bytes()),
            });
        }
    }
    if !rows.is_empty() {
        ctx.store
            .mutation_manager()
            .stage_signed_log_rows(&rows)
            .await
            .map_err(|error| format!("the versions seen could not be kept: {error}"))?;
    }
    Ok(kept)
}

/// Keep what the read of this turn saw, and give the readout of the database: this build's
/// version, and for each stream this device read, the highest `needs` and the newest
/// `written_by`. A row that could not be read or kept leaves the readout with this build's
/// version only; the next turn tries again.
pub(super) async fn record(ctx: &Ctx<'_>, seen: Option<&Seen>) -> StatusVersions {
    let kept = keep(ctx, seen).await.unwrap_or_else(|error| {
        tracing::warn!(
            target: "lastdbd::log_sync",
            id = %ctx.database_id,
            %error,
            "the LastDB versions seen on the streams of a database were not kept this turn"
        );
        Seen::new()
    });
    StatusVersions {
        this: THIS_BUILD.to_string(),
        streams: kept
            .into_iter()
            .map(|(stream, one)| StatusStreamVersions {
                stream,
                written_by: one.written_by.to_string(),
                needs: one.needs.to_string(),
            })
            .collect(),
    }
}
