//! Recover overwritten compatible record predecessors and lowered-window records from the
//! local spool.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{Mutation, Schema};
use mutation_log::{EntryHeader, EntryId, SealOpener, SignedEntry, StreamKind};

use super::super::apply::{failed, stamp_of};
use super::super::body::{self, Change, RecordChange};
use super::super::{cited, Ctx};
use super::recover_select::materialize_digest;
use crate::log_sync::relay::RelayClient;

const SPOOL_PAGE: u32 = relay_protocol::MAX_BATCH_U32;

pub(super) type RecoveredRecords = BTreeMap<String, Vec<(ReplayStamp, Mutation)>>;

pub(super) struct LoweredWindowData {
    pub(super) records: RecoveredRecords,
    pub(super) synthetic_tombstones: Vec<String>,
    pub(super) live_synthetic_subslots: Vec<String>,
}

pub(super) struct ReconcileOutcome {
    pub(super) deferred: Vec<String>,
    pub(super) recovered: RecoveredRecords,
}

pub(super) struct RecoveryScope<'a> {
    applying: (&'a str, u64),
    target: &'a Schema,
    floor: &'a ReplayStamp,
    ceiling: Option<&'a ReplayStamp>,
    digests: Option<&'a BTreeSet<String>>,
}

#[derive(Clone)]
pub(super) struct Candidate {
    pub(super) digest: String,
    pub(super) header: EntryHeader,
    pub(super) file_sha256: Option<String>,
    pub(super) record: RecordChange,
    pub(super) accepted: Option<EntryId>, // proposal whose signer is the record writer
    pub(super) spooled_file: Option<PathBuf>,
}

/// Reconcile stored records of `schema_name` against `floor` and optional pruned
/// `target`, recovering any compatible post-floor predecessors from the local spool.
pub(super) async fn reconcile_with_recovery(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    applying: (&str, u64),
    schema_name: &str,
    floor: &ReplayStamp,
    target: Option<&Schema>,
) -> Result<ReconcileOutcome, String> {
    let manager = ctx.store.mutation_manager();
    let fail = |error| failed("a schema of another device could not be reconciled", &error);
    let mut deferred_recovered = BTreeMap::new();
    if let Some(target_schema) = target {
        let targets = manager
            .find_incompatible_replay_digests(schema_name, floor, target_schema)
            .await
            .map_err(fail)?;
        if !targets.is_empty() {
            let digest_set: BTreeSet<String> = targets.into_keys().collect();
            let scope = RecoveryScope {
                applying,
                target: target_schema,
                floor,
                ceiling: None,
                digests: Some(&digest_set),
            };
            let materialized = collect_materialized(ctx, client, &scope).await?;
            for (digest, entries) in materialized {
                if entries.is_empty() {
                    continue;
                }
                if let Some(deferred) = manager
                    .recover_live_incompatible_digest(schema_name, floor, target_schema, entries)
                    .await
                    .map_err(fail)?
                {
                    deferred_recovered.insert(digest, deferred);
                }
            }
        }
    }
    let deferred = manager
        .reconcile_replay_schema_floor(schema_name, floor, target, &deferred_recovered)
        .await
        .map_err(fail)?;
    Ok(ReconcileOutcome {
        deferred,
        recovered: deferred_recovered,
    })
}

/// Collect and materialize compatible records of `target` in
/// `(new_drop, old_drop]` when an out-of-order schema operation lowers `drop-winner`.
pub(super) async fn collect_window_recovery(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    applying: (&str, u64),
    target: &Schema,
    new_drop: &ReplayStamp,
    old_drop: &ReplayStamp,
) -> Result<LoweredWindowData, String> {
    let (_, live_synthetic_subslots, synthetic_tombstones) = ctx
        .store
        .mutation_manager()
        .scan_lowered_window_state(&target.name, old_drop)
        .await
        .map_err(|error| failed("a schema lowered window could not be scanned", &error))?;
    let scope = RecoveryScope {
        applying,
        target,
        floor: new_drop,
        ceiling: Some(old_drop),
        digests: None,
    };
    let records = collect_materialized(ctx, client, &scope).await?;
    Ok(LoweredWindowData {
        records,
        synthetic_tombstones,
        live_synthetic_subslots,
    })
}

async fn collect_materialized(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    scope: &RecoveryScope<'_>,
) -> Result<RecoveredRecords, String> {
    let mut candidates = BTreeMap::new();
    collect_from_spool(ctx, scope, &mut candidates).await?;
    super::recover_blob::apply_notices(&mut candidates)?;
    name_proposers(ctx, &mut candidates).await?;
    let mut grouped: BTreeMap<String, Vec<(ReplayStamp, Candidate)>> = BTreeMap::new();
    for (stamp, cand) in candidates {
        grouped
            .entry(cand.digest.clone())
            .or_default()
            .push((stamp, cand));
    }
    let mut out = BTreeMap::new();
    for (digest, list) in grouped {
        let entries = materialize_digest(ctx, client, list).await?;
        if !entries.is_empty() {
            out.insert(digest, entries);
        }
    }
    super::recover_select::protect_missing(ctx, &out)?;
    Ok(out)
}

/// An owner write that accepts a proposal names the proposer as the writer of the record:
/// the write names the proposal by its entry id, and the cited proposal names its signer.
async fn name_proposers(
    ctx: &Ctx<'_>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<(), String> {
    let accepted: Vec<EntryId> = candidates.values().filter_map(|c| c.accepted).collect();
    if accepted.is_empty() {
        return Ok(());
    }
    let proposals = cited::load(ctx, &accepted).await?;
    for candidate in candidates.values_mut() {
        let cited = candidate.accepted.and_then(|id| proposals.get(&id));
        if let Some(meta) = cited.filter(|meta| meta.proposal) {
            candidate.record.mutation.writer = Some(meta.position.signer.to_hex());
        }
    }
    Ok(())
}

async fn collect_from_spool(
    ctx: &Ctx<'_>,
    scope: &RecoveryScope<'_>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) -> Result<(), String> {
    let status = ctx.runtime.accepted_status();
    let mut after = status.acked;
    if status.head <= after {
        return Ok(());
    }
    let own_cap = (scope.applying.0 == ctx.own_stream).then(|| scope.applying.1.saturating_sub(1));
    loop {
        if own_cap.is_some_and(|cap| after >= cap) {
            break;
        }
        let runtime = Arc::clone(&ctx.runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, SPOOL_PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool of this device could not be read: {error:?}"))?;
        if page.items.is_empty() {
            break;
        }
        for item in page.items {
            if own_cap.is_some_and(|cap| item.sequence > cap) {
                return Ok(());
            }
            after = item.sequence;
            let entry = mutation_log::SignedEntry::from_frame(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry of this device".to_owned())?;
            consider_entry(ctx, scope, entry, item.file.map(|f| f.path), candidates);
        }
    }
    Ok(())
}

fn consider_entry(
    ctx: &Ctx<'_>,
    scope: &RecoveryScope<'_>,
    entry: SignedEntry,
    spooled_file: Option<PathBuf>,
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
) {
    let SignedEntry::Data { header, body } = entry else {
        return;
    };
    let stamp = stamp_of(&header);
    if body.stream != StreamKind::Direct
        || &stamp <= scope.floor
        || scope.ceiling.is_some_and(|cap| &stamp > cap)
    {
        return;
    }
    let Some(plain) = ctx.sealer.open(&header, &body.payload) else {
        return;
    };
    let Ok(Change::Record(mut record)) = body::parse(&plain).and_then(|a| body::classify(&a))
    else {
        return;
    };
    let by_owner = header.signer == ctx.owner_key();
    if record.mutation.schema_name != scope.target.name
        || record.mutation.missing_notice && !by_owner
    {
        return;
    }
    if !by_owner {
        record.mutation.writer = Some(header.signer.to_hex());
    }
    let accepted = body.incorporated_from.filter(|_| by_owner);
    let Ok(file_marker) =
        super::recover_blob::verified_marker(&record.file, body.file.is_some(), by_owner)
    else {
        return;
    };
    let inline_ref = record
        .inline
        .as_ref()
        .or(record.mutation.inline_write.as_ref());
    let Some(digest) = ctx
        .store
        .mutation_manager()
        .replay_recovery_record_digest(scope.target, &record.mutation, file_marker, inline_ref)
        .filter(|digest| scope.digests.is_none_or(|set| set.contains(digest)))
    else {
        return;
    };
    let file_sha256 = body.file.map(|file| file.to_hex());
    merge_candidate(
        candidates,
        stamp,
        Candidate {
            digest,
            header,
            file_sha256,
            record: *record,
            accepted,
            spooled_file,
        },
    );
}

fn merge_candidate(
    candidates: &mut BTreeMap<ReplayStamp, Candidate>,
    stamp: ReplayStamp,
    cand: Candidate,
) {
    if let Some(existing) = candidates.get_mut(&stamp) {
        if existing.spooled_file.is_none() && cand.spooled_file.is_some() {
            existing.spooled_file = cand.spooled_file;
        }
        return;
    }
    candidates.insert(stamp, cand);
}
