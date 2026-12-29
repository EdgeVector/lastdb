//! Stage a snapshot renewal into a fresh per-snapshot R2 prefix.

use std::collections::BTreeMap;

use app_identity_crypto::hex_lower;
use cloud_log_storage::{
    directory::{stream_tag, AnnouncementKind},
    DirectSnapshotManifest, RegisteredStream, StreamRegistry, FIRST_BUNDLE_INDEX,
};
use zeroize::Zeroizing;

use super::super::{db_key, SnapshotScope};
use crate::log_sync::direct_r2::{facts, DirectWriter};
use crate::log_sync::personal::direct_capture::CapturedOwnerSnapshot;
use crate::log_sync::personal::Ctx;

pub(super) struct Target<'s> {
    pub cut: CapturedOwnerSnapshot,
    pub roster: StreamRegistry,
    pub scope: SnapshotScope<'s>,
    pub write: DirectWriter,
    pub expected_epoch: Option<u64>,
    pub new_prefix: Option<String>,
    /// Next bundle index of each stream at capture time (before resetting to 1).
    pub cut_bundles: BTreeMap<String, u64>,
    /// Owner's own last mutation sequence captured in the snapshot.
    pub cut_owner_seq: u64,
}

pub(super) async fn prepare<'s>(
    ctx: &Ctx<'_>,
    write: &DirectWriter,
    roster: &StreamRegistry,
    mut cut: CapturedOwnerSnapshot,
    seed: &'s Zeroizing<[u8; 32]>,
    rotating: bool,
) -> Result<Target<'s>, String> {
    if !rotating {
        let scope = SnapshotScope::from_seed(seed).with_prefix(write.prefix().map(str::to_owned));
        return Ok(Target {
            cut,
            roster: roster.clone(),
            scope,
            write: write.clone(),
            expected_epoch: None,
            new_prefix: None,
            cut_bundles: BTreeMap::new(),
            cut_owner_seq: 0,
        });
    }
    let cut_bundles: BTreeMap<String, u64> = cut
        .manifest
        .cursors
        .iter()
        .map(|cursor| (cursor.stream.clone(), cursor.next_bundle_index.get()))
        .collect();
    let cut_owner_seq = cut
        .manifest
        .cursors
        .iter()
        .find(|cursor| cursor.stream == ctx.device_hex)
        .map_or(0, |cursor| cursor.next_mutation_seq.saturating_sub(1));
    let loc = write
        .fetch_location(&ctx.database_id)
        .await
        .map_err(String::from)?;
    let new_prefix = hex_lower(&rand::random::<[u8; 32]>());
    let owner_stream = RegisteredStream {
        signer: ctx.identity.signer.to_hex(),
        stream: ctx.identity.stream.to_hex(),
        first_mutation_seq: 1,
    };
    let new_roster = StreamRegistry {
        creation_id: cut.manifest.creation_id.clone(),
        generation: new_prefix.clone(),
        revision: 1,
        streams: vec![owner_stream],
    };
    cut.manifest.generation.clone_from(&new_prefix);
    cut.manifest.revision = 1;
    cut.manifest.roster_revision = 1;
    cut.manifest
        .cursors
        .retain(|cursor| cursor.stream == ctx.device_hex);
    for cursor in &mut cut.manifest.cursors {
        cursor.next_bundle_index = FIRST_BUNDLE_INDEX;
    }
    let scope = SnapshotScope::from_seed(seed).with_prefix(Some(new_prefix.clone()));
    let staged_write = write.with_prefix(Some(new_prefix.clone()));
    Ok(Target {
        cut,
        roster: new_roster,
        scope,
        write: staged_write,
        expected_epoch: Some(loc.prefix_epoch),
        new_prefix: Some(new_prefix),
        cut_bundles,
        cut_owner_seq,
    })
}

pub(super) async fn register_owner(
    ctx: &Ctx<'_>,
    scope: &SnapshotScope<'_>,
    write: &DirectWriter,
    seed: &[u8; 32],
    roster: &StreamRegistry,
    manifest: &DirectSnapshotManifest,
    prefix: Option<&str>,
) -> Result<(), String> {
    let owner_row = roster
        .streams
        .first()
        .ok_or("direct R2 rotated roster missing owner stream")?;
    let key = db_key(seed, &ctx.database_id)?;
    let sealed_reg = facts::seal_registration_at(
        &scope.signer,
        &key,
        &facts::RegistrationScope {
            locator: &scope.locator,
            database: &ctx.database_id,
            prefix,
            creation: &manifest.creation_id,
            generation: &manifest.generation,
        },
        owner_row,
    )?;
    let reg_kind = AnnouncementKind::Register {
        stream_tag: stream_tag(&owner_row.stream)?,
    };
    write
        .publish_fact(&ctx.database_id, reg_kind, &sealed_reg)
        .await
}

pub(super) async fn activate(
    ctx: &Ctx<'_>,
    write: &DirectWriter,
    expected_epoch: Option<u64>,
    new_prefix: Option<&str>,
    cut_owner_seq: u64,
) -> Result<(), String> {
    let (Some(expected_epoch), Some(prefix)) = (expected_epoch, new_prefix) else {
        return Ok(());
    };
    if ctx.runtime.accepted_status().acked > cut_owner_seq {
        return Err(
            "direct R2 local writes confirmed during snapshot upload; deferring rotation".into(),
        );
    }
    write
        .activate_prefix(&ctx.database_id, expected_epoch, prefix)
        .await
        .map_err(String::from)?;
    Ok(())
}
