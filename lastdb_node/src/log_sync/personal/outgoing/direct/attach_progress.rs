//! Map sealed attachment digests of one Direct Sync batch onto content SHA-256
//! progress rows for the app API.

use std::collections::HashMap;

use mutation_log::{SealOpener, SignedEntry};
use zeroize::Zeroizing;

use super::super::super::Ctx;
use super::super::Batch;
use crate::accepted_body::{self, Change, RecordFile};
use crate::log_sync::personal::attachment_name::Transfer;
use crate::personal_seal::Sealer;

/// One file's upload: content SHA-256, sealed digests in put order, totals.
pub(super) struct Plan {
    pub(super) sha: String,
    pub(super) digests: Vec<String>,
    pub(super) bytes_total: u64,
    pub(super) chunks_total: Option<u64>,
}

/// Progress plans for the sealed files about to upload.
pub(super) async fn plans(
    ctx: &Ctx<'_>,
    batch: &Batch,
    sources: &[Transfer],
) -> Result<Vec<Plan>, String> {
    let sealer = ctx.sealer.clone();
    let entries: Vec<_> = batch.entries.clone();
    let sizes: HashMap<String, u64> = sources
        .iter()
        .map(|source| (source.file.sha256.clone(), source.file.bytes))
        .collect();
    tokio::task::spawn_blocking(move || build(&sealer, &entries, &sizes))
        .await
        .map_err(|_| "the attachment progress worker stopped".to_owned())?
}

fn build(
    sealer: &Sealer,
    entries: &[SignedEntry],
    sizes: &HashMap<String, u64>,
) -> Result<Vec<Plan>, String> {
    let mut plans = Vec::new();
    for entry in entries {
        let SignedEntry::Data { header, body } = entry else {
            continue;
        };
        let Some(manifest) = body.file.as_ref() else {
            continue;
        };
        let plain = Zeroizing::new(
            sealer
                .open(header, &body.payload)
                .ok_or("cannot open a sealed attachment entry for transfer progress")?,
        );
        let accepted = accepted_body::parse(&plain)?;
        let Change::Record(change) = accepted_body::classify(&accepted)? else {
            continue;
        };
        let RecordFile::Put(marker) = &change.file else {
            continue;
        };
        let mut digests = vec![manifest.to_hex()];
        if let Some(extras) = change.transfer_blobs.as_ref() {
            digests.extend(extras.iter().cloned());
        }
        let mut bytes_total = 0u64;
        for digest in &digests {
            bytes_total = bytes_total.saturating_add(*sizes.get(digest).unwrap_or(&0));
        }
        if bytes_total == 0 {
            continue;
        }
        let chunks_total = change
            .transfer_blobs
            .as_ref()
            .map(|extras| extras.len() as u64 + 1);
        plans.push(Plan {
            sha: marker.sha256.clone(),
            digests,
            bytes_total,
            chunks_total,
        });
    }
    Ok(plans)
}
