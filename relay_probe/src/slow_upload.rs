//! An upload connection that is slow from its start is replaced, and the blob is sent again.
//! Reference relay only, like `slow_download.rs`: each case runs on a `reference_relay` process of
//! its own (`--relay-bin`) that reads its uploads slowly.
//!
//! The uploader is `relay_transfer`, the one real nodes run, with the rule it ships with
//! (`relay_transfer/src/slow_start.rs`). Two cases, one after the other, because the second one
//! leaves this process with the verdict that its uplink is slow:
//!
//! * `replaced`: the relay reads the first upload at a trickle and later ones at once. The first
//!   connection is replaced after one window, the second sends the whole blob and is answered
//!   200, and the blob that comes back has the SHA-256 of the one that went up.
//! * `slow_link`: the relay reads every upload at that trickle, as on a slow uplink. One
//!   connection is replaced; the fresh one is no faster, so it is kept to its answer, past another
//!   window. A second blob then goes up on one connection: the verdict is remembered, so a slow
//!   uplink pays for the rule once.

use std::path::Path;

use app_identity_crypto::hex_lower;
use relay_transfer::{Attempt, SLOW_FLOOR_BYTES_PER_SECOND, SLOW_WINDOW};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::slow_download::{open, random_blob};
use crate::transfer::put_attempts_json;

/// The rate at which the relay reads a slowed upload: an eighth of the floor.
const TRICKLE_BYTES_PER_SECOND: u64 = SLOW_FLOOR_BYTES_PER_SECOND / 8;
/// Under what the floor allows in one window, so the count of bytes the transport took is under
/// it whatever the kernel buffers hold, and more than a window carries at the trickle rate.
const REPLACED_BLOB_BYTES: u64 = 8 * 1024 * 1024;
/// More than one window at the trickle rate, so the kept connection outlives a window.
const SLOW_LINK_BLOB_BYTES: u64 = 2 * SLOW_WINDOW.as_secs() * TRICKLE_BYTES_PER_SECOND;

pub async fn prove(http: &reqwest::Client, relay_bin: &Path, work: &Path) -> Result<Value, String> {
    let replaced = replaced_case(http, relay_bin, work).await?;
    let (slow_link, remembered) = slow_link_case(http, relay_bin, work).await?;
    for (case, attempts) in [
        ("replaced", &replaced),
        ("slow_link", &slow_link),
        ("slow_link_remembered", &remembered),
    ] {
        eprintln!("slow upload, case {case}: {}", put_attempts_json(attempts));
    }
    Ok(json!({
        "floor_bytes_per_second": SLOW_FLOOR_BYTES_PER_SECOND,
        "window_secs": SLOW_WINDOW.as_secs(),
        "replaced": { "bytes": REPLACED_BLOB_BYTES, "attempts": put_attempts_json(&replaced) },
        "slow_link": { "bytes": SLOW_LINK_BLOB_BYTES, "attempts": put_attempts_json(&slow_link) },
        "slow_link_remembered": {
            "bytes": SLOW_LINK_BLOB_BYTES,
            "attempts": put_attempts_json(&remembered),
        },
    }))
}

/// The relay reads the first upload slowly: that connection is replaced, the second is answered
/// 200, and the blob comes back with its digest.
async fn replaced_case(
    http: &reqwest::Client,
    relay_bin: &Path,
    work: &Path,
) -> Result<Vec<Attempt>, String> {
    let trickle = TRICKLE_BYTES_PER_SECOND.to_string();
    let options = [
        "--upload-bytes-per-second",
        trickle.as_str(),
        "--upload-slow-connections",
        "1",
    ];
    let dir = work.join("slow-upload-relay-replaced");
    let (_relay, client) = open(http, relay_bin, dir, &options).await?;
    let (blob, blob_id) = random_blob(REPLACED_BLOB_BYTES).await?;
    let attempts = client.blob_put_timed(&blob_id, blob).await?.attempts;
    let [first, second] = attempts.as_slice() else {
        return Err(wrong("replaced", "expected two connections", &attempts));
    };
    if first.replaced.is_none() || second.replaced.is_some() || second.outcome != "HTTP 200" {
        return Err(wrong(
            "replaced",
            "the first connection was not replaced, or the second was not answered 200",
            &attempts,
        ));
    }
    let dest = work.join("slow-upload-back");
    let fetched = client.blob_get(&blob_id, REPLACED_BLOB_BYTES, &dest).await;
    let on_disk = std::fs::read(&dest).map(|bytes| hex_lower(&Sha256::digest(&bytes)));
    let _ = std::fs::remove_file(&dest);
    fetched?;
    if on_disk.ok().as_deref() != Some(blob_id.as_str()) {
        return Err(wrong(
            "replaced",
            "the blob that came back does not have the digest of the one sent",
            &attempts,
        ));
    }
    Ok(attempts)
}

/// The relay reads every upload slowly: one connection is replaced and the next is kept to its
/// answer, and a second blob goes up on one connection. Returns the connections of both uploads.
async fn slow_link_case(
    http: &reqwest::Client,
    relay_bin: &Path,
    work: &Path,
) -> Result<(Vec<Attempt>, Vec<Attempt>), String> {
    let trickle = TRICKLE_BYTES_PER_SECOND.to_string();
    let options = ["--upload-bytes-per-second", trickle.as_str()];
    let dir = work.join("slow-upload-relay-slow-link");
    let (_relay, client) = open(http, relay_bin, dir, &options).await?;
    let (blob, blob_id) = random_blob(SLOW_LINK_BLOB_BYTES).await?;
    let slow_link = client.blob_put_timed(&blob_id, blob).await?.attempts;
    let [first, second] = slow_link.as_slice() else {
        return Err(wrong("slow_link", "expected two connections", &slow_link));
    };
    if first.replaced.is_none()
        || second.replaced.is_some()
        || second.outcome != "HTTP 200"
        || second.seconds <= SLOW_WINDOW.as_secs_f64()
    {
        return Err(wrong(
            "slow_link",
            "the second connection, no faster than the first, was not kept past a window to its answer",
            &slow_link,
        ));
    }
    let (blob, blob_id) = random_blob(SLOW_LINK_BLOB_BYTES).await?;
    let remembered = client.blob_put_timed(&blob_id, blob).await?.attempts;
    let [only] = remembered.as_slice() else {
        return Err(wrong(
            "slow_link_remembered",
            "expected one connection: the verdict of a slow uplink was not remembered",
            &remembered,
        ));
    };
    if only.replaced.is_some() || only.outcome != "HTTP 200" {
        return Err(wrong(
            "slow_link_remembered",
            "the upload was not answered 200 on its one connection",
            &remembered,
        ));
    }
    Ok((slow_link, remembered))
}

fn wrong(case: &str, what: &str, attempts: &[Attempt]) -> String {
    format!(
        "slow upload, case {case}: {what}; connections: {}",
        put_attempts_json(attempts)
    )
}
