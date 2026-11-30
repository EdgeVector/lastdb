//! A slow download connection is replaced, and the download continues where it was. Reference
//! relay only: the object store of a deployed relay cannot be told to be slow, so each case runs
//! on a `reference_relay` process of its own (`--relay-bin`) that slows its downloads.
//!
//! The downloader is `relay_transfer`, the one real nodes run, with the floor and the window it
//! ships with (`SLOW_FLOOR_BYTES_PER_SECOND` over `SLOW_WINDOW`). Three cases, at the same time:
//!
//! * `replaced`: the first connection trickles and later ones do not. The first is replaced
//!   after one window, the second asks for the bytes from the offset the first reached
//!   (`Range`, HTTP 206) and delivers exactly the rest.
//! * `range_ignored`: the same, on a store that answers a `Range` request with HTTP 200 and the
//!   whole file. The download starts over on that answer.
//! * `slow_link`: every connection is under the floor, as on a slow home link. One connection is
//!   replaced; the fresh one is no faster, so the rule turns off and that connection carries the
//!   download to its end, past another window.
//!
//! In each case the file that arrives has the length and the SHA-256 of the blob that went up,
//! read back from disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use app_identity_crypto::hex_lower;
use rand::RngCore;
use relay_transfer::{DownloadAttempt, SLOW_FLOOR_BYTES_PER_SECOND, SLOW_WINDOW};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::chain::{Chain, Publisher};
use crate::identity::{new_device_id, Actor, DbBirth};
use crate::relay::RelayClient;
use crate::spawn::SpawnedRelay;
use crate::transfer::attempts_json;

/// A connection that trickles: an eighth of the floor.
const TRICKLE_BYTES_PER_SECOND: u64 = SLOW_FLOOR_BYTES_PER_SECOND / 8;
/// A slow link: half of the floor, on every connection.
const SLOW_LINK_BYTES_PER_SECOND: u64 = SLOW_FLOOR_BYTES_PER_SECOND / 2;
/// More than one window carries at the trickle rate, so the first connection cannot finish in it.
const TRICKLE_BLOB_BYTES: u64 = 16 * 1024 * 1024;
/// Three windows of a slow link: one for the replaced connection, and more than one for the
/// connection that must then be kept.
const SLOW_LINK_BLOB_BYTES: u64 = 3 * SLOW_WINDOW.as_secs() * SLOW_LINK_BYTES_PER_SECOND;

struct Case {
    name: &'static str,
    options: Vec<String>,
    blob_bytes: u64,
}

pub async fn prove(http: &reqwest::Client, relay_bin: &Path, work: &Path) -> Result<Value, String> {
    let first_only = |more: &[&str]| {
        let mut options = vec![
            "--download-bytes-per-second".to_owned(),
            TRICKLE_BYTES_PER_SECOND.to_string(),
            "--download-slow-connections".to_owned(),
            "1".to_owned(),
        ];
        options.extend(more.iter().map(|option| (*option).to_owned()));
        options
    };
    let cases = [
        Case {
            name: "replaced",
            options: first_only(&[]),
            blob_bytes: TRICKLE_BLOB_BYTES,
        },
        Case {
            name: "range_ignored",
            options: first_only(&["--download-ignore-range"]),
            blob_bytes: TRICKLE_BLOB_BYTES,
        },
        Case {
            name: "slow_link",
            options: vec![
                "--download-bytes-per-second".to_owned(),
                SLOW_LINK_BYTES_PER_SECOND.to_string(),
            ],
            blob_bytes: SLOW_LINK_BLOB_BYTES,
        },
    ];
    let [replaced, range_ignored, slow_link] = &cases;
    let (replaced, range_ignored, slow_link) = tokio::try_join!(
        run(http, relay_bin, work, replaced),
        run(http, relay_bin, work, range_ignored),
        run(http, relay_bin, work, slow_link),
    )?;
    expect_replaced(&replaced)?;
    expect_range_ignored(&range_ignored)?;
    expect_slow_link(&slow_link)?;
    Ok(json!({
        "floor_bytes_per_second": SLOW_FLOOR_BYTES_PER_SECOND,
        "window_seconds": SLOW_WINDOW.as_secs(),
        "replaced": replaced.report(),
        "range_ignored": range_ignored.report(),
        "slow_link": slow_link.report(),
    }))
}

/// What one case downloaded.
struct Ran {
    name: &'static str,
    size: u64,
    seconds: f64,
    attempts: Vec<DownloadAttempt>,
}

impl Ran {
    fn report(&self) -> Value {
        json!({
            "bytes": self.size,
            "download_seconds": self.seconds,
            "attempts": attempts_json(&self.attempts),
        })
    }

    fn wrong(&self, what: &str) -> String {
        format!(
            "slow download, case {}: {what}; connections: {}",
            self.name,
            attempts_json(&self.attempts)
        )
    }

    /// The two connections of a case: the one that was replaced for being slow, and the next.
    fn replaced_then_next(&self) -> Result<(&DownloadAttempt, &DownloadAttempt), String> {
        let [first, second] = self.attempts.as_slice() else {
            return Err(self.wrong("expected two connections"));
        };
        if first.replaced.is_none() || first.offset != 0 {
            return Err(self.wrong("the first connection was not replaced for being slow"));
        }
        if first.received_bytes == 0 || first.received_bytes >= self.size {
            return Err(self.wrong("the first connection did not stop in the middle"));
        }
        if second.replaced.is_some() || second.offset != first.received_bytes {
            return Err(self
                .wrong("the second connection did not continue at the offset the first reached"));
        }
        Ok((first, second))
    }
}

fn expect_replaced(ran: &Ran) -> Result<(), String> {
    let (first, second) = ran.replaced_then_next()?;
    if second.outcome != "HTTP 206" || second.received_bytes != ran.size - first.received_bytes {
        return Err(ran.wrong("the second connection did not deliver exactly the rest as HTTP 206"));
    }
    Ok(())
}

fn expect_range_ignored(ran: &Ran) -> Result<(), String> {
    let (_, second) = ran.replaced_then_next()?;
    if !second.outcome.starts_with("HTTP 200") || second.received_bytes != ran.size {
        return Err(ran.wrong("the second connection did not start over on an HTTP 200 answer"));
    }
    Ok(())
}

fn expect_slow_link(ran: &Ran) -> Result<(), String> {
    let (_, second) = ran.replaced_then_next()?;
    if second.outcome != "HTTP 206" || second.seconds <= SLOW_WINDOW.as_secs_f64() {
        return Err(ran
            .wrong("the second connection, no faster than the first, was not kept past a window"));
    }
    Ok(())
}

/// Put one random blob on a relay that slows downloads as `case` says, and get it back to disk.
async fn run(
    http: &reqwest::Client,
    relay_bin: &Path,
    work: &Path,
    case: &Case,
) -> Result<Ran, String> {
    let options: Vec<&str> = case.options.iter().map(String::as_str).collect();
    let dir = work.join(format!("slow-download-relay-{}", case.name));
    let (_relay, client) = open(http, relay_bin, dir, &options).await?;
    let size = case.blob_bytes;
    let (blob, sha256) = random_blob(size).await?;
    client.blob_put_timed(&sha256, blob).await?;

    let dest = work.join(format!("slow-download-{}", case.name));
    let fetched = client.blob_get(&sha256, size, &dest).await;
    let on_disk = std::fs::read(&dest).map(|bytes| hex_lower(&Sha256::digest(&bytes)));
    let _ = std::fs::remove_file(&dest);
    let fetched = fetched.map_err(|e| format!("slow download, case {}: {e}", case.name))?;
    let ran = Ran {
        name: case.name,
        size,
        seconds: fetched.download_seconds,
        attempts: fetched.attempts,
    };
    if on_disk.ok().as_deref() != Some(sha256.as_str()) {
        return Err(ran.wrong("the file on disk does not have the digest of the blob"));
    }
    eprintln!(
        "slow download, case {}: {size} bytes in {:.3}s over {} connections",
        ran.name,
        ran.seconds,
        ran.attempts.len()
    );
    Ok(ran)
}

/// A `reference_relay` of the probe's own with `options`, and a publisher's client of a new
/// database on it. The relay stops when the first value is dropped.
pub(crate) async fn open(
    http: &reqwest::Client,
    relay_bin: &Path,
    data_dir: PathBuf,
    options: &[&str],
) -> Result<(SpawnedRelay, RelayClient), String> {
    let relay = SpawnedRelay::spawn_with(relay_bin, data_dir, options)?;
    let owner = Actor::generate();
    let birth = DbBirth::generate(owner.node_key);
    let publisher = Publisher {
        actor: owner,
        database_id: birth.database_id,
    };
    let device = new_device_id();
    let client = RelayClient::new(
        &relay.base_url,
        http,
        &publisher.actor,
        birth.database_id,
        device,
    );
    let mut chain = Chain::new(device);
    let opening = publisher.birth(&mut chain, &birth)?;
    client.append(std::slice::from_ref(&opening)).await?;
    Ok((relay, client))
}

/// `size` random bytes and their SHA-256 as lowercase hex.
pub(crate) async fn random_blob(size: u64) -> Result<(Arc<[u8]>, String), String> {
    let len = usize::try_from(size).map_err(|_| "blob size over usize")?;
    tokio::task::spawn_blocking(move || {
        let mut bytes = vec![0u8; len];
        rand::thread_rng().fill_bytes(&mut bytes);
        let sha256 = hex_lower(&Sha256::digest(&bytes));
        (Arc::<[u8]>::from(bytes), sha256)
    })
    .await
    .map_err(|e| format!("blob worker: {e}"))
}
