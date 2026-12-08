//! Step 4 of `lastdb upgrade`: `POST /api/system/prepare-stop` and its cancel.

use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};

use super::{body_of, status_code, Snapshot, SOCKET_TIMEOUT};
use crate::post_json_with_timeout;

#[derive(Debug, Clone)]
pub(in crate::upgrade) struct DatabaseSpool {
    pub(in crate::upgrade) id: String,
    pub(in crate::upgrade) head: u64,
    pub(in crate::upgrade) acked: u64,
}

/// What the drain said.
pub(in crate::upgrade) struct Drained {
    pub(in crate::upgrade) head: u64,
    pub(in crate::upgrade) acked: u64,
    /// `current`, `behind` or `off`.
    pub(in crate::upgrade) cloud: String,
    pub(in crate::upgrade) detail: String,
    pub(in crate::upgrade) databases: Vec<DatabaseSpool>,
}

impl Drained {
    pub(in crate::upgrade) fn missing_entries(&self) -> u64 {
        let per_db = self
            .databases
            .iter()
            .map(|db| db.head.saturating_sub(db.acked))
            .fold(0u64, u64::saturating_add);
        per_db.max(self.head.saturating_sub(self.acked))
    }
}

pub(in crate::upgrade) enum Drain {
    Done(Drained),
    /// The daemon has no `prepare-stop`. The sampled status stands in for it.
    Unsupported(Drained),
    Failed {
        message: String,
        /// False when the daemon explicitly refused the request before taking a hold.
        may_hold: bool,
    },
}

/// Step 4: `POST /api/system/prepare-stop`. The daemon refuses new writes and sends what
/// the spool holds. A daemon that answers 404 gets the sampled check of the old driver.
pub(in crate::upgrade) fn prepare_stop(socket: &Path, snap: &Snapshot) -> Drain {
    let body = json!({ "upload": true, "deadline_ms": 120_000, "hold_ms": 300_000 });
    let raw = match post_json_with_timeout(
        socket,
        "/api/system/prepare-stop",
        &body,
        Duration::from_secs(180),
    ) {
        Ok(raw) => raw,
        Err(e) => {
            return Drain::Failed {
                message: format!("prepare-stop failed: {e}"),
                may_hold: true,
            };
        }
    };
    match status_code(&raw) {
        200 => {
            let Ok(v) = serde_json::from_str::<Value>(body_of(&raw)) else {
                return Drain::Failed {
                    message: "prepare-stop answered with invalid JSON".into(),
                    may_hold: true,
                };
            };
            drained_reply(&v).map_or_else(
                |message| Drain::Failed {
                    message,
                    may_hold: true,
                },
                Drain::Done,
            )
        }
        404 => {
            // An old daemon: the sampled status. A backlog counts as behind whenever cloud
            // sync is set up, connected now or not; only a home with no cloud sync is off.
            let cloud = if snap.cloud_configured && snap.acked < snap.head {
                "behind"
            } else if snap.cloud_configured {
                "current"
            } else {
                "off"
            };
            Drain::Unsupported(Drained {
                head: snap.head,
                acked: snap.acked,
                cloud: cloud.to_owned(),
                detail: "this daemon has no prepare-stop; the status was sampled".into(),
                databases: Vec::new(),
            })
        }
        code => Drain::Failed {
            message: format!("prepare-stop answered HTTP {code}: {}", body_of(&raw)),
            may_hold: !matches!(code, 400 | 403 | 409 | 503),
        },
    }
}

/// The fields of a prepare-stop answer. A missing field is refused.
fn drained_reply(v: &Value) -> Result<Drained, String> {
    let field = |name: &str| format!("prepare-stop answered without {name}");
    let cloud = v["cloud"].as_str().ok_or_else(|| field("cloud"))?;
    if !matches!(cloud, "current" | "behind" | "off") {
        return Err("prepare-stop answered with an unknown cloud state".into());
    }
    let databases = v
        .get("databases")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| {
            Some(DatabaseSpool {
                id: row["id"].as_str()?.to_owned(),
                head: row["spool_head"].as_u64()?,
                acked: row["spool_acked"].as_u64()?,
            })
        })
        .collect();
    Ok(Drained {
        head: v["head"].as_u64().ok_or_else(|| field("head"))?,
        acked: v["acked"].as_u64().ok_or_else(|| field("acked"))?,
        cloud: cloud.to_owned(),
        detail: v["detail"]
            .as_str()
            .ok_or_else(|| field("detail"))?
            .to_owned(),
        databases,
    })
}

/// Let the daemon take writes again. Best effort: a daemon with no hold, or one that
/// is already gone, has nothing to cancel.
pub(in crate::upgrade) fn cancel_stop(socket: &Path) {
    let _ = post_json_with_timeout(
        socket,
        "/api/system/prepare-stop/cancel",
        &json!({}),
        SOCKET_TIMEOUT,
    );
}
