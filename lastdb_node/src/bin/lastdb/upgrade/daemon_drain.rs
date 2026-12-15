//! Step 4 of `lastdb upgrade`: `POST /api/v2/system/prepare-stop` and its cancel.

use std::path::Path;
use std::time::Duration;

use lastdb_api::route::{SystemPrepareStopCancelRoute, SystemPrepareStopRoute};
use lastdb_api::{ErrorCode, PrepareStopReply, PrepareStopRequest, StatusDatabaseRow};

use super::SOCKET_TIMEOUT;
use crate::uds_client::{describe, Client};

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
    Failed {
        message: String,
        /// False when the daemon explicitly refused the request before taking a hold.
        may_hold: bool,
    },
}

/// Step 4: `POST /api/v2/system/prepare-stop`. The daemon refuses new writes and sends what
/// the spool holds.
pub(in crate::upgrade) fn prepare_stop(socket: &Path) -> Drain {
    let reply = Client::at(socket)
        .any_build()
        .timeout(Duration::from_secs(180))
        .call::<SystemPrepareStopRoute>(&PrepareStopRequest::default());
    match reply {
        Ok(reply) => drained_reply(reply).map_or_else(
            |message| Drain::Failed {
                message,
                may_hold: true,
            },
            Drain::Done,
        ),
        Err(error) => Drain::Failed {
            message: format!("prepare-stop failed: {}", describe(&error)),
            // A refusal before the hold is taken leaves no hold to cancel. A busy answer may
            // be a client timeout, so it is cancelled to be safe.
            may_hold: !matches!(
                error.code,
                ErrorCode::InvalidRequest
                    | ErrorCode::PermissionDenied
                    | ErrorCode::NotFound
                    | ErrorCode::Conflict
            ),
        },
    }
}

/// The spool state of a prepare-stop answer.
fn drained_reply(reply: PrepareStopReply) -> Result<Drained, String> {
    if !matches!(reply.cloud.as_str(), "current" | "behind" | "off") {
        return Err("prepare-stop answered with an unknown cloud state".into());
    }
    let databases = reply
        .databases
        .iter()
        .filter_map(|row| match row {
            StatusDatabaseRow::Open(row) => Some(DatabaseSpool {
                id: row.id.clone(),
                head: row.spool_head,
                acked: row.spool_acked,
            }),
            StatusDatabaseRow::Closed(_) => None,
        })
        .collect();
    Ok(Drained {
        head: reply.head,
        acked: reply.acked,
        cloud: reply.cloud,
        detail: reply.detail,
        databases,
    })
}

/// Let the daemon take writes again. Best effort: a daemon with no hold, or one that
/// is already gone, has nothing to cancel.
pub(in crate::upgrade) fn cancel_stop(socket: &Path) {
    let _ = Client::at(socket)
        .any_build()
        .timeout(SOCKET_TIMEOUT)
        .get::<SystemPrepareStopCancelRoute>();
}
