//! The scoped relay's owner-authorized permissions. No I/O or local database roles.
mod instant;
mod signed;
mod update;

pub use cloud_backup_protocol::{DecimalU64, Id};
pub use instant::Instant;
pub use signed::SignedUpdate;
pub use update::PermissionUpdate;

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

const DAY_SECONDS: i64 = 24 * 60 * 60;

/// The two cloud capabilities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Fetch,
    Push,
}

/// Complete replacement policy for one node in one database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    #[serde(deserialize_with = "unique_resources")]
    fetch: BTreeSet<Id>,
    #[serde(deserialize_with = "unique_resources")]
    push: BTreeSet<Id>,
    #[serde(
        default,
        deserialize_with = "instant::deadline",
        skip_serializing_if = "Option::is_none"
    )]
    expires_at: Option<Instant>,
    #[serde(
        default,
        deserialize_with = "instant::deadline",
        skip_serializing_if = "Option::is_none"
    )]
    renew_until: Option<Instant>,
}

fn unique_resources<'de, D: serde::Deserializer<'de>>(de: D) -> Result<BTreeSet<Id>, D::Error> {
    let ids = Vec::<Id>::deserialize(de)?;
    let size = ids.len();
    let resources: BTreeSet<_> = ids.into_iter().collect();
    if resources.len() != size {
        return Err(serde::de::Error::custom("duplicate resource ID"));
    }
    Ok(resources)
}

impl Grant {
    /// Validate an owner-signed row before putting it in the user's partition.
    pub fn validate(&self, public: bool) -> Result<(), &'static str> {
        if public && (!self.push.is_empty() || self.renew_until.is_some()) {
            return Err("public permissions allow fetch only and cannot self-renew");
        }
        if self.fetch.is_empty() && self.push.is_empty() && self.expires_at.is_some() {
            return Err("an explicit denial must persist");
        }
        if let Some(ceiling) = self.renew_until {
            if self.expires_at.is_none_or(|first| first > ceiling) {
                return Err("renew_until requires expires_at at or before the ceiling");
            }
        }
        Ok(())
    }

    /// Initialize active_until after every owner-authorized row replacement.
    #[must_use]
    pub const fn initial_deadline(&self) -> Option<Instant> {
        self.expires_at
    }

    fn valid_effective_deadline(&self, active_until: Option<Instant>) -> bool {
        match (self.expires_at, active_until) {
            (None, None) => self.renew_until.is_none(),
            (Some(first), Some(active)) => {
                first <= active && active <= self.renew_until.unwrap_or(first)
            }
            _ => false,
        }
    }

    fn permits(
        &self,
        resource: &Id,
        op: Operation,
        now: i64,
        active_until: Option<Instant>,
    ) -> bool {
        self.valid_effective_deadline(active_until)
            && active_until.is_none_or(|end| now < end.unix_seconds())
            && match op {
                Operation::Fetch => self.fetch.contains(resource),
                Operation::Push => self.push.contains(resource),
            }
    }

    /// Calculate a new deadline for the authenticated subject. The caller must condition its
    /// write on the observed policy revision and current effective deadline. None denies renewal.
    #[must_use]
    pub fn renewed_deadline(&self, active_until: Instant, now: i64) -> Option<Instant> {
        let ceiling = self.renew_until?;
        if self.validate(false).is_err()
            || !self.valid_effective_deadline(Some(active_until))
            || now >= ceiling.unix_seconds()
        {
            return None;
        }
        if now < active_until.unix_seconds().saturating_sub(DAY_SECONDS / 2) {
            return Some(active_until);
        }
        Instant::extend_to(ceiling, now, DAY_SECONDS)
    }
}

/// Evaluate rows read together at the permission authority. A named row always wins, including
/// an expired or empty row. An invalid stored grant fails closed.
#[must_use]
pub fn permits(
    named: Option<(&Grant, Option<Instant>)>,
    public: Option<&Grant>,
    resource: &Id,
    operation: Operation,
    service_time: i64,
) -> bool {
    if let Some((row, active_until)) = named {
        return row.validate(false).is_ok()
            && row.permits(resource, operation, service_time, active_until);
    }
    public.is_some_and(|row| {
        row.validate(true).is_ok()
            && row.permits(resource, operation, service_time, row.initial_deadline())
    })
}
