//! Owner-signed grant registration the relay can index without opening sealed bundles.

use serde::{Deserialize, Serialize};

use super::hex;

/// Role names the relay grant index understands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantRole {
    Read,
    Submit,
    Write,
}

impl GrantRole {
    #[must_use]
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Submit => "submit",
            Self::Write => "write",
        }
    }

    /// Parse a role stored in a registration or announcement.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        [Self::Read, Self::Submit, Self::Write]
            .into_iter()
            .find(|role| role.wire() == name)
    }
}

/// Public plaintext the service indexes from an owner-signed grant registration.
///
/// The sealed evidence still carries the exact signed grant frame. The relay uses only
/// these fields for admission: `write`, `submit`, and `any` → `read`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantRegistration {
    /// Entry id of the signed `log.grant` frame.
    pub grant_id: String,
    /// `"any"` or a member node public key (64 lowercase hex digits).
    pub grantee: String,
    pub role: GrantRole,
    /// Exclusive end time in milliseconds since the epoch.
    pub until_ms: u64,
}

impl GrantRegistration {
    /// # Errors
    /// Refuses a malformed grant id, grantee, role pairing, or zero end time.
    pub fn validate(&self) -> Result<(), String> {
        hex(&self.grant_id)?;
        validate_grantee(&self.grantee)?;
        if self.grantee == "any" && self.role != GrantRole::Read {
            return Err("direct R2 public grant may only confer read".into());
        }
        if self.until_ms == 0 {
            return Err("direct R2 grant end is zero".into());
        }
        Ok(())
    }
}

fn validate_grantee(grantee: &str) -> Result<(), String> {
    if grantee == "any" {
        return Ok(());
    }
    hex(grantee)?;
    Ok(())
}
