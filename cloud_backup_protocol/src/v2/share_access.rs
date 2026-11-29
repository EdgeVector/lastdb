//! The share credential realm. Grants live only as signed chain entries
//! (docs/designs/cloud-api.md); this crate holds no member or grant side channel.

use crate::ProtocolError;
use serde::{Deserialize, Serialize};

/// Realm the signature is allowed to address.
///
/// DEV and PROD use the same routes. This value is the credential realm, not a
/// second path and not a feature flag.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShareEnvironment {
    /// Development service.
    Dev,
    /// Production service.
    Prod,
}

impl ShareEnvironment {
    /// Wire spelling: `dev` or `prod`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dev => "dev",
            Self::Prod => "prod",
        }
    }

    /// Accept only `dev` or `prod`.
    pub fn parse(value: &str) -> Result<Self, ProtocolError> {
        match value {
            "dev" => Ok(Self::Dev),
            "prod" => Ok(Self::Prod),
            _ => Err(ProtocolError::invalid("share.node_read.environment")),
        }
    }
}
