//! Validated scalars of a LastDB Cloud account: the account identity, 64-hex ids and digests,
//! and exact unsigned integers written as decimal strings. Construction is the only check; a
//! value of one of these types is valid.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A string that is not the scalar it claims to be. The text names the scalar, never the value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidScalar(pub &'static str);

impl std::fmt::Display for InvalidScalar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for InvalidScalar {}

/// An exact unsigned integer encoded as a canonical decimal JSON string.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DecimalU64(u64);

impl DecimalU64 {
    #[must_use]
    /// Wrap `value`. This does not check a decimal wire encoding.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    /// Return the integer.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl TryFrom<String> for DecimalU64 {
    type Error = InvalidScalar;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty()
            || value.len() > 20
            || !value.bytes().all(|byte| byte.is_ascii_digit())
            || (value.len() > 1 && value.starts_with('0'))
        {
            return Err(InvalidScalar("invalid decimal integer"));
        }
        value
            .parse::<u64>()
            .map(Self)
            .map_err(|_| InvalidScalar("decimal integer exceeds its limit"))
    }
}

impl Serialize for DecimalU64 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for DecimalU64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::try_from(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

macro_rules! string_primitive {
    ($name:ident, $validate:ident, $message:literal, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Borrow the validated string.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = InvalidScalar;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                if $validate(&value) {
                    Ok(Self(value))
                } else {
                    Err(InvalidScalar($message))
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                Self::try_from(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }
    };
}

string_primitive!(
    Digest,
    valid_digest,
    "invalid SHA-256 digest",
    "Lowercase hex SHA-256 digest, 64 characters."
);
string_primitive!(
    Id,
    valid_id,
    "invalid database or stream id",
    "64-character lowercase hex database or stream id (Ed25519 verifying key)."
);
string_primitive!(
    AccountId,
    valid_account,
    "invalid account identity",
    "32-character lowercase hex account identity."
);
fn exact_lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_digest(value: &str) -> bool {
    exact_lower_hex(value, 64)
}

fn valid_account(value: &str) -> bool {
    exact_lower_hex(value, 32)
}

fn valid_id(value: &str) -> bool {
    exact_lower_hex(value, 64)
}

/// One incarnation of an account: the identity and its generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudScope {
    /// 32-character lowercase hex account identity.
    pub account_id: AccountId,
    /// Account generation issued with this account id.
    pub account_generation: DecimalU64,
}

/// The LastDB Cloud environment a credential addresses. DEV and PROD use the same routes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    pub fn parse(value: &str) -> Result<Self, InvalidScalar> {
        match value {
            "dev" => Ok(Self::Dev),
            "prod" => Ok(Self::Prod),
            _ => Err(InvalidScalar("invalid share environment")),
        }
    }
}
