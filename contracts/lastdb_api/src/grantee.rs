//! The grantee of a `databases` grant or remove_member call: one node key, or `any`.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The wire word of [`GranteeSelector::Any`].
const ANY: &str = "any";

/// Who a grant names: a node key as 64 lowercase hex characters, or `any` (public read, which
/// only read can be).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GranteeSelector {
    /// A node key, 64 lowercase hex characters.
    Member(String),
    /// Every reader.
    Any,
}

impl GranteeSelector {
    /// The grantee a wire string names, or `None` when it names none.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        if text == ANY {
            return Some(Self::Any);
        }
        let hex = text.len() == 64
            && text
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        hex.then(|| Self::Member(text.to_owned()))
    }
}

impl Serialize for GranteeSelector {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Member(key) => serializer.serialize_str(key),
            Self::Any => serializer.serialize_str(ANY),
        }
    }
}

impl<'de> Deserialize<'de> for GranteeSelector {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).ok_or_else(|| {
            serde::de::Error::custom("grantee must be 64 lowercase hex characters or any")
        })
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for GranteeSelector {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "GranteeSelector".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A node key as 64 lowercase hex characters, or any.",
            "oneOf": [
                { "type": "string", "pattern": "^[0-9a-f]{64}$" },
                { "const": "any" }
            ]
        })
    }
}
