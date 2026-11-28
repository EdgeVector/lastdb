//! Owner-signed per-database update body. Preserve duplicate keys until validation.
use std::{collections::BTreeMap, fmt};

use serde::{de, Deserialize, Deserializer, Serialize};

use super::{DecimalU64, Grant, Id};

/// Each named row replaces that subject's two lists and renewal policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionUpdate {
    pub database_id: Id,
    pub expected_revision: DecimalU64,
    #[serde(deserialize_with = "user_rows")]
    pub users: BTreeMap<String, Grant>,
}

impl PermissionUpdate {
    /// Check cross-field constraints before signing or persisting a decoded update.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.expected_revision.get() == u64::MAX {
            return Err("policy revision exhausted");
        }
        if self.users.is_empty() {
            return Err("permission update has no users");
        }
        for (user, row) in &self.users {
            let public = user == "*";
            if !public && Id::try_from(user.clone()).is_err() {
                return Err("invalid node public key");
            }
            row.validate(public)?;
        }
        Ok(())
    }
}

fn user_rows<'de, D: Deserializer<'de>>(de: D) -> Result<BTreeMap<String, Grant>, D::Error> {
    struct Rows;
    impl<'de> de::Visitor<'de> for Rows {
        type Value = BTreeMap<String, Grant>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("one complete permission row per distinct node key")
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut rows = BTreeMap::new();
            while let Some((who, row)) = map.next_entry::<String, Grant>()? {
                if rows.insert(who, row).is_some() {
                    return Err(de::Error::custom("duplicate permission subject"));
                }
            }
            Ok(rows)
        }
    }
    de.deserialize_map(Rows)
}
