//! A directory of signed creations. Only the verified signer selects the account.
//! A page is sorted by database id. A change returns just its target.
use crate::{is_hex64, Refusal};
use serde::{Deserialize, Serialize};

pub const ACCOUNT_NAME_KEY: &str = "account.name.v1";
pub const ACCOUNT_PAGE: usize = 64;
pub const OWNER_RECOVERY_MS: u64 = 30 * 86_400_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AccountDatabasesRequest {
    pub database_id: String,
    pub action: String,
    pub after: String,
    pub sealed_name: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AccountDatabase {
    pub database_id: String,
    pub sealed_name: String,
    pub state: String,
    pub delete_after_ms: u64,
    // Advisory only. The billing service owns the verified nonpayment deadline.
    pub billing_after_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AccountDatabasesAnswer {
    pub databases: Vec<AccountDatabase>,
    pub more: bool,
}

impl AccountDatabasesRequest {
    /// Validate form before looking up any database. The list uses the personal id
    /// for request signing only. The caller cannot supply a different account.
    ///
    /// # Errors
    /// Reject mixed operations, malformed ids and unbounded labels.
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid("database_id"));
        }
        if !self.after.is_empty() && (self.action != "list" || !is_hex64(&self.after)) {
            return Err(Refusal::invalid("after"));
        }
        match self.action.as_str() {
            "list" | "delete" | "cancel" if self.sealed_name.is_empty() => Ok(()),
            "label"
                if (1..=1024).contains(&self.sealed_name.len())
                    && self
                        .sealed_name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')) =>
            {
                Ok(())
            }
            _ => Err(Refusal::invalid("action")),
        }
    }

    /// # Errors
    /// Refuse other accounts and changes after the irreversible fence.
    pub fn change(
        &self,
        signer: &str,
        owner: &str,
        row: &mut AccountDatabase,
        now: u64,
    ) -> Result<(), Refusal> {
        self.check()?;
        if signer != owner || self.database_id != row.database_id || row.state != "active" {
            return Err(Refusal::forbidden("owner"));
        }
        match self.action.as_str() {
            "label" => row.sealed_name.clone_from(&self.sealed_name),
            "delete" if row.delete_after_ms == 0 => {
                row.delete_after_ms = now.saturating_add(OWNER_RECOVERY_MS);
            }
            "delete" => (),
            "cancel" => row.delete_after_ms = 0,
            _ => return Err(Refusal::invalid("action")),
        }
        Ok(())
    }
}
