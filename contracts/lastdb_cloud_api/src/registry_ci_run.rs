//! Wire DTO for the GitHub Actions run evidence on a registry listing entry.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Reference to the GitHub Actions run that requested a publish. The registry verified the
/// run's repository and commit against the listing; the publisher does not sign it, and the
/// registry's catalogue signature authenticates it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct RegistryCiRun {
    pub provider: String,
    pub repository: String,
    pub run_id: String,
    pub run_attempt: String,
    pub workflow: String,
    pub url: String,
}
