//! Request and reply types for `POST /v1/x/app_bind`.

use serde::{Deserialize, Serialize};

/// An `app_bind` request: bind a capability socket for an already-registered app.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppBind {
    pub app: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launcher_dir: Option<String>,
}

impl AppBind {
    /// Target app id to bind a capability socket for.
    #[must_use]
    pub fn new(app: &str) -> Self {
        Self {
            app: app.to_owned(),
            database: None,
            launcher_dir: None,
        }
    }

    /// Optional database id or alias to scope the bound socket to.
    #[must_use]
    pub fn database(mut self, database: &str) -> Self {
        self.database = Some(database.to_owned());
        self
    }

    /// Optional launcher session directory name (`lastdb-launched-<32hex>`).
    #[must_use]
    pub fn launcher_dir(mut self, launcher_dir: &str) -> Self {
        self.launcher_dir = Some(launcher_dir.to_owned());
        self
    }
}

/// Reply from `POST /v1/x/app_bind`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppBindReply {
    pub socket: String,
    pub data_dir: String,
}
