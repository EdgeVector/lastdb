//! `log.changed`: one version for each of up to 64 databases.

use relay_protocol::{LogChanged, LogChangedRequest};

use super::RelayClient;

impl RelayClient {
    /// `log.changed` for `database_ids` (at most 64): each database the relay answered, with its
    /// version, or `None` when the relay gave none. A database the answer does not name, or names
    /// twice, is left out.
    pub(in crate::log_sync) async fn changed(
        &self,
        database_ids: &[String],
    ) -> Result<std::collections::BTreeMap<String, Option<String>>, String> {
        let Some(first) = database_ids.first() else {
            return Ok(std::collections::BTreeMap::new());
        };
        let request = LogChangedRequest {
            database_id: first.clone(),
            databases: database_ids.to_vec(),
        };
        let answer = self.call::<LogChanged>(&request).await?;
        let mut versions = std::collections::BTreeMap::new();
        for item in answer.databases {
            if database_ids.contains(&item.database_id)
                && item
                    .version
                    .as_deref()
                    .is_none_or(|version| mutation_log::EntryHash::from_hex(version).is_ok())
            {
                versions.insert(item.database_id, item.version);
            }
        }
        Ok(versions)
    }
}
