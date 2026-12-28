//! `log.changed`: one version for each of up to 64 databases.

use std::collections::BTreeMap;
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use relay_protocol::{LogChanged, LogChangedRequest};
use tokio::time::{timeout_at, Instant};

use super::RelayClient;

impl RelayClient {
    /// `log.changed` for `database_ids` (at most 64): each database the relay answered, with its
    /// version, or `None` when the relay gave none. A database the answer does not name, or names
    /// twice, is left out.
    pub(in crate::log_sync) async fn changed(
        &self,
        database_ids: &[String],
    ) -> Result<BTreeMap<String, Option<String>>, super::CallError> {
        let mut versions = self.direct_versions(database_ids).await;
        let missing: Vec<_> = database_ids
            .iter()
            .filter(|id| !versions.contains_key(*id))
            .cloned()
            .collect();
        let Some(first) = missing.first() else {
            return Ok(versions);
        };
        let request = LogChangedRequest {
            database_id: first.clone(),
            databases: missing,
        };
        let answer = self.call::<LogChanged>(&request).await?;
        for item in answer.databases {
            if request.databases.contains(&item.database_id)
                && item
                    .version
                    .as_deref()
                    .is_none_or(|version| mutation_log::EntryId::from_hex(version).is_ok())
            {
                versions.insert(item.database_id, item.version);
            }
        }
        Ok(versions)
    }

    /// Keep independent lookups bounded in parallel and in total time. Every
    /// miss (including a timeout) rejoins the same signed batch.
    async fn direct_versions(&self, ids: &[String]) -> BTreeMap<String, Option<String>> {
        let mut versions = BTreeMap::new();
        if ids.len() > relay_protocol::MAX_CHANGED_DATABASES || !self.hosted_discovery() {
            return versions;
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let reads: Vec<_> = ids
            .iter()
            .map(|id| self.discover(id, false).boxed())
            .collect();
        let mut reads = futures::stream::iter(reads).buffered(4);
        for id in ids {
            let Ok(Some(index)) = timeout_at(deadline, reads.next()).await else {
                break;
            };
            if let Some(index) = index {
                versions.insert(id.clone(), Some(index.version().to_owned()));
            }
        }
        versions
    }
}
