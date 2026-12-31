//! The numbered list of changed record keys, as `x/changes` of the app API reads it.

use fold_db::db_operations::CHANGES_PAGE;

use super::{setup, Node};

/// One changed record.
pub struct ChangedRecord {
    pub seq: u64,
    pub schema: String,
    pub hash: Option<String>,
    pub range: Option<String>,
    pub deleted: bool,
}

/// One page of the list.
pub struct ChangesPage {
    /// Changes when a snapshot replaced the database. Read everything again.
    pub id: String,
    /// The newest number in the list.
    pub head: u64,
    /// Save this, and pass it as `after` the next time.
    pub through: u64,
    /// The list no longer goes back to `after`. Read everything again.
    pub gap: bool,
    pub changes: Vec<ChangedRecord>,
}

impl Node {
    /// Up to 500 records of `database` that changed after `after`, by a sync or by this node.
    /// While `through` is below `head`, ask again. Local: it asks no cloud.
    ///
    /// # Errors
    ///
    /// There is no such open database, or the read was refused.
    pub fn changes(&self, database: &str, after: u64) -> Result<ChangesPage, String> {
        self.with_host(|host| {
            let store = setup::open_store(host, database)?;
            let page = self
                .runtime()
                .block_on(store.db_ops().changes_after(after, CHANGES_PAGE, &[]))
                .map_err(|error| error.to_string())?;
            Ok(ChangesPage {
                id: page.id,
                head: page.head,
                through: page.through,
                gap: page.gap,
                changes: page
                    .changes
                    .into_iter()
                    .map(|one| ChangedRecord {
                        seq: one.seq,
                        schema: one.schema,
                        hash: one.hash,
                        range: one.range,
                        deleted: one.deleted,
                    })
                    .collect(),
            })
        })
    }
}
