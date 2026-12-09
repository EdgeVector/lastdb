//! Create and list databases on the embedded node.
//!
//! `create` is the owner action behind `people db create <name> --setup
//! last-social-v1`: mint the database, then declare the setup's schemas into
//! it. Listing reads the registry. It is not a scan of records.

use super::setup::{self, SETUP};
use super::Node;
use crate::host::owned::{CreateArgs, Source};
use crate::host::Host;

/// One database in the registry.
pub struct ListedDatabase {
    pub id: String,
    pub name: String,
}

impl Node {
    /// Create `name` from `setup` and declare that setup's schemas.
    ///
    /// # Errors
    ///
    /// `setup` is not `last-social-v1`, the name is refused, or a schema does
    /// not load.
    pub fn create_database(&self, name: &str, setup: &str) -> Result<ListedDatabase, String> {
        if setup != SETUP {
            return Err("the setup is last-social-v1".into());
        }
        let host = self.current()?;
        self.runtime().block_on(create(&host, name))
    }

    /// Every database in the registry, default first.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn list_databases(&self) -> Result<Vec<ListedDatabase>, String> {
        let host = self.current()?;
        Ok(host
            .owned
            .rows()
            .into_iter()
            .map(|entry| ListedDatabase {
                id: entry.id,
                name: entry.name.unwrap_or_default(),
            })
            .collect())
    }
}

async fn create(host: &Host, name: &str) -> Result<ListedDatabase, String> {
    let creating = host.owned.lock_creating().await;
    let entry = host
        .owned
        .create(
            &creating,
            host,
            CreateArgs {
                name,
                source: Source::Fresh,
            },
            |id, seed, salt| {
                crate::log_sync::birth::mint(
                    &host.home,
                    id,
                    host.keypair.public_key_bytes(),
                    seed,
                    salt,
                )
            },
        )
        .await
        .map_err(|error| error.status().1)?;
    drop(creating);
    let store = setup::open_store(host, &entry.id)?;
    setup::declare(&store).await?;
    Ok(ListedDatabase {
        id: entry.id,
        name: entry.name.unwrap_or_default(),
    })
}
