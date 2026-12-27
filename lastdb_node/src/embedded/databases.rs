//! Create and list databases on the embedded node.
//!
//! `create` mints a database, then declares the schemas in the setup document
//! the caller passed. Listing reads the registry. It is not a scan of records.

use super::setup::{self, Piece};
use super::Node;
use crate::host::owned::{CreateArgs, Source};
use crate::host::Host;

/// One database in the registry.
pub struct ListedDatabase {
    pub id: String,
    pub name: String,
}

impl Node {
    /// Create `name` and declare every schema in `setup`.
    ///
    /// `setup` is a JSON array of `{ "app_id", "schema" }`. A reserved
    /// namespace is refused before the database is created.
    ///
    /// # Errors
    ///
    /// The document is not a setup, the name is refused, or a schema does not
    /// load.
    pub fn create_database(&self, name: &str, setup: &[u8]) -> Result<ListedDatabase, String> {
        let pieces = setup::parse(setup)?;
        self.with_host(|host| self.runtime().block_on(create(host, name, pieces)))
    }

    /// Every database in the registry, default first.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn list_databases(&self) -> Result<Vec<ListedDatabase>, String> {
        self.with_host(|host| {
            Ok(host
                .owned
                .rows()
                .into_iter()
                .map(|entry| ListedDatabase {
                    id: entry.id,
                    name: entry.name.unwrap_or_default(),
                })
                .collect())
        })
    }
}

async fn create(host: &Host, name: &str, pieces: Vec<Piece>) -> Result<ListedDatabase, String> {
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
            |id, salt| {
                crate::log_sync::creation::mint(
                    &host.home,
                    id,
                    host.keypair.public_key_bytes(),
                    salt,
                )
            },
        )
        .await
        .map_err(|error| error.code().1)?;
    #[cfg(feature = "direct-r2-dev")]
    crate::log_sync::prepare_created(host, &entry.id).await;
    drop(creating);
    let store = setup::open_store(host, &entry.id)?;
    setup::declare(&store, pieces).await?;
    Ok(ListedDatabase {
        id: entry.id,
        name: entry.name.unwrap_or_default(),
    })
}
