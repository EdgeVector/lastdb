//! The store and identities selected for a sync turn and its background work.
use crate::host::databases::{Database, KeySource};
use crate::host::owned;
use crate::host::Host;
use crate::log_sync::chain_author::{self, AuthorIdentity};
use crate::personal_identity;
use crate::personal_seal::Sealer;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::UploadIdentity;
use fold_db::storage::disk_pack::PackRuntime;
use lastdb_cloud_api::scalar::{AccountId, CloudScope, DecimalU64};
use mutation_log::{AcceptedMeta, DatabaseId, EntryId, NodeKey, SignedEntry, StreamId};
use std::sync::Arc;
use zeroize::Zeroizing;

/// A database's store, signed stream identities, sealing key and upload position.
pub(in crate::log_sync) struct SyncDatabase {
    pub(in crate::log_sync) store: Arc<FoldDB>,
    pub(in crate::log_sync) database_id: String,
    pub(in crate::log_sync) database: DatabaseId,
    pub(in crate::log_sync) identity: AuthorIdentity,
    pub(in crate::log_sync) node_hex: String,
    pub(in crate::log_sync) owner_hex: String,
    pub(in crate::log_sync) device_hex: String,
    pub(in crate::log_sync) creation_device_hex: String,
    /// The device id of the stream that holds the `snapshot` entries, and its hex.
    pub(in crate::log_sync) snapshot_device: StreamId,
    pub(in crate::log_sync) snapshot_device_hex: String,
    /// The name of this device's stream in the head rows.
    pub(in crate::log_sync) own_stream: String,
    pub(in crate::log_sync) sealer: Sealer,
    /// The creation entry. It is the same on every device. A device uploads it
    /// when the relay lacks it, and every entry cites it.
    pub(in crate::log_sync) creation_entry: SignedEntry,
    pub(in crate::log_sync) creation: AcceptedMeta,
    pub(in crate::log_sync) creation_entry_id: EntryId,
    pub(in crate::log_sync) runtime: Arc<PackRuntime>,
    pub(in crate::log_sync) upload: Arc<UploadIdentity>,
}

/// The upload position of a spool is bound to this identity. The relay is named
/// by a fixed word, not by its address, so moving to another relay keeps the
/// position: the stream is the same on every relay.
pub(in crate::log_sync) fn upload_identity(
    database_id: &str,
    node_hex: &str,
    device_hex: &str,
) -> Result<Arc<UploadIdentity>, String> {
    let account = AccountId::try_from(node_hex[..32].to_owned())
        .map_err(|_| "the writer key is not an account id".to_owned())?;
    Ok(Arc::new(UploadIdentity {
        scope: CloudScope {
            account_id: account,
            account_generation: DecimalU64::new(1),
        },
        environment: "relay".to_owned(),
        database_id: database_id.to_owned(),
        stream: device_hex.to_owned(),
        signer: node_hex.to_owned(),
    }))
}

/// What the key source of a database gives its sync: the key that must have signed the
/// creation, the key that seals its entries, and the stream of its `snapshot` entries. These are
/// data of the database. Every step of the sync is the same for every key source.
struct Keys {
    owner: NodeKey,
    sealer: Sealer,
    snapshot_device: StreamId,
}

fn keys_of(
    database: &Database,
    id: DatabaseId,
    seed: &[u8; 32],
    node: NodeKey,
) -> Result<Keys, String> {
    Ok(match &database.keys {
        KeySource::SeedAndId => Keys {
            owner: node,
            sealer: Sealer::for_read_key(id, owned::content_encryption_key(seed, &database.id)?),
            // The snapshot stream is another stream of the owner: the fixed snapshot stream.
            snapshot_device: mutation_log::SNAPSHOT_STREAM,
        },
        KeySource::Link { key, owner } => Keys {
            owner: *owner,
            sealer: Sealer::for_read_key(id, key.clone()),
            snapshot_device: mutation_log::SNAPSHOT_STREAM,
        },
    })
}

impl SyncDatabase {
    /// The database `database` of the table of the node, with the creation `creation_entry` its
    /// store or its author holds. Every database is built here. The creation must be signed by
    /// the owner that the key source names: this node's key, or the key a link named.
    pub(in crate::log_sync) fn of(
        host: &Host,
        database: &Database,
        creation_entry: SignedEntry,
    ) -> Result<Self, String> {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let id = DatabaseId::from_hex(&database.id).map_err(|_| "database id is not hex")?;
        let identity =
            chain_author::identity_of(host).map_err(|error| error.reply().message.into_owned())?;
        let creation_device = creation_entry.header().stream;
        let keys = keys_of(database, id, &seed, identity.signer)?;
        if creation_entry.header().signer != keys.owner {
            return Err("the creation of this database does not name its owner".into());
        }
        let creation_entry_id = creation_entry.id();
        // The author of the store cites the creation in every entry it signs. A device that
        // joined the database signs once it holds the creation.
        if let Some(author) = crate::database_author::of(&host.home, &database.id) {
            author.bind_creation(creation_entry_id, creation_entry.header().time_ms);
        }
        let creation = AcceptedMeta::of(creation_entry.clone(), true);
        let node_hex = identity.signer.to_hex();
        let device_hex = identity.stream.to_hex();
        let upload = upload_identity(&database.id, &node_hex, &device_hex)?;
        let store = Arc::clone(&database.store);
        Ok(Self {
            sealer: keys.sealer,
            owner_hex: keys.owner.to_hex(),
            creation_device_hex: creation_device.to_hex(),
            snapshot_device: keys.snapshot_device,
            snapshot_device_hex: keys.snapshot_device.to_hex(),
            own_stream: format!("{node_hex}:{device_hex}"),
            runtime: store.db_ops().native_runtime(),
            store,
            database_id: database.id.clone(),
            database: id,
            identity,
            node_hex,
            device_hex,
            creation_entry,
            creation,
            creation_entry_id,
            upload,
        })
    }
}

/// The creation of `database` that this node holds: the one the author of its store minted,
/// the one the node seed gives for the default database when no author is registered, or the
/// row its store keeps. `None` while this node did not learn it from the relay yet.
pub(in crate::log_sync) async fn held_creation(
    host: &Host,
    database: &Database,
) -> Result<Option<SignedEntry>, String> {
    let minted = crate::database_author::of(&host.home, &database.id)
        .and_then(|author| author.creation_entry().cloned());
    if minted.is_some() {
        return Ok(minted);
    }
    if matches!(database.keys, KeySource::SeedAndId) {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        if personal_identity::database_id(&seed) == database.id {
            let identity = chain_author::identity_of(host)
                .map_err(|error| error.reply().message.into_owned())?;
            let (creation, _, _) = crate::database_creation::personal(&seed, &identity)?;
            return Ok(Some(creation));
        }
    }
    super::cited::creation(&database.store).await
}
