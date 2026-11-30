//! The store and identities selected for a sync turn and its background work.
use crate::host::databases::{Database, KeySource};
use crate::host::owned;
use crate::host::Host;
use crate::log_sync::chain_author::{self, AuthorIdentity};
use crate::personal_identity;
use crate::personal_seal::Sealer;
use cloud_backup_protocol::{AccountId, CloudScope, DecimalU64};
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::UploadIdentity;
use fold_db::storage::disk_pack::PackRuntime;
use mutation_log::{
    entry_hash, AcceptedMeta, DatabaseId, DeviceId, EntryHash, NodeKey, SignedEntry,
};
use std::sync::Arc;
use zeroize::Zeroizing;

/// A database's store, signed stream identities, sealing key and upload position.
pub(in crate::log_sync) struct SyncDatabase {
    pub(in crate::log_sync) store: Arc<FoldDB>,
    pub(in crate::log_sync) database_id: String,
    pub(in crate::log_sync) database: DatabaseId,
    pub(in crate::log_sync) identity: AuthorIdentity,
    pub(in crate::log_sync) node_hex: String,
    pub(in crate::log_sync) publisher_hex: String,
    pub(in crate::log_sync) device_hex: String,
    pub(in crate::log_sync) birth_device_hex: String,
    /// The device id of the stream that holds the `snapshot` entries, and its hex.
    pub(in crate::log_sync) snapshot_device: DeviceId,
    pub(in crate::log_sync) snapshot_device_hex: String,
    /// The name of this device's stream in the head rows.
    pub(in crate::log_sync) own_stream: String,
    pub(in crate::log_sync) sealer: Sealer,
    /// The birth entry. It is the same on every device. A device uploads it
    /// when the relay lacks it, and every entry cites it.
    pub(in crate::log_sync) birth_entry: SignedEntry,
    pub(in crate::log_sync) birth: AcceptedMeta,
    pub(in crate::log_sync) birth_hash: EntryHash,
    pub(in crate::log_sync) runtime: Arc<PackRuntime>,
    pub(in crate::log_sync) upload: Arc<UploadIdentity>,
}

/// The upload position of a spool is bound to this identity. The relay is named
/// by a fixed word, not by its address, so moving to another relay keeps the
/// position: the stream is the same on every relay.
fn upload_identity(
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
        device_id: device_hex.to_owned(),
        writer_key: node_hex.to_owned(),
    }))
}

/// What the key source of a database gives its sync: the key that must have signed the
/// birth, the key that seals its entries, and the stream of its `snapshot` entries. These are
/// data of the database. Every step of the sync is the same for every key source.
struct Keys {
    owner: NodeKey,
    sealer: Sealer,
    snapshot_device: DeviceId,
}

fn keys_of(
    database: &Database,
    id: DatabaseId,
    seed: &[u8; 32],
    node: NodeKey,
    birth_device: DeviceId,
) -> Result<Keys, String> {
    let shared = || crate::database_birth::shared_snapshot_device(birth_device, &database.id);
    Ok(match &database.keys {
        KeySource::NodeSeed => {
            if personal_identity::database_id(seed) != database.id {
                return Err("this database id is not the one of the recovery phrase".into());
            }
            Keys {
                owner: node,
                sealer: Sealer::for_node_seed(seed)?,
                snapshot_device: DeviceId::from_bytes(personal_identity::snapshot_device(seed)),
            }
        }
        KeySource::SeedAndId => Keys {
            owner: node,
            sealer: Sealer::for_read_key(id, owned::content_encryption_key(seed, &database.id)?),
            // The snapshot stream is another stream of the owner, named from the birth
            // device.
            snapshot_device: shared(),
        },
        KeySource::Link { key, owner } => Keys {
            owner: *owner,
            sealer: Sealer::for_read_key(id, key.clone()),
            snapshot_device: shared(),
        },
    })
}

impl SyncDatabase {
    /// The database `database` of the table of the node, with the birth `birth_entry` its
    /// store or its author holds. Every database is built here. The birth must be signed by
    /// the owner that the key source names: this node's key, or the key a link named.
    pub(in crate::log_sync) fn of(
        host: &Host,
        database: &Database,
        birth_entry: SignedEntry,
    ) -> Result<Self, String> {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let id = DatabaseId::from_hex(&database.id).map_err(|_| "database id is not hex")?;
        let identity =
            chain_author::identity_of(host).map_err(|error| error.reply().message.to_owned())?;
        let birth_device = birth_entry.header().device_id;
        let keys = keys_of(database, id, &seed, identity.node_key, birth_device)?;
        if birth_entry.header().node_key != keys.owner {
            return Err("the birth of this database does not name its owner".into());
        }
        let birth_hash = entry_hash(&birth_entry).map_err(|error| error.to_string())?;
        // The author of the store cites the birth in every entry it signs. A device that
        // joined the database signs once it holds the birth.
        if let Some(author) = crate::database_author::of(&host.home, &database.id) {
            author.bind_birth(birth_hash, birth_entry.header().lamport);
        }
        let birth = AcceptedMeta::of(birth_entry.clone(), true);
        let node_hex = identity.node_key.to_hex();
        let device_hex = identity.device_id.to_hex();
        let upload = upload_identity(&database.id, &node_hex, &device_hex)?;
        let store = Arc::clone(&database.store);
        Ok(Self {
            sealer: keys.sealer,
            publisher_hex: keys.owner.to_hex(),
            birth_device_hex: birth_device.to_hex(),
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
            birth_entry,
            birth,
            birth_hash,
            upload,
        })
    }
}

/// The birth of `database` that this node holds: the one the author of its store minted,
/// the one the node seed gives when the keys of the store come from the seed alone, or the
/// row its store keeps. `None` while this node did not learn it from the relay yet.
pub(in crate::log_sync) async fn held_birth(
    host: &Host,
    database: &Database,
) -> Result<Option<SignedEntry>, String> {
    let minted = crate::database_author::of(&host.home, &database.id)
        .and_then(|author| author.birth_entry().cloned());
    if minted.is_some() {
        return Ok(minted);
    }
    if matches!(database.keys, KeySource::NodeSeed) {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let identity =
            chain_author::identity_of(host).map_err(|error| error.reply().message.to_owned())?;
        let (birth, _, _) = crate::database_birth::personal(&seed, &identity)?;
        return Ok(Some(birth));
    }
    super::cited::birth(&database.store).await
}
