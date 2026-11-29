//! The store and identities selected for a sync turn and its background work.
use super::birth_of;
use crate::host::owned::{self, ResolvedStore};
use crate::host::Host;
use crate::log_sync::chain_author::{self, AuthorIdentity};
use crate::personal_identity;
use crate::personal_seal::Sealer;
use crate::registered_share::RegisteredShare;
use cloud_backup_protocol::{AccountId, CloudScope, DecimalU64};
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::UploadIdentity;
use fold_db::storage::disk_pack::PackRuntime;
use mutation_log::{entry_hash, AcceptedMeta, DatabaseId, DeviceId, EntryHash, SignedEntry};
use std::sync::Arc;
use zeroize::Zeroizing;

/// A database's store, signed stream identities, sealing key and upload position.
pub(in crate::log_sync) struct SyncDatabase {
    pub(super) store: Arc<FoldDB>,
    pub(super) database_id: String,
    pub(super) database: DatabaseId,
    pub(super) identity: AuthorIdentity,
    pub(super) node_hex: String,
    pub(super) publisher_hex: String,
    pub(super) device_hex: String,
    pub(super) birth_device_hex: String,
    /// The device id of the stream that holds the `snapshot` entries, and its hex.
    pub(super) snapshot_device: DeviceId,
    pub(super) snapshot_device_hex: String,
    /// The name of this device's stream in the head rows.
    pub(super) own_stream: String,
    pub(super) sealer: Sealer,
    /// The birth entry. It is the same on every device. A device uploads it
    /// when the relay lacks it, and every personal entry cites it.
    pub(super) birth_entry: SignedEntry,
    pub(super) birth: AcceptedMeta,
    pub(super) birth_hash: EntryHash,
    pub(super) runtime: Arc<PackRuntime>,
    pub(super) upload: Arc<UploadIdentity>,
    /// Whose database this is to this node.
    pub(super) role: Role,
    /// Where the receiver finds the entries an incoming entry cites and the grants that count.
    pub(super) grants: GrantSource,
    /// True when the engine freezes snapshots of this database and sweeps the relay for it.
    pub(super) snapshots: bool,
}

/// Where the receiver finds what `AcceptEntry` needs beyond the stream head: the entries
/// an incoming entry cites and the grants in force. It is what makes the engine's check
/// the check of one database.
///
/// Stage 2.4 of `docs/designs/unified-sharing.md` adds the source of a shared database on
/// the personal machinery: the signed-log rows of its own store (birth, grants, undecided
/// proposals, decisions) counted by the grant rules of `mutation_log`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::log_sync) enum GrantSource {
    /// No grants: only the owner's key counts and an entry cites only the birth, which the
    /// database names itself. The personal database, and an owned shared database, whose
    /// engine only sends today.
    OwnerOnly,
    /// The rows a received replica keeps beside its head rows (`cited`): the entries that
    /// later entries cite, the grants among them. Each applied entry writes its rows in the
    /// transaction of its head row (`incoming_kinds`).
    ReplicaRows,
}

/// What a database is to this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::log_sync) enum Role {
    /// Its personal database.
    Personal,
    /// A shared database it owns. Its entries are taken into its history before
    /// they go up (see `owned_capture`).
    Owner,
    /// A shared database it received: a read-only replica of the owner's streams.
    Member,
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

impl SyncDatabase {
    pub(super) fn personal(host: &Host) -> Result<Self, String> {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let database_id = personal_identity::database_id(&seed);
        let registered = host
            .owned
            .owner()
            .map_err(|_| "the personal database is not registered".to_owned())?
            .id;
        if registered != database_id {
            return Err("the personal database id is not the one of the recovery phrase".into());
        }
        let database = DatabaseId::from_hex(&database_id).map_err(|_| "database id is not hex")?;
        let identity =
            chain_author::identity_of(host).map_err(|error| error.reply().message.to_owned())?;
        let birth_device = DeviceId::from_bytes(personal_identity::birth_device(&seed));
        let (birth_entry, birth, birth_hash) = birth_of(&seed, &identity)?;
        let snapshot_device = DeviceId::from_bytes(personal_identity::snapshot_device(&seed));
        let node_hex = identity.node_key.to_hex();
        let device_hex = identity.device_id.to_hex();
        let upload = upload_identity(&database_id, &node_hex, &device_hex)?;
        Ok(Self {
            store: Arc::clone(&host.db),
            sealer: Sealer::for_node_seed(&seed)?,
            publisher_hex: birth_entry.header().node_key.to_hex(),
            birth_device_hex: birth_device.to_hex(),
            snapshot_device,
            snapshot_device_hex: snapshot_device.to_hex(),
            own_stream: format!("{node_hex}:{device_hex}"),
            runtime: host.db.db_ops().native_runtime(),
            database_id,
            database,
            identity,
            node_hex,
            device_hex,
            birth_entry,
            birth,
            birth_hash,
            upload,
            role: Role::Personal,
            grants: GrantSource::OwnerOnly,
            snapshots: true,
        })
    }

    /// A shared database this node owns. Its store signs every write, grant and
    /// decision on this device's stream, and its birth is on a stream of its own:
    /// the one this device minted, or the one a second device of the owner pulled.
    pub(super) fn owned(host: &Host, database_id: &str) -> Result<Self, String> {
        let Ok(ResolvedStore::Owned(store)) = host.owned.resolve(database_id) else {
            return Err("this shared database is not open on this node".into());
        };
        let author = crate::database_author::owned(&host.home, database_id)
            .ok_or("this shared database does not sign its writes on this node")?;
        let birth_entry = match author.birth_entry() {
            Some(entry) => entry.clone(),
            None => crate::log_sync::histories_for(host)
                .with_mut(database_id, |history| {
                    let (hash, _) = history.birth_entry()?;
                    history
                        .get_accepted(&hash)
                        .and_then(|meta| meta.entry.clone())
                })?
                .ok_or("this database has no signed birth on this node; sync first")?,
        };
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
        let identity =
            chain_author::identity_of(host).map_err(|error| error.reply().message.to_owned())?;
        if birth_entry.header().node_key != identity.node_key {
            return Err("this node is not the publisher of this database".into());
        }
        let birth_hash = entry_hash(&birth_entry).map_err(|error| error.to_string())?;
        let birth = AcceptedMeta::of(birth_entry.clone(), true);
        // The birth device names the stream that holds only the birth. A shared
        // database has no snapshot stream; the field names the birth stream too.
        let birth_device = birth_entry.header().device_id;
        let node_hex = identity.node_key.to_hex();
        let device_hex = identity.device_id.to_hex();
        let upload = upload_identity(database_id, &node_hex, &device_hex)?;
        Ok(Self {
            sealer: Sealer::for_read_key(
                database,
                owned::content_encryption_key(&seed, database_id)?,
            ),
            publisher_hex: node_hex.clone(),
            birth_device_hex: birth_device.to_hex(),
            snapshot_device: birth_device,
            snapshot_device_hex: birth_device.to_hex(),
            own_stream: format!("{node_hex}:{device_hex}"),
            runtime: store.db_ops().native_runtime(),
            store,
            database_id: database_id.to_owned(),
            database,
            identity,
            node_hex,
            device_hex,
            birth_entry,
            birth,
            birth_hash,
            upload,
            role: Role::Owner,
            grants: GrantSource::OwnerOnly,
            snapshots: false,
        })
    }

    /// A shared database this node received, in its replica store. The birth is
    /// the one the replica learned (`member_birth`); it must name the owner the
    /// invitation named. Entries open with the read key of the invitation.
    pub(super) fn member(
        host: &Host,
        share: &RegisteredShare,
        store: Arc<FoldDB>,
        birth_entry: SignedEntry,
    ) -> Result<Self, String> {
        let database_id = share.id.as_str();
        let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
        let publisher_hex = share.publisher.as_str().to_owned();
        if birth_entry.header().node_key.to_hex() != publisher_hex {
            return Err("the birth of this database does not name its publisher".into());
        }
        let identity =
            chain_author::identity_of(host).map_err(|error| error.reply().message.to_owned())?;
        let read_key = crate::registered_share::content_material(&host.home, &share.id)
            .map_err(|_| "the read key of this shared database is not on this node".to_owned())?;
        let birth_hash = entry_hash(&birth_entry).map_err(|error| error.to_string())?;
        let birth = AcceptedMeta::of(birth_entry.clone(), true);
        let birth_device = birth_entry.header().device_id;
        let node_hex = identity.node_key.to_hex();
        let device_hex = identity.device_id.to_hex();
        let upload = upload_identity(database_id, &node_hex, &device_hex)?;
        Ok(Self {
            sealer: Sealer::for_read_key(database, read_key),
            publisher_hex,
            birth_device_hex: birth_device.to_hex(),
            snapshot_device: birth_device,
            snapshot_device_hex: birth_device.to_hex(),
            own_stream: format!("{node_hex}:{device_hex}"),
            runtime: store.db_ops().native_runtime(),
            store,
            database_id: database_id.to_owned(),
            database,
            identity,
            node_hex,
            device_hex,
            birth_entry,
            birth,
            birth_hash,
            upload,
            role: Role::Member,
            grants: GrantSource::ReplicaRows,
            snapshots: false,
        })
    }
}
