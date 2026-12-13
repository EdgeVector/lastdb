//! Reads of a shared database's signed-log rows: the birth, the grant book, the
//! inbox, decisions, a member's own proposals, relays and device heads.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use fold_db::fold_db_core::FoldDB;
use mutation_log::{DeviceHead, EntryHash, GrantBook, RelayUrl, SignedEntry};

use super::{decode, failed, Mine, Stub, DECIDED, GRANTS, HEADS, INBOX, MINE, PAGE, RELAYS};

const MAX_CACHED_GRANT_BOOKS: usize = 64;
static GRANT_BOOK_CACHE: OnceLock<Mutex<HashMap<u64, (u64, GrantBook)>>> = OnceLock::new();

fn grant_cache() -> &'static Mutex<HashMap<u64, (u64, GrantBook)>> {
    GRANT_BOOK_CACHE.get_or_init(Mutex::default)
}

/// The signed birth this store holds, once it learned it.
pub(in crate::log_sync) async fn birth(store: &FoldDB) -> Result<Option<SignedEntry>, String> {
    crate::database_birth::persisted(store).await
}

async fn grant_stubs(store: &FoldDB) -> Result<Vec<(EntryHash, Stub)>, String> {
    let manager = store.mutation_manager();
    let mut stubs = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(GRANTS, after.as_deref(), PAGE)
            .await
            .map_err(|error| failed(&error))?;
        let full = page.len() == PAGE;
        for (key, value) in page {
            stubs.push((grant_hash(&key)?, decode(&value)?));
            after = Some(key);
        }
        if !full {
            return Ok(stubs);
        }
    }
}

/// The entry hash a grant row key `share/grant/<grantee>/<hash>` names.
fn grant_hash(key: &str) -> Result<EntryHash, String> {
    key.rsplit('/')
        .next()
        .and_then(|hex| EntryHash::from_hex(hex).ok())
        .ok_or_else(|| "a grant row key of this database is not valid".to_owned())
}

/// The grant book of the database, cached by runtime instance and published frontier so idle
/// sync turns do not rescan every `share/grant/` row.
pub(in crate::log_sync) async fn grant_book(store: &FoldDB) -> Result<GrantBook, String> {
    let runtime = store.db_ops().native_runtime();
    let instance_id = runtime.instance_id();
    let frontier = runtime.published_frontier();
    {
        let guard = grant_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, book)) = guard
            .get(&instance_id)
            .filter(|(cached_frontier, _)| *cached_frontier == frontier)
        {
            return Ok(book.clone());
        }
    }
    let stubs = grant_stubs(store).await?;
    let book = GrantBook::from_grants(
        stubs
            .into_iter()
            .filter_map(|(hash, stub)| stub.book_grant(hash)),
    );
    {
        let mut guard = grant_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let stale = guard
            .get(&instance_id)
            .is_some_and(|(cached_frontier, _)| *cached_frontier > frontier);
        if !stale {
            if guard.len() >= MAX_CACHED_GRANT_BOOKS && !guard.contains_key(&instance_id) {
                guard.clear();
            }
            guard.insert(instance_id, (frontier, book.clone()));
        }
    }
    Ok(book)
}

async fn row(store: &FoldDB, key: &str) -> Result<Option<Vec<u8>>, String> {
    store
        .mutation_manager()
        .signed_log_row(key)
        .await
        .map_err(|error| failed(&error))
}

/// One exact grant, addressed by hash through its cited row and grantee key.
pub(in crate::log_sync) async fn named_grant(
    store: &FoldDB,
    hash: &EntryHash,
) -> Result<Option<mutation_log::BookGrant>, String> {
    let Some(bytes) = row(store, &format!("{}{}", super::CITED, hash.to_hex())).await? else {
        return Ok(None);
    };
    let stub = decode(&bytes)?;
    let Some(body) = stub.grant else {
        return Ok(None);
    };
    let grantee = match body.grantee {
        mutation_log::Grantee::Any => "any".to_owned(),
        mutation_log::Grantee::Member(key) => key.to_hex(),
    };
    row(store, &format!("{GRANTS}{grantee}/{}", hash.to_hex()))
        .await?
        .map(|bytes| decode(&bytes).map(|stub| stub.book_grant(*hash)))
        .transpose()
        .map(Option::flatten)
}

/// The undecided member proposals of an owner device's inbox, by order value.
pub(in crate::log_sync) async fn inbox(store: &FoldDB) -> Result<Vec<SignedEntry>, String> {
    let manager = store.mutation_manager();
    let mut found = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(INBOX, after.as_deref(), PAGE)
            .await
            .map_err(|error| failed(&error))?;
        let full = page.len() == PAGE;
        for (key, value) in page {
            found.push(
                serde_json::from_slice::<SignedEntry>(&value)
                    .map_err(|_| "an inbox row of this database is not valid".to_owned())?,
            );
            after = Some(key);
        }
        if !full {
            return Ok(found);
        }
    }
}

/// `published` or `not_accepted` for a decided proposal, `None` while it waits.
pub(in crate::log_sync) async fn decided(
    store: &FoldDB,
    proposal: &EntryHash,
) -> Result<Option<String>, String> {
    let value = row(store, &format!("{DECIDED}{}", proposal.to_hex())).await?;
    value
        .map(|bytes| String::from_utf8(bytes).map_err(|_| "a decided row is not valid".to_owned()))
        .transpose()
}

/// A proposal this member signed under the idempotency key `mutation_id`.
pub(in crate::log_sync) async fn mine(
    store: &FoldDB,
    mutation_id: &str,
) -> Result<Option<Mine>, String> {
    row(store, &format!("{MINE}{mutation_id}"))
        .await?
        .map(|bytes| {
            let wire: disk_format::dto_store_replay::ShareMineRow = serde_json::from_slice(&bytes)
                .map_err(|_| "a proposal row is not valid".to_owned())?;
            Mine::from_disk(wire)
        })
        .transpose()
}

/// Every row of a proposal this member signed, by idempotency key: key and value. A store
/// restored from the owner's snapshot takes them over; no other store holds them.
pub(in crate::log_sync::personal) async fn mine_rows(
    store: &FoldDB,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let manager = store.mutation_manager();
    let mut rows = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(MINE, after.as_deref(), PAGE)
            .await
            .map_err(|error| failed(&error))?;
        let full = page.len() == PAGE;
        after = page.last().map(|(key, _)| key.clone()).or(after);
        rows.extend(page);
        if !full {
            return Ok(rows);
        }
    }
}

type UndecidedCacheMap = HashMap<u64, ((u64, u64), bool)>;
static UNDECIDED_MINE_CACHE: OnceLock<Mutex<UndecidedCacheMap>> = OnceLock::new();

fn undecided_mine_cache() -> &'static Mutex<UndecidedCacheMap> {
    UNDECIDED_MINE_CACHE.get_or_init(Mutex::default)
}

/// True when this member holds at least one uploaded (`writer_seq <= acked`) proposal in
/// `share/mine/` without a `share/decided/<hash>` row yet, cached by `(frontier, acked)`.
pub(in crate::log_sync) async fn has_undecided_mine(store: &FoldDB) -> Result<bool, String> {
    let runtime = store.db_ops().native_runtime();
    let instance_id = runtime.instance_id();
    let acked = runtime.accepted_status().acked;
    let state_key = (runtime.published_frontier(), acked);
    let cached_hit = undecided_mine_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&instance_id)
        .and_then(|&(cached, pending)| (cached == state_key).then_some(pending));
    if let Some(pending) = cached_hit {
        return Ok(pending);
    }
    let pending = scan_undecided_mine(store, acked).await?;
    let mut guard = undecided_mine_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let stale = guard
        .get(&instance_id)
        .is_some_and(|(cached, _)| *cached > state_key);
    if !stale {
        if guard.len() >= MAX_CACHED_GRANT_BOOKS && !guard.contains_key(&instance_id) {
            guard.clear();
        }
        guard.insert(instance_id, (state_key, pending));
    }
    Ok(pending)
}

async fn scan_undecided_mine(store: &FoldDB, acked: u64) -> Result<bool, String> {
    if acked == 0 {
        return Ok(false);
    }
    let manager = store.mutation_manager();
    manager
        .in_replay_read_scope(async {
            let mut after: Option<String> = None;
            loop {
                let page = manager
                    .signed_log_rows(MINE, after.as_deref(), PAGE)
                    .await?;
                let full = page.len() == PAGE;
                for (key, value) in page {
                    let wire: disk_format::dto_store_replay::ShareMineRow =
                        serde_json::from_slice(&value).map_err(|_| {
                            fold_db::schema::types::SchemaError::InvalidData(
                                "a proposal row is not valid".into(),
                            )
                        })?;
                    let mine = Mine::from_disk(wire)
                        .map_err(fold_db::schema::types::SchemaError::InvalidData)?;
                    if mine.writer_seq <= acked {
                        let dec_key = format!("{DECIDED}{}", mine.entry_hash.to_hex());
                        if manager.signed_log_row(&dec_key).await?.is_none() {
                            return Ok(true);
                        }
                    }
                    after = Some(key);
                }
                if !full {
                    return Ok(false);
                }
            }
        })
        .await
        .map_err(|error| failed(&error))
}

/// The owner's latest relay list.
pub(in crate::log_sync) async fn relays(store: &FoldDB) -> Result<Vec<RelayUrl>, String> {
    row(store, RELAYS).await?.map_or(Ok(Vec::new()), |bytes| {
        serde_json::from_slice(&bytes)
            .map(super::codec::relays_from_disk)
            .map_err(|_| "the relay row is not valid".to_owned())
    })
}

/// The owner's latest device heads.
pub(in crate::log_sync) async fn heads(store: &FoldDB) -> Result<Vec<DeviceHead>, String> {
    row(store, HEADS).await?.map_or(Ok(Vec::new()), |bytes| {
        let rows = serde_json::from_slice(&bytes).map_err(|_| "the heads row is not valid")?;
        super::codec::heads_from_disk(rows)
    })
}
