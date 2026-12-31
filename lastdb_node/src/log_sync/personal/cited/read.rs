//! Reads of a shared database's signed-log rows: the creation, the grant book, the
//! inbox, decisions, a member's own proposals, relays and device heads.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use fold_db::fold_db_core::mutation_manager::SIGNED_FRAME_PAGE;
use fold_db::fold_db_core::FoldDB;
use mutation_log::{DeviceHead, EntryId, GrantBook, SignedEntry};

use super::{decode, failed, Mine, Stub, DECIDED, GRANTS, HEADS, INBOX, MINE, PAGE};

const MAX_CACHED_GRANT_BOOKS: usize = 64;
static GRANT_BOOK_CACHE: OnceLock<Mutex<HashMap<u64, (u64, GrantBook)>>> = OnceLock::new();

fn grant_cache() -> &'static Mutex<HashMap<u64, (u64, GrantBook)>> {
    GRANT_BOOK_CACHE.get_or_init(Mutex::default)
}

/// The signed creation this store holds, once it learned it.
pub(in crate::log_sync) async fn creation(store: &FoldDB) -> Result<Option<SignedEntry>, String> {
    crate::database_creation::persisted(store).await
}

async fn grant_stubs(store: &FoldDB) -> Result<Vec<(EntryId, Stub)>, String> {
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
fn grant_hash(key: &str) -> Result<EntryId, String> {
    key.rsplit('/')
        .next()
        .and_then(|hex| EntryId::from_hex(hex).ok())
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
    hash: &EntryId,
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

/// One page of undecided proposals in order. The last key remains a valid cursor even
/// when deciding a proposal deletes its row.
pub(in crate::log_sync) async fn inbox(
    store: &FoldDB,
    after: Option<&str>,
) -> Result<(Vec<SignedEntry>, Option<String>), String> {
    let page = store
        .mutation_manager()
        .signed_log_rows(INBOX, after, SIGNED_FRAME_PAGE)
        .await
        .map_err(|error| failed(&error))?;
    let next = page
        .last()
        .filter(|_| page.len() == SIGNED_FRAME_PAGE)
        .map(|(key, _)| key.clone());
    let mut found = Vec::with_capacity(page.len());
    for (_, value) in page {
        found.push(
            SignedEntry::from_frame(&value)
                .map_err(|_| "an inbox row of this database is not valid".to_owned())?,
        );
    }
    Ok((found, next))
}

/// `published` or `not_accepted` for a decided proposal, `None` while it waits.
pub(in crate::log_sync) async fn decided(
    store: &FoldDB,
    proposal: &EntryId,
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

/// The owner's latest device heads.
pub(in crate::log_sync) async fn heads(store: &FoldDB) -> Result<Vec<DeviceHead>, String> {
    row(store, HEADS).await?.map_or(Ok(Vec::new()), |bytes| {
        let rows = serde_json::from_slice(&bytes).map_err(|_| "the heads row is not valid")?;
        super::codec::heads_from_disk(rows)
    })
}
