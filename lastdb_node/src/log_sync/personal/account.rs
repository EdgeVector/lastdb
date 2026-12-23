//! Discovery is independent of snapshot order. A directory entry is a hint,
//! never authority to open a store. Restore still verifies each signed creation.
use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use fold_db::crypto::unified::{derive, open, seal};
use mutation_log::{NodeKey, StreamId};
use relay_protocol::{
    AccountDatabase, AccountDatabases, AccountDatabasesRequest, ACCOUNT_NAME_KEY, ACCOUNT_PAGE,
};
use zeroize::Zeroizing;

use super::recovery_inventory::Inventory;
use super::Ctx;
use crate::log_sync::relay::RelayClient;

fn client(base: &str, seed: &[u8; 32]) -> Result<RelayClient, String> {
    let key = SigningKey::from_bytes(seed);
    let signer = NodeKey::from_bytes(key.verifying_key().to_bytes()).to_hex();
    // Account requests have no stream. Never create a device id just to list.
    RelayClient::new(base, key, signer, &StreamId::from_bytes([0; 32]))
}

fn request(id: &str, action: &str) -> AccountDatabasesRequest {
    AccountDatabasesRequest {
        database_id: id.into(),
        action: action.into(),
        after: String::new(),
        sealed_name: String::new(),
    }
}

fn name(seed: &[u8; 32], row: &AccountDatabase) -> Option<String> {
    let id = row.database_id.as_bytes();
    let key = derive(seed, ACCOUNT_NAME_KEY, id);
    let bytes = URL_SAFE_NO_PAD.decode(&row.sealed_name).ok()?;
    let text = String::from_utf8(open(&key, id, &bytes).ok()?).ok()?;
    crate::profile::valid_database_name(&text).then_some(text)
}

// A lost label cannot hold up a backup. The creation already registers the id.
// The same owner may publish the label from either the log or snapshot path.
pub(super) async fn label(ctx: &Ctx<'_>, client: &RelayClient) {
    if ctx.node_hex != ctx.owner_hex || ctx.database_id == ctx.host.owned.default_id() {
        return;
    }
    let Some(name) = ctx.host.owned.row_of(&ctx.database_id).and_then(|r| r.name) else {
        return;
    };
    let seed = Zeroizing::new(ctx.identity.signing_key.to_bytes());
    let id = ctx.database_id.as_bytes();
    let key = derive(seed.as_ref(), ACCOUNT_NAME_KEY, id);
    if let Ok(bytes) = seal(&key, id, name.as_bytes()) {
        let mut req = request(&ctx.database_id, "label");
        req.sealed_name = URL_SAFE_NO_PAD.encode(bytes);
        if client.call::<AccountDatabases>(&req).await.is_err() {
            tracing::warn!("cloud label unavailable, recovery can use the database id");
        }
    }
}

async fn pages(base: &str, seed: &[u8; 32]) -> Result<Option<Vec<AccountDatabase>>, String> {
    let client = client(base, seed)?;
    let mut req = request(&crate::personal_identity::database_id(seed), "list");
    let mut rows = Vec::new();
    loop {
        let page = match client.call_tracked::<AccountDatabases>(&req).await {
            Ok((page, _)) => page,
            Err(e)
                if rows.is_empty() && e.refusal(404).is_some_and(|r| r.field == "http.route") =>
            {
                return Ok(None)
            }
            Err(e) => return Err(e.message),
        };
        if page.databases.len() > ACCOUNT_PAGE || (page.more && page.databases.is_empty()) {
            return Err("invalid account page".into());
        }
        for row in page.databases {
            if !relay_protocol::is_hex64(&row.database_id)
                || row.database_id <= req.after
                || !matches!(row.state.as_str(), "active" | "deleting" | "deleted")
            {
                return Err("invalid account database".into());
            }
            req.after.clone_from(&row.database_id);
            rows.push(row);
        }
        if !page.more {
            return Ok(Some(rows));
        }
    }
}

pub(super) struct Directory {
    pub(super) personal: bool,
    pub(super) siblings: Inventory,
}

pub(super) async fn discover(base: &str, seed: &[u8; 32]) -> Result<Option<Directory>, String> {
    let Some(rows) = pages(base, seed).await? else {
        return Ok(None);
    };
    let default = crate::personal_identity::database_id(seed);
    let personal = rows
        .iter()
        .any(|row| row.state == "active" && row.database_id == default);
    let mut result = Inventory::new();
    for row in rows {
        if row.state == "active" && row.database_id != default {
            let label = name(seed, &row).unwrap_or_else(|| row.database_id.clone());
            result.insert(row.database_id, label);
        }
    }
    Ok(Some(Directory {
        personal,
        siblings: result,
    }))
}

/// List the connected owner's backups or change one deletion request.
/// # Errors
/// Refuses an invalid id, another owner's database or an unsupported relay.
pub async fn account_databases(
    home: &std::path::Path,
    base: &str,
    seed: &[u8; 32],
    change: Option<(&str, bool)>,
) -> Result<Vec<(AccountDatabase, Option<String>)>, String> {
    let rows = if let Some((id, delete)) = change {
        if delete
            && !matches!(home.join(crate::host::R2_MODE).symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            return Err("cannot schedule cloud deletion from a direct R2 home".into());
        }
        let req = request(id, if delete { "delete" } else { "cancel" });
        req.check()
            .map_err(|_| "expected a full lowercase database id")?;
        let answer = client(base, seed)?.call::<AccountDatabases>(&req).await?;
        if answer.more
            || answer.databases.len() != 1
            || answer.databases[0].database_id != id
            || answer.databases[0].state != "active"
            || (answer.databases[0].delete_after_ms > 0) != delete
        {
            return Err("invalid deletion acknowledgement".into());
        }
        answer.databases
    } else {
        pages(base, seed)
            .await?
            .ok_or("relay does not support account management")?
    };
    let local = crate::host::owned::registered_databases(home);
    let default = crate::personal_identity::database_id(seed);
    Ok(rows
        .into_iter()
        .map(|row| {
            let label = if row.database_id == default {
                Some("Personal".into())
            } else {
                local
                    .iter()
                    .find(|entry| entry.id == row.database_id)
                    .and_then(|entry| entry.name.clone())
                    .or_else(|| name(seed, &row))
            };
            (row, label)
        })
        .collect())
}
