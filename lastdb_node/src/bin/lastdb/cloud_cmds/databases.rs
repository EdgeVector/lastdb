//! Owner-only operations on the cloud copy. No daemon mutation or local deletion.
use super::{print_pretty_json, setup};
use lastdb_api::cli::cloud::{CloudDatabaseJson, CloudDatabasesJson};
use lastdb_node::{cloud, offline_home::Directory};
use std::path::Path;

pub(super) fn run(home: &Path, args: &super::CloudDatabasesArgs) -> Result<(), String> {
    let (delete, confirm, cancel, json) = (
        args.delete.as_deref(),
        args.confirm.as_deref(),
        args.cancel_delete.as_deref(),
        args.json,
    );
    if delete != confirm || (delete.is_some() && cancel.is_some()) {
        return Err(
            "to schedule permanent cloud deletion repeat the full id with --delete ID --confirm ID"
                .into(),
        );
    }
    let change = delete
        .map(|id| (id, true))
        .or_else(|| cancel.map(|id| (id, false)));
    let dir = Directory::open(home).map_err(|e| e.to_string())?;
    let seed = dir.identity_seed()?.ok_or("missing home identity")?;
    let (_, account) = setup::account_from_seed_bytes(seed.as_ref())?;
    let base = cloud::relay_base_url(home).ok_or("connect to a cloud account first")?;
    let relay = cloud::validate_relay_url(&base)?;
    if let Some(saved) = cloud::load_verified_cloud_credentials(home)? {
        if saved
            .expected_account_id
            .as_deref()
            .is_some_and(|id| id != account.as_str())
            || saved.api_url.trim_end_matches('/') != relay
        {
            return Err("relay or identity differs from the connected account".into());
        }
    }
    let rows = crate::block_on(
        "cloud databases",
        lastdb_node::log_sync::account_databases(home, &relay, &seed, change),
    )?;
    let report = CloudDatabasesJson {
        account_id: account.as_str().into(),
        databases: rows
            .into_iter()
            .map(|(row, name)| CloudDatabaseJson {
                database_id: row.database_id,
                name: name.unwrap_or_default(),
                state: row.state,
                delete_after_ms: row.delete_after_ms,
                billing_after_ms: row.billing_after_ms,
            })
            .collect(),
    };
    if json {
        print_pretty_json(&report);
    } else {
        println!(
            "Account {} owns {} listed cloud databases",
            report.account_id,
            report.databases.len()
        );
        for row in report.databases {
            println!("{}  {}  {}", row.database_id, row.name, row.state);
            for (reason, deadline) in [
                ("Owner deletion", row.delete_after_ms),
                ("Billing retention", row.billing_after_ms),
            ] {
                if deadline > 0 {
                    println!("  {reason} ends at Unix time {deadline} ms");
                }
            }
        }
        if let Some(id) = delete {
            println!("Only the cloud copy is scheduled for deletion. Undo with lastdb cloud databases --cancel-delete {id}");
        }
    }
    Ok(())
}
