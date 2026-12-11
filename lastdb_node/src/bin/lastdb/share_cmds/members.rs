//! Owner commands to grant, list and end a member's access to a shared database.
//!
//! Each command posts one action (`grant`, `grants`, `remove_member`) of
//! `POST /v1/x/databases` on the owner socket. An app on the app socket sends
//! the same actions, and the node runs the same code for both
//! (`exec/app_api/databases_chain.rs`).

use crate::{parse_json_or_error, post_json_with_timeout, require_reachable, DatabaseTarget};
use lastdb_node::lastdb_uds::{admin_handler_timeout, handler_timeout};
use lastdb_node::share_invitation::ShareContact;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const DAY_MS: u64 = 24 * 60 * 60 * 1000;
/// Access a grant keeps by renewal when `--days` is not given.
pub(super) const DEFAULT_DAYS: u64 = 30;
const MAX_DAYS: u64 = 366;

fn now_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

/// A time in UTC, such as `2026-12-12T09:30:00Z`.
fn when(ms: u64) -> String {
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || format!("{ms} ms"),
            |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        )
}

/// The node key of a member: 64 hex characters, or a contact file made by `share contact`.
fn member_key(member: &str) -> Result<String, String> {
    let path = Path::new(member);
    if !path.is_file() {
        return Ok(member.trim().to_owned());
    }
    let bytes = lastdb_node::profile::private_fs::read_file_limited(path, 512, false)
        .ok()
        .flatten()
        .ok_or("cannot read the member contact file")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "invalid share contact file")?;
    let contact = ShareContact::parse(text.trim()).map_err(|e| e.to_string())?;
    Ok(contact.identity_public_key().as_str().to_owned())
}

fn call(data_dir: Option<PathBuf>, database: &str, mut body: Value) -> Result<Value, String> {
    let target = DatabaseTarget::open(data_dir, Some(database))?;
    require_reachable(&target.socket)?;
    body["database"] = json!(target.selector.as_deref());
    let raw = post_json_with_timeout(
        &target.socket,
        lastdb_api::limits::routes::V1_X_DATABASES,
        &body,
        admin_handler_timeout().saturating_add(handler_timeout()),
    )?;
    parse_json_or_error(&raw, "database share")
}

fn number(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(Value::as_u64)
}

pub(super) fn grant(
    data_dir: Option<PathBuf>,
    database: &str,
    member: &str,
    role: &str,
    days: Option<u64>,
    period_seconds: Option<u64>,
    json_out: bool,
) -> Result<(), String> {
    let days = days.unwrap_or(DEFAULT_DAYS);
    if !(1..=MAX_DAYS).contains(&days) {
        return Err(format!("--days must be from 1 to {MAX_DAYS}"));
    }
    let key = member_key(member)?;
    let renew_until_ms = now_ms().saturating_add(days.saturating_mul(DAY_MS));
    let mut body = json!({
        "action": "grant", "grantee": key, "role": role, "renew_until_ms": renew_until_ms,
    });
    if let Some(seconds) = period_seconds {
        body["period_ms"] = json!(seconds.saturating_mul(1000));
    }
    let reply = call(data_dir, database, body)?;
    if json_out {
        println!("{reply}");
        return Ok(());
    }
    let ends = number(&reply, "until_ms").map_or_else(String::new, when);
    println!("Granted {role} on {database} to {key}.");
    println!("The node renews the grant until {}.", when(renew_until_ms));
    println!("Each grant lasts one period; the current one ends {ends}.");
    println!("End access with: lastdb share remove {database} --member {key}");
    Ok(())
}

pub(super) fn members(
    data_dir: Option<PathBuf>,
    database: &str,
    json_out: bool,
) -> Result<(), String> {
    let reply = call(data_dir, database, json!({ "action": "grants" }))?;
    if json_out {
        println!("{reply}");
        return Ok(());
    }
    let rows = reply["members"].as_array().cloned().unwrap_or_default();
    if rows.is_empty() && reply.get("any").is_none() {
        println!("No member holds access to {database}.");
        return Ok(());
    }
    let now = now_ms();
    println!(
        "{:<64}  {:<6}  {:<20}  RENEWAL",
        "MEMBER", "ROLE", "ACCESS UNTIL"
    );
    for row in &rows {
        let renewal = match number(row, "renew_until_ms") {
            Some(end) if end > now => format!("renews until {}", when(end)),
            Some(_) => "stopped (removed)".to_owned(),
            None => "none".to_owned(),
        };
        println!(
            "{:<64}  {:<6}  {:<20}  {renewal}",
            row["nodeKey"].as_str().unwrap_or("?"),
            row["role"].as_str().unwrap_or("?"),
            number(row, "until_ms").map_or_else(String::new, when),
        );
    }
    if let Some(until) = number(&reply, "any_until_ms") {
        println!("Anyone with the link can read until {}.", when(until));
    }
    Ok(())
}

pub(super) fn remove(
    data_dir: Option<PathBuf>,
    database: &str,
    member: &str,
    json_out: bool,
) -> Result<(), String> {
    let key = member_key(member)?;
    let body = json!({ "action": "remove_member", "grantee": key });
    let reply = call(data_dir.clone(), database, body)?;
    // The member's access lasts to the latest end among all its grants, which may be later
    // than the end of the grant just signed. Ask the node for the folded view.
    let folded = call(data_dir, database, json!({ "action": "grants" }))
        .ok()
        .and_then(|view| {
            view["members"]
                .as_array()?
                .iter()
                .find(|row| row["nodeKey"].as_str() == Some(key.as_str()))
                .and_then(|row| number(row, "until_ms"))
        });
    let end = folded.max(number(&reply, "until_ms"));
    if json_out {
        println!(
            "{}",
            json!({
                "removed": key,
                "role": reply["role"],
                "renewal_stopped": true,
                "access_ends_at": end.map(when),
                "access_ends_ms": end,
            })
        );
        return Ok(());
    }
    println!("Stopped renewing {key} on {database}.");
    println!(
        "Access does not end at once. It ends when the current grant ends: {}.",
        end.map_or_else(|| "(unknown)".to_owned(), when)
    );
    println!("LastDB cannot end a grant earlier than that.");
    Ok(())
}
