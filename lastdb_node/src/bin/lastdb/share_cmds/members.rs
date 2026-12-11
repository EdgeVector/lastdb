//! Owner commands to grant, list and end a member's access to a shared database.
//!
//! Each command posts one action (`grant`, `grants`, `remove_member`) of
//! `POST /v1/x/databases` on the owner socket. An app on the app socket sends
//! the same actions, and the node runs the same code for both
//! (`exec/app_api/databases_chain.rs`).

use crate::{describe, require_reachable, DatabaseTarget};
use lastdb_api::route::DatabasesRoute;
use lastdb_api::{
    DatabaseSelector, DatabasesGrantReply, DatabasesGrantRequest, DatabasesGrantsReply,
    DatabasesGrantsRequest, DatabasesRemoveMemberRequest, DatabasesReply, DatabasesRequest, Role,
};
use lastdb_node::lastdb_uds::{admin_handler_timeout, handler_timeout};
use lastdb_node::share_invitation::ShareContact;
use serde::Serialize;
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

/// The database of a share command, resolved on the node of `data_dir`.
fn target(data_dir: Option<PathBuf>, database: &str) -> Result<DatabaseTarget, String> {
    let target = DatabaseTarget::open(data_dir, Some(database))?;
    require_reachable(&target.socket)?;
    Ok(target)
}

fn selector(target: &DatabaseTarget) -> Option<DatabaseSelector> {
    target.selector.clone().map(DatabaseSelector)
}

fn call(target: &DatabaseTarget, body: &DatabasesRequest) -> Result<DatabasesReply, String> {
    target
        .client()
        .timeout(admin_handler_timeout().saturating_add(handler_timeout()))
        .call::<DatabasesRoute>(body)
        .map_err(|error| format!("database share: {}", describe(&error)))
}

/// A `grant` or `remove_member` action and its grant reply.
fn call_grant(
    target: &DatabaseTarget,
    body: DatabasesRequest,
) -> Result<DatabasesGrantReply, String> {
    match call(target, &body)? {
        DatabasesReply::Grant(reply) => Ok(reply),
        _ => Err("database share: the reply is not a grant".into()),
    }
}

fn grants(target: &DatabaseTarget) -> Result<DatabasesGrantsReply, String> {
    let body = DatabasesRequest::Grants(DatabasesGrantsRequest {
        database: selector(target),
        ..DatabasesGrantsRequest::default()
    });
    match call(target, &body)? {
        DatabasesReply::Grants(reply) => Ok(reply),
        _ => Err("database share: the reply is not a member list".into()),
    }
}

fn role_word(role: Role) -> &'static str {
    match role {
        Role::Read => "read",
        Role::Submit => "submit",
        Role::Write => "write",
    }
}

fn parse_role(role: &str) -> Result<Role, String> {
    match role {
        "read" => Ok(Role::Read),
        "submit" => Ok(Role::Submit),
        "write" => Ok(Role::Write),
        other => Err(format!("unknown role '{other}'; use read, submit or write")),
    }
}

fn print_json_line<T: Serialize>(value: &T) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|e| e.to_string())?
    );
    Ok(())
}

/// `lastdb share remove --json` output.
#[derive(Serialize)]
struct RemovedJson<'a> {
    removed: &'a str,
    role: Role,
    renewal_stopped: bool,
    access_ends_at: Option<String>,
    access_ends_ms: Option<u64>,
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
    let target = target(data_dir, database)?;
    let body = DatabasesGrantRequest {
        action: Default::default(),
        database: selector(&target),
        grantee: key.clone(),
        role: parse_role(role)?,
        until_ms: None,
        period_ms: period_seconds.map(|seconds| seconds.saturating_mul(1000)),
        renew_until_ms: Some(renew_until_ms),
    };
    let reply = call_grant(&target, DatabasesRequest::Grant(body))?;
    if json_out {
        return print_json_line(&reply);
    }
    let ends = when(reply.until_ms);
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
    let reply = grants(&target(data_dir, database)?)?;
    if json_out {
        return print_json_line(&reply);
    }
    let rows = &reply.members;
    if rows.is_empty() && reply.any.is_none() {
        println!("No member holds access to {database}.");
        return Ok(());
    }
    let now = now_ms();
    println!(
        "{:<64}  {:<6}  {:<20}  RENEWAL",
        "MEMBER", "ROLE", "ACCESS UNTIL"
    );
    for row in rows {
        let renewal = match row.renew_until_ms {
            Some(end) if end > now => format!("renews until {}", when(end)),
            Some(_) => "stopped (removed)".to_owned(),
            None => "none".to_owned(),
        };
        println!(
            "{:<64}  {:<6}  {:<20}  {renewal}",
            row.node_key,
            role_word(row.role),
            when(row.until_ms),
        );
    }
    if let Some(until) = reply.any_until_ms {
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
    let target = target(data_dir, database)?;
    let body = DatabasesRemoveMemberRequest {
        action: Default::default(),
        database: selector(&target),
        grantee: key.clone(),
    };
    let reply = call_grant(&target, DatabasesRequest::RemoveMember(body))?;
    // The member's access lasts to the latest end among all its grants, which may be later
    // than the end of the grant just signed. Ask the node for the folded view.
    let folded = grants(&target).ok().and_then(|view| {
        view.members
            .iter()
            .find(|row| row.node_key == key)
            .map(|row| row.until_ms)
    });
    let end = folded.max(Some(reply.until_ms));
    if json_out {
        return print_json_line(&RemovedJson {
            removed: &key,
            role: reply.role,
            renewal_stopped: true,
            access_ends_at: end.map(when),
            access_ends_ms: end,
        });
    }
    println!("Stopped renewing {key} on {database}.");
    println!(
        "Access does not end at once. It ends when the current grant ends: {}.",
        end.map_or_else(|| "(unknown)".to_owned(), when)
    );
    println!("LastDB cannot end a grant earlier than that.");
    Ok(())
}
