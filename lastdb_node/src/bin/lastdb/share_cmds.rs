//! Share contacts and local open-link mint/accept over the owner socket.
//!
//! Sealed invitations and LastDB Cloud share/members are deleted. Access is the
//! signed grant chain; People wraps the open link in a hand-off consent code.

use super::{describe, require_reachable, write_new_private_file, DatabaseTarget, ShareCommand};
use cloud_backup_protocol::Digest;
use lastdb_api::route::{DatabaseShareLinkRoute, DatabasesAcceptRoute};
use lastdb_api::{
    AcceptDatabaseLinkRequest, DatabasesListRequest, DatabasesReply, DatabasesRequest,
};
use lastdb_node::lastdb_uds::handler_timeout;
use lastdb_node::share_invitation::{self, ShareContact};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[path = "share_cmds/members.rs"]
mod members;

pub(super) fn run(data_dir: Option<PathBuf>, action: ShareCommand) -> Result<(), String> {
    match action {
        ShareCommand::Accept { link, name } => {
            post_accept(data_dir, &AcceptDatabaseLinkRequest { link, name })
        }
        ShareCommand::Link { database } => mint_link(data_dir, &database),
        ShareCommand::Grant {
            database,
            member,
            role,
            days,
            period_seconds,
            json,
        } => members::grant(
            data_dir,
            &database,
            &member,
            &role,
            days,
            period_seconds,
            json,
        ),
        ShareCommand::Members { database, json } => members::members(data_dir, &database, json),
        ShareCommand::Remove {
            database,
            member,
            json,
        } => members::remove(data_dir, &database, &member, json),
        action => run_offline(data_dir, action),
    }
}

fn post_accept(data_dir: Option<PathBuf>, body: &AcceptDatabaseLinkRequest) -> Result<(), String> {
    let target = DatabaseTarget::open(data_dir, None)?;
    require_reachable(&target.socket)?;
    let reply = target
        .client()
        .timeout(Duration::from_secs(10))
        .call::<DatabasesAcceptRoute>(body)
        .map_err(|error| format!("database registration: {}", describe(&error)))?;
    print_json_line(&reply)?;
    eprintln!(
        "Note: 'lastdb cloud restore' recovers only your default personal database from your recovery phrase; keep this share link or ask the owner to re-invite you if you ever restore a new home."
    );
    Ok(())
}

fn mint_link(data_dir: Option<PathBuf>, database: &str) -> Result<(), String> {
    let target = DatabaseTarget::open(data_dir, Some(database))?;
    require_reachable(&target.socket)?;
    let selector = target
        .selector
        .clone()
        .ok_or("open read link needs a database")?;
    let reply = target
        .client()
        .timeout(handler_timeout())
        .param("database", selector)
        .get::<DatabaseShareLinkRoute>()
        .map_err(|error| format!("open read link: {}", describe(&error)))?;
    print_json_line(&reply)?;
    eprintln!(
        "Note: 'lastdb cloud restore' recovers the default personal database from your recovery phrase; record the database id ('--database <id>') to restore owned non-default databases, and recipients need a share link or re-invitation to rejoin after home loss."
    );
    Ok(())
}

fn run_offline(data_dir: Option<PathBuf>, action: ShareCommand) -> Result<(), String> {
    let data_dir = data_dir
        .map(lastdb_node::profile::paths::expand_tilde_path)
        .transpose()?;
    let Some(dir) = data_dir.filter(|dir| dir.is_absolute()) else {
        return Err("share requires an explicit absolute --data-dir identity home".into());
    };
    let identity_home = match dir.canonicalize() {
        Ok(path) => path,
        Err(_)
            if matches!(action, ShareCommand::Contact { .. })
                && crate::app_sandbox::active_or_disabled()
                && crate::app_databases::external_socket(&dir).is_some() =>
        {
            dir
        }
        Err(_) => return Err("share identity home must exist".into()),
    };
    match action {
        ShareCommand::Contact { out } => contact(&identity_home, &out),
        ShareCommand::VerifyContact {
            contact,
            recipient_key,
        } => {
            let verified = read_contact(&contact, recipient_key)?;
            print_json_line(&VerifiedContactJson {
                contact_code: verified.encode(),
                node_key: verified.identity_public_key().as_str().to_owned(),
            })
        }
        _ => unreachable!("online share commands are routed to the node"),
    }
}

fn read_contact(path: &Path, recipient_key: String) -> Result<ShareContact, String> {
    let bytes = read_file(path, 512)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "invalid share contact file")?;
    let contact = ShareContact::parse(text.trim()).map_err(|e| e.to_string())?;
    let expected = Digest::try_from(recipient_key).map_err(|_| "invalid recipient public key")?;
    if &expected != contact.identity_public_key() {
        return Err("contact does not match the trusted recipient".into());
    }
    Ok(contact)
}

fn contact(home: &Path, out: &Path) -> Result<(), String> {
    let external = crate::app_databases::external_socket(home);
    if crate::app_sandbox::active_or_disabled() {
        if let Some(socket) = external.as_deref() {
            return contact_via_socket(socket, out);
        }
    }
    match share_invitation::recipient(home) {
        Ok(recipient) => {
            let contact = recipient.contact();
            write_contact_out(
                out,
                contact.encode().as_bytes(),
                contact.identity_public_key().as_str(),
            )
        }
        Err(error) => match external.as_deref() {
            Some(socket) => contact_via_socket(socket, out),
            None => Err(error),
        },
    }
}

fn contact_via_socket(socket: &Path, out: &Path) -> Result<(), String> {
    let DatabasesReply::List(reply) = crate::app_databases::post_databases(
        socket,
        &DatabasesRequest::List(DatabasesListRequest::default()),
        handler_timeout(),
        "POST /v1/x/databases",
    )?
    else {
        return Err("the database list reply is not a list".into());
    };
    let contact = reply
        .contact
        .filter(|text| !text.is_empty())
        .ok_or_else(|| "daemon reply omitted share contact".to_owned())?;
    let recipient_public_key = reply
        .recipient_public_key
        .filter(|text| !text.is_empty())
        .ok_or_else(|| "daemon reply omitted recipient_public_key".to_owned())?;
    write_contact_out(out, contact.as_bytes(), &recipient_public_key)
}

fn write_contact_out(out: &Path, encoded: &[u8], recipient_public_key: &str) -> Result<(), String> {
    write_new_private_file(out, encoded, "share output")?;
    print_json_line(&ContactOutJson {
        contact: out,
        recipient_public_key,
    })
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>, String> {
    lastdb_node::profile::private_fs::read_file_limited(path, limit, false)
        .ok()
        .flatten()
        .ok_or_else(|| "cannot read share input file".into())
}

/// `lastdb share verify-contact` output.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VerifiedContactJson {
    contact_code: String,
    node_key: String,
}

/// `lastdb share contact` output.
#[derive(Serialize)]
struct ContactOutJson<'a> {
    contact: &'a Path,
    recipient_public_key: &'a str,
}

fn print_json_line<T: Serialize>(value: &T) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|e| e.to_string())?
    );
    Ok(())
}
