//! The contact file: export this node's public contact, or check one against a trusted key.
//!
//! Access to a shared database is the signed grant chain, and an app (People) mints and
//! accepts database links through `POST /v1/x/databases`. This CLI has no link command.

use super::{write_new_private_file, ShareCommand};
use cloud_backup_protocol::Digest;
use lastdb_api::cli::node::{ShareContactJson, ShareVerifiedContactJson};
use lastdb_api::{DatabasesListRequest, DatabasesReply, DatabasesRequest};
use lastdb_node::lastdb_uds::handler_timeout;
use lastdb_node::share_invitation::{self, ShareContact};
use serde::Serialize;
use std::path::{Path, PathBuf};

pub(super) fn run(data_dir: Option<PathBuf>, action: ShareCommand) -> Result<(), String> {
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
            print_json_line(&ShareVerifiedContactJson {
                contact_code: verified.encode(),
                node_key: verified.identity_public_key().as_str().to_owned(),
            })
        }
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
    print_json_line(&ShareContactJson {
        contact: out.display().to_string(),
        recipient_public_key: recipient_public_key.to_owned(),
    })
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>, String> {
    lastdb_node::profile::private_fs::read_file_limited(path, limit, false)
        .ok()
        .flatten()
        .ok_or_else(|| "cannot read share input file".into())
}

fn print_json_line<T: Serialize>(value: &T) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|e| e.to_string())?
    );
    Ok(())
}
