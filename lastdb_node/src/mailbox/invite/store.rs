//! Private local copies of an open invite. The directory is not a bucket listing.

use std::fs;
use std::path::{Path, PathBuf};

use encrypted_mailbox::{InviteToken, ObjectAddress, Signed};

use super::super::MailboxError;
use super::token::IssuedInvite;

const OWNER_DIR: &str = "mailbox-invites";
const REQUEST_DIR: &str = "mailbox-requests";
const RESPONSE_DIR: &str = "mailbox-joins";
const LIMIT: usize = 64 * 1024;

/// One invite the owner is still watching.
pub struct OpenInvite {
    /// Request address, which names the file.
    pub address: ObjectAddress,
    /// Verified token.
    pub token: Signed<InviteToken>,
    /// Grant entry hash and `until_ms`, once the signed log has the grant.
    pub grant: Option<(String, u64)>,
}

/// Store the owner's token before the redeem command is printed.
pub fn save_owner(home: &Path, issued: &IssuedInvite) -> Result<(), MailboxError> {
    write_file(&owner_path(home, &issued.request), &issued.token)
}

/// Store the sealed request before the voucher is spent.
pub fn save_request(
    home: &Path,
    address: &ObjectAddress,
    bytes: &[u8],
) -> Result<(), MailboxError> {
    write_file(&request_path(home, address), bytes)
}

/// The sealed request this node persisted, if it has one.
pub fn load_request(home: &Path, address: &ObjectAddress) -> Result<Option<Vec<u8>>, MailboxError> {
    read_file(&request_path(home, address))
}

/// Store the sealed response after the joiner accepts it.
pub fn save_response(
    home: &Path,
    address: &ObjectAddress,
    bytes: &[u8],
) -> Result<(), MailboxError> {
    write_file(&response_path(home, address), bytes)
}

/// Remember a grant so a later poll does not sign a second one.
pub fn save_grant(
    home: &Path,
    address: &ObjectAddress,
    entry_hash: &str,
    until_ms: u64,
) -> Result<(), MailboxError> {
    let text = format!("{entry_hash}\n{until_ms}\n");
    write_file(&grant_path(home, address), text.as_bytes())
}

/// The grant recorded for `address`, if the owner already signed one.
pub fn load_grant(
    home: &Path,
    address: &ObjectAddress,
) -> Result<Option<(String, u64)>, MailboxError> {
    let Some(bytes) = read_file(&grant_path(home, address))? else {
        return Ok(None);
    };
    parse_grant(&bytes)
}

/// Open invites that are not finished or dropped.
pub fn list_open(home: &Path) -> Result<Vec<OpenInvite>, MailboxError> {
    let dir = home.join(OWNER_DIR);
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(MailboxError::Configuration("invite.store")),
    };
    let mut open = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else {
            continue;
        };
        let Some(invite) = read_open(home, &entry.path())? else {
            continue;
        };
        open.push(invite);
    }
    Ok(open)
}

/// Stop watching `address` and remove the token file.
pub fn finish_owner(home: &Path, address: &ObjectAddress) -> Result<(), MailboxError> {
    let _ = fs::remove_file(grant_path(home, address));
    match fs::remove_file(owner_path(home, address)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(MailboxError::Configuration("invite.store")),
    }
}

fn read_open(home: &Path, path: &Path) -> Result<Option<OpenInvite>, MailboxError> {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return Ok(None);
    };
    if name.contains('.') {
        return Ok(None);
    }
    let Ok(address) = ObjectAddress::parse(name) else {
        return Ok(None);
    };
    let Some(bytes) = read_file(path)? else {
        return Ok(None);
    };
    let Ok(token) = serde_json::from_slice::<Signed<InviteToken>>(&bytes) else {
        let _ = finish_owner(home, &address);
        return Ok(None);
    };
    if token.verify().is_err() {
        let _ = finish_owner(home, &address);
        return Ok(None);
    }
    Ok(Some(OpenInvite {
        grant: load_grant(home, &address)?,
        address,
        token,
    }))
}

fn parse_grant(bytes: &[u8]) -> Result<Option<(String, u64)>, MailboxError> {
    let text = std::str::from_utf8(bytes).map_err(|_| MailboxError::Contract("invite.join"))?;
    let mut lines = text.lines();
    let hash = lines
        .next()
        .filter(|line| line.len() == 64)
        .ok_or(MailboxError::Contract("invite.join"))?;
    let until = lines
        .next()
        .and_then(|line| line.parse().ok())
        .ok_or(MailboxError::Contract("invite.join"))?;
    Ok(Some((hash.to_owned(), until)))
}

fn write_file(path: &Path, bytes: &[u8]) -> Result<(), MailboxError> {
    if bytes.is_empty() || bytes.len() > LIMIT {
        return Err(MailboxError::Contract("invite"));
    }
    crate::profile::private_fs::write_private(path, bytes)
        .map_err(|_| MailboxError::Configuration("invite.store"))
}

fn read_file(path: &Path) -> Result<Option<Vec<u8>>, MailboxError> {
    crate::profile::private_fs::read_limited(path, LIMIT)
        .map_err(|_| MailboxError::Configuration("invite.store"))
}

fn owner_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(OWNER_DIR).join(address.hex())
}

fn request_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(REQUEST_DIR).join(address.hex())
}

fn response_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(RESPONSE_DIR).join(address.hex())
}

fn grant_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(OWNER_DIR)
        .join(format!("{}.grant", address.hex()))
}
