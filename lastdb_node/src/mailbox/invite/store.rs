//! Private local copies of an open invite. The directory is not a bucket listing.

use std::fs;
use std::path::{Path, PathBuf};

use encrypted_mailbox::{invite_request_address, InviteToken, ObjectAddress, Signed};
use zeroize::Zeroizing;

use crate::profile::private_fs;

use super::super::MailboxError;
use super::pending_upload::{owner_upload_path, request_presigned_path, request_upload_path};
use super::token::IssuedInvite;

pub(super) const OWNER_DIR: &str = "mailbox-invites";
pub(super) const REQUEST_DIR: &str = "mailbox-requests";
pub(super) const RESPONSE_DIR: &str = "mailbox-joins";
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

/// Store the owner's token after its voucher is registered.
pub fn save_owner(home: &Path, issued: &IssuedInvite) -> Result<(), MailboxError> {
    write_store_file(&owner_path(home, &issued.request), &issued.token)
}

/// Store the sealed request before the voucher is spent.
pub fn save_request(
    home: &Path,
    address: &ObjectAddress,
    bytes: &[u8],
) -> Result<(), MailboxError> {
    write_store_file(&request_path(home, address), bytes)
}

/// The sealed request this node persisted, if it has one.
pub fn load_request(home: &Path, address: &ObjectAddress) -> Result<Option<Vec<u8>>, MailboxError> {
    read_store_file(&request_path(home, address))
}

/// Store the sealed response after the joiner accepts it.
pub fn save_response(
    home: &Path,
    address: &ObjectAddress,
    bytes: &[u8],
) -> Result<(), MailboxError> {
    write_store_file(&response_path(home, address), bytes)
}

/// The sealed response this joiner already accepted, if it has one.
pub fn load_response(
    home: &Path,
    address: &ObjectAddress,
) -> Result<Option<Vec<u8>>, MailboxError> {
    read_store_file(&response_path(home, address))
}

/// Persist the owner's sealed join before uploading so a retry matches remote bytes.
pub fn save_owner_join(
    home: &Path,
    address: &ObjectAddress,
    bytes: &[u8],
) -> Result<(), MailboxError> {
    write_store_file(&owner_join_path(home, address), bytes)
}

/// Load the owner's persisted sealed join for `address`, if one was staged.
pub fn load_owner_join(
    home: &Path,
    address: &ObjectAddress,
) -> Result<Option<Vec<u8>>, MailboxError> {
    read_store_file(&owner_join_path(home, address))
}

/// Remember a grant so a later poll does not sign a second one.
pub fn save_grant(
    home: &Path,
    address: &ObjectAddress,
    entry_hash: &str,
    until_ms: u64,
) -> Result<(), MailboxError> {
    let text = format!("{entry_hash}\n{until_ms}\n");
    write_store_file(&grant_path(home, address), text.as_bytes())
}

/// The grant recorded for `address`, if the owner already signed one.
pub fn load_grant(
    home: &Path,
    address: &ObjectAddress,
) -> Result<Option<(String, u64)>, MailboxError> {
    let Some(bytes) = read_store_file(&grant_path(home, address))? else {
        return Ok(None);
    };
    parse_grant(&bytes)
}

/// Open invites that are not finished or dropped.
///
/// Unreadable, corrupt, or invalid entries and `.grant` sidecars are logged and
/// skipped so one damaged entry does not block healthy open invites.
pub fn list_open(home: &Path) -> Result<Vec<OpenInvite>, MailboxError> {
    let dir = home.join(OWNER_DIR);
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(MailboxError::Configuration("invite.store")),
    };
    ensure_private_dir(&dir)?;
    let mut open = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                tracing::warn!(
                    target: "lastdb_node::mailbox",
                    dir = %dir.display(),
                    %error,
                    "skipping unreadable mailbox-invites directory entry"
                );
                continue;
            }
        };
        if let Some(invite) = read_open(home, &entry.path()) {
            open.push(invite);
        }
    }
    Ok(open)
}

/// Stop watching `address` and remove its staged files and token file.
pub fn finish_owner(home: &Path, address: &ObjectAddress) -> Result<(), MailboxError> {
    let _ = remove_store_file(&grant_path(home, address));
    let _ = remove_store_file(&owner_join_path(home, address));
    let _ = remove_store_file(&owner_upload_path(home, address));
    remove_store_file(&owner_path(home, address))
}

/// Remove a joiner's staged request, presigned upload URL, and presign marker.
pub fn finish_request(home: &Path, address: &ObjectAddress) -> Result<(), MailboxError> {
    let _ = remove_store_file(&request_upload_path(home, address));
    let _ = remove_store_file(&request_presigned_path(home, address));
    remove_store_file(&request_path(home, address))
}

fn read_open(home: &Path, path: &Path) -> Option<OpenInvite> {
    let name = path.file_name().and_then(|name| name.to_str())?;
    if name.contains('.') {
        return None;
    }
    let Ok(address) = ObjectAddress::parse(name) else {
        tracing::warn!(
            target: "lastdb_node::mailbox",
            path = %path.display(),
            "skipping unexpected entry in mailbox-invites"
        );
        return None;
    };
    let bytes = match read_store_file(path) {
        Ok(Some(bytes)) => Zeroizing::new(bytes),
        Ok(None) => return None,
        Err(error) => {
            tracing::warn!(
                target: "lastdb_node::mailbox",
                path = %path.display(),
                %error,
                "skipping unreadable open invite"
            );
            return None;
        }
    };
    let Ok(token) = serde_json::from_slice::<Signed<InviteToken>>(&bytes) else {
        tracing::warn!(
            target: "lastdb_node::mailbox",
            path = %path.display(),
            "skipping open invite with corrupt JSON"
        );
        return None;
    };
    if token.verify().is_err()
        || invite_request_address(token.body.invite_secret.as_bytes()) != address
    {
        tracing::warn!(
            target: "lastdb_node::mailbox",
            path = %path.display(),
            "skipping open invite that failed signature or address verification"
        );
        return None;
    }
    let grant = match load_grant(home, &address) {
        Ok(grant) => grant,
        Err(error) => {
            let sidecar = grant_path(home, &address);
            tracing::warn!(
                target: "lastdb_node::mailbox",
                path = %sidecar.display(),
                %error,
                "skipping open invite with unreadable or corrupt grant sidecar"
            );
            return None;
        }
    };
    Some(OpenInvite {
        grant,
        address,
        token,
    })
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

/// Create the mailbox directories when a home does not have them yet.
///
/// Homes created before mailbox, and homes whose directories were removed,
/// get `mailbox-invites`, `mailbox-requests`, and `mailbox-joins` at mode
/// `0o700`. A directory that already exists is kept. One whose mode includes
/// group or other bits is tightened to `0o700`. Calling this again is a no-op
/// when the directories are already private. It does not read cloud state.
pub fn prepare_home_dirs(home: &Path) -> Result<(), MailboxError> {
    ensure_private_dir(&home.join(OWNER_DIR))?;
    ensure_private_dir(&home.join(REQUEST_DIR))?;
    ensure_private_dir(&home.join(RESPONSE_DIR))
}

fn ensure_private_dir(dir: &Path) -> Result<(), MailboxError> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(MailboxError::Configuration("invite.store"));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                if meta.permissions().mode() & 0o077 != 0 {
                    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
                        .map_err(|_| MailboxError::Configuration("invite.store"))?;
                }
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => create_private_dir(dir),
        Err(_) => Err(MailboxError::Configuration("invite.store")),
    }
}

fn create_private_dir(dir: &Path) -> Result<(), MailboxError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        match builder.create(dir) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => ensure_private_dir(dir),
            Err(_) => Err(MailboxError::Configuration("invite.store")),
        }
    }
    #[cfg(not(unix))]
    {
        fs::create_dir(dir).map_err(|_| MailboxError::Configuration("invite.store"))
    }
}

pub(super) fn write_store_file(path: &Path, bytes: &[u8]) -> Result<(), MailboxError> {
    if bytes.is_empty() || bytes.len() > LIMIT {
        return Err(MailboxError::Contract("invite"));
    }
    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .ok_or(MailboxError::Configuration("invite.store"))?;
    ensure_private_dir(parent)?;
    private_fs::write_private(path, bytes).map_err(|_| MailboxError::Configuration("invite.store"))
}

pub(super) fn read_store_file(path: &Path) -> Result<Option<Vec<u8>>, MailboxError> {
    private_fs::read_limited(path, LIMIT).map_err(|_| MailboxError::Configuration("invite.store"))
}

pub(super) fn remove_store_file(path: &Path) -> Result<(), MailboxError> {
    private_fs::remove_private(path).map_err(|_| MailboxError::Configuration("invite.store"))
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

fn owner_join_path(home: &Path, address: &ObjectAddress) -> PathBuf {
    home.join(OWNER_DIR).join(format!("{}.join", address.hex()))
}
