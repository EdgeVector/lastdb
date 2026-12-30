//! Publish owner-signed GrantRegistration evidence to the frame relay.
//! The service indexes plaintext grant fields without decrypting sealed frames.

use std::path::{Path, PathBuf};

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cloud_log_storage::{
    directory::AnnouncementKind, seal_object, sign_metadata, GrantRegistration, GrantRole,
};
use mutation_log::{GrantBody, Grantee, Role, SignedEntry};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::outbox::{persist_new, sync_parent};
use super::{paths, DirectWriter};
use crate::host::Host;

const JOURNAL_LIMIT: u64 = 64 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    database_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prefix: Option<String>,
    registration: GrantRegistration,
    sealed: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    frame: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GrantProof {
    grant_id: String,
    frame: String,
}

/// Stage and publish one owner grant after it is committed to the local spool.
///
/// # Errors
/// Refuses a foreign database, malformed registration, or unsettled write.
pub(in crate::log_sync) async fn after_grant(
    host: &Host,
    database_id: &str,
    body: &GrantBody,
    entry_id: &str,
    frame: &[u8],
) -> Result<(), String> {
    if !host.direct_r2 {
        return Ok(());
    }
    let journal = stage(host, database_id, body, entry_id, frame)?;
    settle(host, &journal).await
}

/// Announce the grant `entry` in place of `old`, the id it had before it was signed again. The
/// next turn publishes it.
///
/// # Errors
/// Refuses a malformed registration, or a journal that cannot be written.
pub(in crate::log_sync) fn replace(
    host: &Host,
    database_id: &str,
    body: &GrantBody,
    entry: &SignedEntry,
    old: &str,
) -> Result<(), String> {
    stage(host, database_id, body, &entry.id().to_hex(), entry.frame())?;
    let personal = host.owned.default_id();
    remove(&journal_path(&host.home, database_id, personal, old))
}

/// Keep the registration of one grant in its journal. One that is there already stays.
fn stage(
    host: &Host,
    database_id: &str,
    body: &GrantBody,
    entry_id: &str,
    frame: &[u8],
) -> Result<PathBuf, String> {
    let registration = registration(body, entry_id)?;
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let signer = SigningKey::from_bytes(&seed);
    let locator = cloud_log_storage::owner_locator(&seed);
    let key = crate::host::owned::content_encryption_key(&seed, database_id)?;
    let cursor_file = paths::journals(&host.home, database_id, host.owned.default_id()).cursor_file;
    let prefix = super::OwnerProgress::load(&cursor_file)
        .ok()
        .and_then(|progress| progress.prefix);
    let sealed = seal_grant(
        &signer,
        &key,
        &locator,
        database_id,
        prefix.as_deref(),
        &registration.grant_id,
        frame,
    )?;
    let journal = journal_path(&host.home, database_id, host.owned.default_id(), entry_id);
    let pending = Pending {
        database_id: database_id.to_owned(),
        prefix,
        registration: registration.clone(),
        sealed: STANDARD.encode(&sealed),
        frame: Some(STANDARD.encode(frame)),
    };
    persist_new(&journal, entry_id, &pending)?;
    Ok(journal)
}

/// Replay any interrupted grant announcements for one database.
pub(super) async fn settle_pending(
    host: &Host,
    database_id: &str,
    writer: &DirectWriter,
) -> Result<(), super::AdmissionError> {
    let dir = journal_dir(&host.home, database_id, host.owned.default_id());
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        settle_with(host, writer, &path).await?;
    }
    Ok(())
}

async fn settle(host: &Host, journal: &Path) -> Result<(), String> {
    let relay = crate::cloud::load_verified_cloud_credentials(&host.home)?
        .ok_or("Direct Sync grant publish needs an enrolled cloud connection")?
        .api_url;
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let mut writer = DirectWriter::new(relay, SigningKey::from_bytes(&seed))?;
    if let Ok(Some(raw)) = crate::offline_home::read_private_named(
        journal,
        JOURNAL_LIMIT,
        "cannot verify private direct R2 grant journal",
        "oversized direct R2 grant journal",
    ) {
        if let Ok(pending) = serde_json::from_slice::<Pending>(&raw) {
            writer.set_prefix(pending.prefix);
        }
    }
    settle_with(host, &writer, journal)
        .await
        .map_err(String::from)
}

async fn settle_with(
    host: &Host,
    writer: &DirectWriter,
    journal: &Path,
) -> Result<(), super::AdmissionError> {
    let Some(raw) = crate::offline_home::read_private_named(
        journal,
        JOURNAL_LIMIT,
        "cannot verify private direct R2 grant journal",
        "oversized direct R2 grant journal",
    )?
    else {
        return Ok(());
    };
    let pending: Pending =
        serde_json::from_slice(&raw).map_err(|_| "invalid direct R2 grant journal")?;
    if cloud_log_storage::owner_locator(&host.keypair.secret_key_bytes()) != writer.owner_locator()
    {
        return Err("direct R2 grant journal belongs to another owner".into());
    }
    pending.registration.validate()?;
    let sealed = if writer.prefix() == pending.prefix.as_deref() {
        STANDARD
            .decode(&pending.sealed)
            .map_err(|_| "invalid direct R2 grant evidence")?
    } else {
        let Some(frame_b64) = pending.frame.as_deref() else {
            return Err("direct R2 grant journal belongs to a retired prefix".into());
        };
        let frame = STANDARD
            .decode(frame_b64)
            .map_err(|_| "invalid direct R2 grant frame")?;
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let signer = SigningKey::from_bytes(&seed);
        let key = crate::host::owned::content_encryption_key(&seed, &pending.database_id)?;
        seal_grant(
            &signer,
            &key,
            writer.owner_locator(),
            &pending.database_id,
            writer.prefix(),
            &pending.registration.grant_id,
            &frame,
        )?
    };
    let kind = AnnouncementKind::Grant {
        grant_id: pending.registration.grant_id.clone(),
        grantee: pending.registration.grantee.clone(),
        role: pending.registration.role,
        until_ms: pending.registration.until_ms,
    };
    writer
        .publish_fact_with_grant(
            &pending.database_id,
            kind,
            &sealed,
            Some(pending.registration.clone()),
        )
        .await?;
    remove(journal).map_err(super::AdmissionError::from)
}

fn registration(body: &GrantBody, entry_id: &str) -> Result<GrantRegistration, String> {
    let registration = GrantRegistration {
        grant_id: entry_id.to_owned(),
        grantee: match body.grantee {
            Grantee::Any => "any".into(),
            Grantee::Member(key) => key.to_hex(),
        },
        role: match body.role {
            Role::Read => GrantRole::Read,
            Role::Submit => GrantRole::Submit,
            Role::Write => GrantRole::Write,
        },
        until_ms: body.until_ms,
    };
    registration.validate()?;
    Ok(registration)
}

fn seal_grant(
    signer: &SigningKey,
    key: &[u8; 32],
    locator: &str,
    database: &str,
    prefix: Option<&str>,
    grant_id: &str,
    frame: &[u8],
) -> Result<Vec<u8>, String> {
    let path = paths::grants_key(locator, database, prefix)?;
    let proof = GrantProof {
        grant_id: grant_id.to_owned(),
        frame: STANDARD.encode(frame),
    };
    let signed =
        sign_metadata(&path, signer, &proof).map_err(|_| "cannot sign direct R2 grant evidence")?;
    seal_object(&path, key, &signed, rand::random())
        .map_err(|_| "cannot seal direct R2 grant evidence".into())
}

fn journal_dir(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    if database_id == personal {
        home.join("direct-r2-grants")
    } else {
        home.join("direct-r2").join(database_id).join("grants")
    }
}

fn journal_path(home: &Path, database_id: &str, personal: &str, grant_id: &str) -> PathBuf {
    let _ = paths::ensure_dir(home, database_id, personal);
    let dir = journal_dir(home, database_id, personal);
    let _ = std::fs::create_dir_all(&dir);
    dir.join(format!("{grant_id}.json"))
}

fn remove(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        // The grant request and the sync loop can settle the same journal.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("cannot retire settled direct R2 grant journal".into()),
    }
    sync_parent(path).map_err(|_| "cannot sync direct R2 grant journal directory".into())
}
