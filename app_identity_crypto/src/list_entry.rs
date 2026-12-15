//! Sign app release statements, and verify and read the entries of a signed app list.

use crate::{list_compat::validate_entry_fields, verify_labeled, SigningKey};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_cloud_api::decode::Readable;
use lastdb_cloud_api::registry::{
    AppReleaseStatement, PublishAppRequest, ReleaseListEntry, VerifiedListEntry as ListEntry,
    APP_RELEASE_KIND,
};

/// Largest app release statement a reader decodes (64 KiB).
pub const MAX_RELEASE_STATEMENT_BYTES: usize = 65_536;

/// Build the statement of one app release; `kind` is [`APP_RELEASE_KIND`].
#[must_use]
pub fn release_statement(fields: AppReleaseStatement) -> AppReleaseStatement {
    AppReleaseStatement {
        kind: APP_RELEASE_KIND.to_owned(),
        ..fields
    }
}

/// Sign an app release statement and build the publish request that carries its exact bytes.
/// `publisher_key` is the root key; `signing_key` is the root key or the delegate key the
/// statement's `publisher_delegation` names. Returns the request and the signed bytes.
pub fn sign_release(
    statement: &AppReleaseStatement,
    publisher_key: &str,
    signing_key: &SigningKey,
) -> Result<(PublishAppRequest, Vec<u8>), String> {
    if statement.kind != APP_RELEASE_KIND {
        return Err(format!("a release statement has kind {APP_RELEASE_KIND}"));
    }
    let value = serde_json::to_value(statement).map_err(|e| e.to_string())?;
    let bytes = crate::canonicalize(&value).map_err(|e| e.to_string())?;
    let sig = crate::sign_labeled(signing_key, APP_RELEASE_KIND, &bytes);
    Ok((
        PublishAppRequest {
            statement: BASE64.encode(&bytes),
            publisher_key: publisher_key.to_owned(),
            publisher_sig: sig,
        },
        bytes,
    ))
}

/// Verify one entry over its exact statement bytes, then read the statement.
fn read_entry(wire: &ReleaseListEntry) -> Result<ListEntry, String> {
    let bytes = BASE64
        .decode(&wire.statement)
        .map_err(|_| "release statement is not base64".to_owned())?;
    if bytes.len() > MAX_RELEASE_STATEMENT_BYTES {
        return Err("release statement exceeds 64 KiB".into());
    }
    let statement: AppReleaseStatement = serde_json::from_slice(&bytes)
        .map_err(|e| format!("release statement does not parse: {e}"))?;
    if statement.kind != APP_RELEASE_KIND {
        return Err(format!("release statement kind is '{}'", statement.kind));
    }
    let key = match &statement.publisher_delegation {
        Some(delegation) => {
            crate::verify_delegation(&wire.publisher_key, delegation, Some(&statement.app_id))
                .map_err(|e| format!("invalid publisher delegation: {e}"))?
        }
        None => crate::verifying_key_from_base64(&wire.publisher_key)
            .map_err(|e| format!("invalid publisher key: {e}"))?,
    };
    verify_labeled(&key, &wire.publisher_sig, APP_RELEASE_KIND, &bytes)?;
    let AppReleaseStatement {
        kind: _,
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        audience,
        access,
        dependencies,
        indexers,
        indexer,
        description,
        publisher_delegation,
        ..
    } = statement;
    Ok(ListEntry {
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        publisher_account: wire.publisher_account.clone(),
        publisher_key: wire.publisher_key.clone(),
        publisher_sig: wire.publisher_sig.clone(),
        publisher_delegation,
        status: wire.status.clone(),
        published_at: wire.published_at.clone(),
        audience,
        access,
        dependencies,
        indexers,
        indexer,
        description,
    })
}

pub(crate) fn read_entries(
    wire: Vec<Readable<ReleaseListEntry>>,
    channel: &str,
    api_version: u32,
    skipped: &mut usize,
) -> Vec<ListEntry> {
    let mut out = Vec::with_capacity(wire.len());
    for row in wire {
        let row = row
            .into_read()
            .ok_or_else(|| "list entry does not parse".to_owned());
        match row.and_then(|row| read_entry(&row)).and_then(|entry| {
            validate_entry_fields(&entry, channel, api_version)?;
            Ok(entry)
        }) {
            Ok(entry) => out.push(entry),
            Err(_) => *skipped += 1,
        }
    }
    out
}
