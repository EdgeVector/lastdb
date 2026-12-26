//! Canonical plaintext for one accepted logical write.

pub(super) use super::payload::{AcceptedBody as Body, FileSection, InlineSection};
use crate::schema::types::{Mutation, MutationType};
use crate::storage::error::{StorageError, StorageResult};
use lastdb_model::hex::hex_lower;
use lastdb_model::record_value::{FileMarker, InlineFile};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::BTreeMap;

const BODY_MAX: usize = 1024 * 1024;

pub(super) fn mutation_id_ok(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

pub(super) fn schema_id(name: &str, tag: &str, authored_at_ms: u64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(name.as_bytes());
    hasher.update([0]);
    hasher.update(tag.as_bytes());
    hasher.update([0]);
    hasher.update(authored_at_ms.to_be_bytes());
    format!("s{}", &hex_lower(hasher.finalize())[..40])
}

/// The mutation id of an entry that is not a record or schema write: a hash of
/// its kind and its order value. Every entry of the stream has a higher order
/// value than the one before it, so the id is new.
pub(super) fn entry_id(kind: &str, order: u64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"entry");
    hasher.update([0]);
    hasher.update(kind.as_bytes());
    hasher.update([0]);
    hasher.update(order.to_be_bytes());
    format!("e{}", &hex_lower(hasher.finalize())[..40])
}

pub(super) fn action_name(kind: MutationType) -> &'static str {
    match kind {
        MutationType::Create => "create",
        MutationType::Replace => "replace",
        MutationType::Delete => "delete",
        MutationType::Purge => "purge",
    }
}

/// Body kind for a record write. When both an external file and an inline file
/// are present, the kind is still `"file"` so file transport dominates.
pub(super) fn kind_name(file: bool, inline: bool) -> &'static str {
    use disk_format::dto_store::accepted_kind;
    if file {
        accepted_kind::FILE
    } else if inline {
        accepted_kind::INLINE
    } else {
        accepted_kind::RECORD
    }
}

pub(super) struct RecordParts<'a> {
    pub kind: &'a str,
    pub action: &'a str,
    pub fields: BTreeMap<String, Value>,
    pub file: Option<FileSection<'a>>,
    pub inline_file: Option<InlineSection<'a>>,
    pub definition_id: Option<&'a str>,
}

/// The canonical bytes of a body. The author seals and signs these bytes.
pub(super) fn plain(body: &Body<'_>) -> StorageResult<Vec<u8>> {
    // RFC 8785 bytes. The author seals and signs exactly these.
    let plain = json_canon::to_vec(body)
        .map_err(|_| StorageError::SerializationError("accepted body is not canonical".into()))?;
    if plain.len() > BODY_MAX {
        return Err(StorageError::MutationLimit {
            detail: "accepted body exceeds 1 MiB".into(),
        });
    }
    if !mutation_id_ok(body.mutation_id.as_ref()) {
        return Err(StorageError::InvalidOperation(
            "accepted mutation id is not a durable name".into(),
        ));
    }
    Ok(plain)
}

pub(super) fn file_section<'a>(
    marker: Option<&'a FileMarker>,
    sealed: Option<&'a str>,
    cleared: bool,
) -> FileSection<'a> {
    FileSection {
        missing: marker.is_some_and(|m| m.missing),
        missing_at: None,
        content_sha256: marker.map(|marker| Cow::Borrowed(marker.sha256.as_str())),
        sealed_sha256: sealed.map(Cow::Borrowed),
        size: marker.map(|marker| marker.size_bytes),
        name: marker
            .and_then(|marker| marker.name.as_deref())
            .map(Cow::Borrowed),
        media_type: marker
            .and_then(|marker| marker.media_type.as_deref())
            .map(Cow::Borrowed),
        chunks: None,
        transfer_blobs: None,
        transfer_bytes: None,
        manifest_bytes: None,
        cleared,
    }
}

pub(super) fn inline_put(file: &InlineFile) -> StorageResult<InlineSection<'_>> {
    if !file.is_well_formed() {
        return Err(StorageError::InvalidOperation(
            "accepted inline file does not match its marker".into(),
        ));
    }
    lastdb_model::record_value::inline_file_bytes(file).map_err(|_| {
        StorageError::InvalidOperation("accepted inline file does not match its marker".into())
    })?;
    Ok(InlineSection {
        cleared: false,
        marker: Some(Cow::Borrowed(&file.marker)),
        data: Some(Cow::Borrowed(file.data.as_str())),
    })
}

pub(super) fn inline_clear() -> InlineSection<'static> {
    InlineSection {
        cleared: true,
        marker: None,
        data: None,
    }
}

/// Canonical plaintext for a committed record, including both attachment slots.
pub fn record_plain(
    mutation: &Mutation,
    marker: Option<&FileMarker>,
    sealed_digest: Option<&str>,
    cleared: bool,
) -> StorageResult<Vec<u8>> {
    let inline_file = super::capture::inline_section(mutation)?;
    let parts = RecordParts {
        kind: kind_name(marker.is_some_and(|m| !m.missing), inline_file.is_some()),
        action: action_name(mutation.mutation_type),
        fields: mutation
            .record_fields
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
        file: (marker.is_some() || cleared).then(|| file_section(marker, sealed_digest, cleared)),
        inline_file,
        definition_id: mutation.definition_id.as_deref(),
    };
    let mut body = record_body(mutation, &parts);
    push_file_crit(&mut body, mutation);
    plain(&body)
}

/// Canonical plaintext for a chunked linked file: whole-file marker plus transfer digests.
pub fn record_plain_chunked(
    mutation: &Mutation,
    marker: Option<&FileMarker>,
    chunks: &lastdb_model::record_value::FileChunks,
    transfer_blobs: &[String],
    transfer_bytes: &[u64],
    manifest_bytes: u64,
) -> StorageResult<Vec<u8>> {
    let marker = marker.ok_or_else(|| {
        StorageError::InvalidOperation("a chunked file write needs its marker".into())
    })?;
    if !chunks.is_well_formed(marker.size_bytes)
        || transfer_blobs.len() != chunks.chunks.len()
        || transfer_bytes.len() != chunks.chunks.len()
        || manifest_bytes == 0
    {
        return Err(StorageError::InvalidOperation(
            "chunked file transfer digests are inconsistent".into(),
        ));
    }
    let inline_file = super::capture::inline_section(mutation)?;
    let parts = RecordParts {
        kind: kind_name(true, inline_file.is_some()),
        action: action_name(mutation.mutation_type),
        fields: mutation
            .record_fields
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
        file: Some(FileSection {
            missing: false,
            missing_at: None,
            content_sha256: Some(Cow::Borrowed(marker.sha256.as_str())),
            sealed_sha256: None,
            size: Some(marker.size_bytes),
            name: marker.name.as_deref().map(Cow::Borrowed),
            media_type: marker.media_type.as_deref().map(Cow::Borrowed),
            chunks: Some(Cow::Borrowed(chunks)),
            transfer_blobs: Some(Cow::Owned(transfer_blobs.to_vec())),
            transfer_bytes: Some(Cow::Owned(transfer_bytes.to_vec())),
            manifest_bytes: Some(manifest_bytes),
            cleared: false,
        }),
        inline_file,
        definition_id: mutation.definition_id.as_deref(),
    };
    let mut body = record_body(mutation, &parts);
    body.crit.push(Cow::Borrowed("file.chunks"));
    push_file_crit(&mut body, mutation);
    plain(&body)
}

fn push_file_crit(body: &mut Body<'_>, mutation: &Mutation) {
    if let Some(file) = body
        .file
        .as_mut()
        .filter(|section| section.missing || mutation.missing_notice)
    {
        file.missing_at.clone_from(&mutation.missing_at);
        let critical = if file.missing {
            "file.missing"
        } else {
            body.fields = Some(Cow::Owned(BTreeMap::new()));
            "file.repaired"
        };
        body.crit.push(Cow::Borrowed(critical));
    }
}

/// Canonical plaintext for a signed schema declaration.
pub fn schema_plain(id: &str, name: &str, definition: &Value) -> StorageResult<Vec<u8>> {
    plain(&schema_body(id, name, "put", Some(definition)))
}

pub(super) fn record_body<'a>(mutation: &'a Mutation, parts: &'a RecordParts<'a>) -> Body<'a> {
    Body {
        version: disk_format::versions::ACCEPTED_BODY_VERSION,
        mutation_id: Cow::Borrowed(mutation.uuid.as_str()),
        kind: Cow::Borrowed(parts.kind),
        schema: Cow::Borrowed(mutation.schema_name.as_str()),
        crit: Vec::new(),
        action: Cow::Borrowed(parts.action),
        key: Some(Cow::Borrowed(&mutation.key_value)),
        fields: Some(Cow::Borrowed(&parts.fields)),
        file: parts.file.clone(),
        inline_file: parts.inline_file.clone(),
        definition_id: parts.definition_id.map(Cow::Borrowed),
        definition: None,
    }
}

pub(super) fn schema_body<'a>(
    mutation_id: &'a str,
    name: &'a str,
    action: &'a str,
    definition: Option<&'a Value>,
) -> Body<'a> {
    Body {
        version: disk_format::versions::ACCEPTED_BODY_VERSION,
        mutation_id: Cow::Borrowed(mutation_id),
        kind: Cow::Borrowed(disk_format::dto_store::accepted_kind::SCHEMA),
        schema: Cow::Borrowed(name),
        crit: Vec::new(),
        action: Cow::Borrowed(action),
        key: None,
        fields: None,
        file: None,
        inline_file: None,
        definition_id: None,
        definition: definition.cloned(),
    }
}
