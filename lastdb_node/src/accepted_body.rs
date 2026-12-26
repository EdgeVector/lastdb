//! The accepted body inside a sealed entry, and the change it describes.
//!
//! Each commit is recorded in its sealed entry as one canonical JSON body: a
//! record write with its file and/or inline file, or a
//! schema put or drop. A receiving device opens the envelope and reads that
//! body here.

use disk_format::dto_store::accepted_kind;
use disk_format::dto_store::accepted_member;
use disk_format::versions::ACCEPTED_BODY_VERSION;
use fold_db::record_replacement::RecordTarget;
use fold_db::record_value::{FileChunks, FileMarker, InlineFile, InlineWrite};
use fold_db::schema::types::{CasExpectation, Mutation, MutationType, Schema};
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue};

type AcceptedBody = fold_db::storage::disk_backup::accepted::AcceptedBody<'static>;

/// What one body changes.
pub(crate) enum Change {
    Schema(Box<SchemaChange>),
    Record(Box<RecordChange>),
}

pub(crate) struct SchemaChange {
    pub(crate) name: String,
    /// The definition of a put, or `None` for a drop.
    pub(crate) definition: Option<Schema>,
}

#[derive(Clone)]
pub(crate) struct RecordChange {
    pub(crate) mutation: Mutation,
    pub(crate) file: RecordFile,
    pub(crate) inline: Option<InlineWrite>,
    /// Present when the sealed body transfers a chunked file.
    pub(crate) chunks: Option<FileChunks>,
    /// Digests of sealed transfer chunk blobs, matching `chunks` order.
    pub(crate) transfer_blobs: Option<Vec<String>>,
    /// Sealed lengths of `transfer_blobs`.
    pub(crate) transfer_bytes: Option<Vec<u64>>,
    /// Sealed length of the transfer manifest (`DataBody.file`).
    pub(crate) manifest_bytes: Option<u64>,
}

/// What a record write does to the external file.
#[derive(Clone)]
pub(crate) enum RecordFile {
    /// The write does not touch the file.
    Keep,
    /// The write removes the file.
    Clear,
    /// The write sets a file. The bytes travel as a sealed blob.
    Put(FileMarker),
    /// Owner notice about an exact file version. It carries no payload.
    Missing(FileMarker),
}

const BAD: &str = "a sealed entry holds a body that is not an accepted write";

fn mutation_id_ok(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// The members of a body read before the rest: they say whether this build can read it.
#[derive(Deserialize)]
struct Head {
    #[serde(default)]
    version: u16,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    crit: Vec<String>,
}

/// What this build does not understand of a body, read from `version`, `kind` and `crit`
/// before any other member: a newer body version, a content kind, or a critical member. Such a
/// body is not damage: a newer LastDB wrote it, and the stream that holds it waits for a build
/// that reads it. A body that is not JSON, or whose first members are malformed, is not named
/// here: [`parse`] refuses it as damage.
pub(crate) fn not_understood(bytes: &[u8]) -> Option<String> {
    let head: Head = serde_json::from_slice(bytes).ok()?;
    if head.version > ACCEPTED_BODY_VERSION {
        return Some(format!("sealed body version {}", head.version));
    }
    if !head.kind.is_empty() && !accepted_kind::known(&head.kind) {
        return Some(format!("content kind {}", head.kind));
    }
    head.crit
        .into_iter()
        .find(|member| !accepted_member::known(member))
        .map(|member| format!("critical member {member}"))
}

const BODY_MEMBERS: &[&str] = &[
    "version",
    "mutation_id",
    "kind",
    "crit",
    "schema",
    "action",
    "key",
    "fields",
    "file",
    "inline_file",
    "definition_id",
    "definition",
];
const FILE_MEMBERS: &[&str] = &[
    "missing",
    "missing_at",
    "content_sha256",
    "sealed_sha256",
    "size",
    "name",
    "media_type",
    "cleared",
];
const INLINE_MEMBERS: &[&str] = &["cleared", "marker", "data"];

fn has_unknown(object: &Map<String, JsonValue>, known: &[&str]) -> bool {
    object.keys().any(|name| !known.contains(&name.as_str()))
}

/// True when a body has an additive member this build reads past. The caller retains the
/// exact signed frame so a later snapshot and trim cannot discard that member's only copy.
pub(crate) fn has_additive_members(bytes: &[u8]) -> bool {
    let Ok(JsonValue::Object(body)) = serde_json::from_slice(bytes) else {
        return false;
    };
    has_unknown(&body, BODY_MEMBERS)
        || body
            .get("file")
            .and_then(JsonValue::as_object)
            .is_some_and(|file| has_unknown(file, FILE_MEMBERS))
        || body
            .get("inline_file")
            .and_then(JsonValue::as_object)
            .is_some_and(|inline| has_unknown(inline, INLINE_MEMBERS))
}

/// Batch replay and schema recovery also call this parser directly. A batch
/// that sees an unfamiliar critical member must fall back to individual replay,
/// where [`not_understood`] keeps the signed frame and holds the stream.
pub(crate) fn parse(bytes: &[u8]) -> Result<AcceptedBody, String> {
    let body: AcceptedBody = serde_json::from_slice(bytes).map_err(|_| BAD.to_owned())?;
    if body.version != ACCEPTED_BODY_VERSION
        || body
            .crit
            .iter()
            .any(|member| !accepted_member::known(member))
        || !mutation_id_ok(body.mutation_id.as_ref())
    {
        return Err(BAD.into());
    }
    Ok(body)
}

/// The change of a body: a schema change or a record write.
pub(crate) fn classify(body: &AcceptedBody) -> Result<Change, String> {
    let repair = body.crit.iter().any(|c| c == "file.repaired");
    if body.schema.is_empty()
        || (repair
            && (body.kind != accepted_kind::FILE
                || body.action != "replace"
                || body.file.is_none()
                || body.inline_file.is_some()
                || body.fields.as_ref().is_none_or(|f| !f.is_empty())))
        || body.crit.iter().any(|c| c == "file.missing")
            != body.file.as_ref().is_some_and(|file| file.missing)
        || body
            .file
            .as_ref()
            .is_some_and(|file| file.missing_at.is_some() && !file.missing && !repair)
    {
        return Err(BAD.into());
    }
    match body.kind.as_ref() {
        accepted_kind::SCHEMA => schema_change(body).map(|change| Change::Schema(Box::new(change))),
        accepted_kind::RECORD | accepted_kind::FILE | accepted_kind::INLINE => {
            record_change(body).map(|change| Change::Record(Box::new(change)))
        }
        _ => Err(BAD.into()),
    }
}

fn schema_change(body: &AcceptedBody) -> Result<SchemaChange, String> {
    if body.key.is_some()
        || body.fields.is_some()
        || body.file.is_some()
        || body.inline_file.is_some()
        || body.definition_id.is_some()
    {
        return Err(BAD.into());
    }
    let definition = match (body.action.as_ref(), &body.definition) {
        ("put", Some(definition)) => {
            let schema: Schema =
                serde_json::from_value(definition.clone()).map_err(|_| BAD.to_owned())?;
            if schema.name != body.schema {
                return Err(BAD.into());
            }
            Some(schema)
        }
        ("drop", None) => None,
        _ => return Err(BAD.into()),
    };
    Ok(SchemaChange {
        name: body.schema.to_string(),
        definition,
    })
}

fn record_change(body: &AcceptedBody) -> Result<RecordChange, String> {
    if body.definition.is_some() {
        return Err(BAD.into());
    }
    let key = body.key.as_deref().ok_or(BAD)?.clone();
    let fields = body.fields.as_deref().ok_or(BAD)?.clone();
    let action = match body.action.as_ref() {
        "create" => MutationType::Create,
        "replace" => MutationType::Replace,
        "delete" => MutationType::Delete,
        "purge" => MutationType::Purge,
        _ => return Err(BAD.into()),
    };
    let file = record_file(body)?;
    let inline = record_inline(body, &file)?;
    let removal = matches!(action, MutationType::Delete | MutationType::Purge);
    if removal && (!fields.is_empty() || !matches!(file, RecordFile::Keep) || inline.is_some()) {
        return Err(BAD.into());
    }
    let target = RecordTarget {
        schema: body.schema.to_string(),
        key,
    };
    let mut mutation = Mutation::with_uuid(
        body.mutation_id.to_string(),
        target,
        fields.into_iter().collect(),
        action,
        CasExpectation::Absent,
    );
    mutation.definition_id = body.definition_id.as_deref().map(str::to_owned);
    if matches!(file, RecordFile::Missing(_)) || body.crit.iter().any(|c| c == "file.repaired") {
        mutation.missing_at = body.file.as_ref().and_then(|f| f.missing_at.clone());
        mutation.missing_notice = true;
    }
    let xfer = chunk_transfer(body)?;
    Ok(RecordChange {
        mutation,
        file,
        inline,
        chunks: xfer.0,
        transfer_blobs: xfer.1,
        transfer_bytes: xfer.2,
        manifest_bytes: xfer.3,
    })
}

type ChunkXfer = (
    Option<FileChunks>,
    Option<Vec<String>>,
    Option<Vec<u64>>,
    Option<u64>,
);

fn chunk_transfer(body: &AcceptedBody) -> Result<ChunkXfer, String> {
    let Some(section) = &body.file else {
        return Ok((None, None, None, None));
    };
    match (
        &section.chunks,
        &section.transfer_blobs,
        &section.transfer_bytes,
        section.manifest_bytes,
    ) {
        (None, None, None, None) => Ok((None, None, None, None)),
        (Some(chunks), Some(blobs), Some(sizes), Some(manifest_bytes)) => {
            let marker_size = section.size.ok_or(BAD)?;
            if !body.crit.iter().any(|c| c == "file.chunks")
                || !chunks.is_well_formed(marker_size)
                || blobs.len() != chunks.chunks.len()
                || sizes.len() != chunks.chunks.len()
                || blobs.iter().any(|b| !relay_protocol::is_hex64(b))
                || sizes.iter().any(|&n| n == 0)
                || manifest_bytes == 0
            {
                return Err(BAD.into());
            }
            Ok((
                Some(chunks.as_ref().clone()),
                Some(blobs.as_ref().clone()),
                Some(sizes.as_ref().clone()),
                Some(manifest_bytes),
            ))
        }
        _ => Err(BAD.into()),
    }
}

fn record_file(body: &AcceptedBody) -> Result<RecordFile, String> {
    let Some(section) = &body.file else {
        return if body.kind == accepted_kind::FILE {
            Err(BAD.into())
        } else {
            Ok(RecordFile::Keep)
        };
    };
    if section.cleared {
        let bare = !section.missing
            && section.content_sha256.is_none()
            && section.sealed_sha256.is_none()
            && section.size.is_none()
            && section.name.is_none()
            && section.media_type.is_none()
            && section.chunks.is_none()
            && section.transfer_blobs.is_none()
            && section.transfer_bytes.is_none()
            && section.manifest_bytes.is_none();
        return if bare && body.kind != accepted_kind::FILE {
            Ok(RecordFile::Clear)
        } else {
            Err(BAD.into())
        };
    }
    if section.missing_at.as_ref().is_some_and(|at| {
        at.seq == 0
            || !relay_protocol::is_hex64(&at.signer)
            || !relay_protocol::is_hex64(&at.stream)
            || !at.extra.is_empty()
    }) {
        return Err(BAD.into());
    }
    if section.missing {
        if body.kind != accepted_kind::RECORD
            || body.action != "replace"
            || section.sealed_sha256.is_some()
            || body.inline_file.is_some()
        {
            return Err(BAD.into());
        }
    } else if body.kind != accepted_kind::FILE {
        return Err(BAD.into());
    }
    let marker = FileMarker {
        missing: section.missing,
        name: section.name.as_deref().map(str::to_owned),
        media_type: section.media_type.as_deref().map(str::to_owned),
        size_bytes: section.size.ok_or(BAD)?,
        sha256: section.content_sha256.as_deref().ok_or(BAD)?.to_owned(),
    };
    // Chunked transfers stream windows; the whole-file ceiling is the chunked
    // store limit. A single blob still fits in one pending-memory budget.
    let size_ok = if section.chunks.is_some() {
        marker.size_bytes <= disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES
    } else {
        marker.size_bytes
            <= fold_db::storage_policy::native_write::LOCAL_FILE_INPUT_MEMORY_BYTES
                .min(fold_db::storage::MAX_RECORD_FILE_BYTES)
    };
    if marker.has_valid_hash() && size_ok {
        Ok(if marker.missing {
            RecordFile::Missing(marker)
        } else {
            RecordFile::Put(marker)
        })
    } else {
        Err(BAD.into())
    }
}

fn record_inline(body: &AcceptedBody, _file: &RecordFile) -> Result<Option<InlineWrite>, String> {
    let Some(section) = &body.inline_file else {
        return if body.kind == accepted_kind::INLINE {
            Err(BAD.into())
        } else {
            Ok(None)
        };
    };
    // Inline may ride with a file write (kind "file") or stand alone (kind
    // "inline"). A plain record write does not carry an inline section.
    match body.kind.as_ref() {
        accepted_kind::FILE | accepted_kind::INLINE => {}
        _ => return Err(BAD.into()),
    }
    if section.cleared {
        return if section.marker.is_none() && section.data.is_none() {
            Ok(Some(InlineWrite::Clear))
        } else {
            Err(BAD.into())
        };
    }
    let marker = section.marker.as_deref().ok_or(BAD)?.clone();
    let data = section.data.as_deref().ok_or(BAD)?.to_owned();
    let inline = InlineFile { marker, data };
    fold_db::record_value::inline_file_bytes(&inline).map_err(|_| BAD.to_owned())?;
    fold_db::record_value::encode_inline_file(&inline).map_err(|_| BAD.to_owned())?;
    Ok(Some(InlineWrite::Put(inline)))
}
