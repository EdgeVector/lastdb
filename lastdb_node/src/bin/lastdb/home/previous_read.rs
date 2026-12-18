//! The API 5 read forms used only when reading a previous home. The current daemon keeps its typed route.
use lastdb_api::read::{
    InlineFileInfo, ReadItem, ReadKeysPage, ReadRecordsPage, ReadReply, ReadRequest, ReadResult,
    Record,
};
use lastdb_api::route::ReadRoute;
use lastdb_api::{
    DatabaseName, Error, ErrorCode, ErrorDetail, ErrorEnvelope, ErrorReason, FieldValues, FileInfo,
    Key, KeyInput, Method, OnlyTrue, ResultKindKeys, ResultKindRecords, Route, RouteInfo,
    SchemaName,
};
use serde::{Deserialize, Serialize};

use crate::uds_client::Client;

// These are the closed API 5 request forms used by home copy. The kind member
// was introduced in API 6 and is rejected by the earlier daemon.
#[derive(Serialize)]
struct PreviousReads {
    reads: Vec<PreviousSelection>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum PreviousSelection {
    Key(PreviousKey),
    Keys(PreviousKeyList),
}

#[derive(Serialize)]
struct PreviousKey {
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<DatabaseName>,
    schema: SchemaName,
    key: KeyInput,
    #[serde(skip_serializing_if = "Option::is_none")]
    via: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keys_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file_dir: Option<String>,
}

#[derive(Serialize)]
struct PreviousKeyList {
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<DatabaseName>,
    schema: SchemaName,
    keys_only: OnlyTrue,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousListing {
    results: Vec<PreviousResult>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PreviousResult {
    Records(PreviousRecords),
    Keys(PreviousKeys),
    Error(PreviousEnvelope),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousRecords {
    records: Vec<PreviousRecord>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousKeys {
    keys: Vec<Key>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousRecord {
    key: Key,
    revision: String,
    created_by: Option<String>,
    updated_by: Option<String>,
    record: FieldValues,
    file: Option<FileInfo>,
    inline_file: Option<PreviousInline>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousInline {
    name: Option<String>,
    media_type: Option<String>,
    size: u64,
    // The released API 5 wire name for the inline content digest.
    sha256: String,
    data: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreviousEnvelope {
    pub(super) error: PreviousError,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreviousError {
    pub(super) code: ErrorCode,
    message: String,
    index: Option<usize>,
    reason: Option<ErrorReason>,
    detail: Option<Box<ErrorDetail>>,
}

impl From<PreviousError> for Error {
    fn from(old: PreviousError) -> Self {
        let mut error = Self::new(old.code, old.message);
        error.index = old.index;
        error.reason = old.reason;
        error.detail = old.detail;
        error
    }
}

impl From<PreviousRecord> for Record {
    fn from(old: PreviousRecord) -> Self {
        Self {
            key: old.key,
            revision: old.revision,
            created_by: old.created_by,
            updated_by: old.updated_by,
            record: old.record,
            file: old.file,
            inline_file: old.inline_file.map(|file| InlineFileInfo {
                name: file.name,
                media_type: file.media_type,
                size: file.size,
                blob_id: file.sha256,
                data: file.data,
            }),
        }
    }
}

impl From<PreviousResult> for ReadResult {
    fn from(old: PreviousResult) -> Self {
        match old {
            PreviousResult::Records(page) => Self::Records(ReadRecordsPage {
                kind: ResultKindRecords,
                records: page.records.into_iter().map(Into::into).collect(),
                next_cursor: page.next_cursor,
            }),
            PreviousResult::Keys(page) => Self::Keys(ReadKeysPage {
                kind: ResultKindKeys,
                keys: page.keys,
                next_cursor: page.next_cursor,
            }),
            PreviousResult::Error(envelope) => {
                Self::Error(ErrorEnvelope::from(Error::from(envelope.error)))
            }
        }
    }
}

struct PreviousRead;

impl Route for PreviousRead {
    const METHOD: Method = ReadRoute::METHOD;
    const PATH: &'static str = ReadRoute::PATH;
    const INFO: RouteInfo = ReadRoute::INFO;
    type Request = PreviousReads;
    type Reply = PreviousListing;
}

/// Read through the source daemon's contract.
pub(super) fn read(
    socket: &super::catalog::Endpoint,
    request: &ReadRequest,
) -> Result<ReadReply, Error> {
    let client = super::catalog::client(socket);
    if socket.version.app_api_version == 5 {
        read_previous(&client, request)
    } else {
        client.call::<ReadRoute>(request)
    }
}

fn read_previous(client: &Client, request: &ReadRequest) -> Result<ReadReply, Error> {
    let mut reads = Vec::with_capacity(request.reads.len());
    for item in &request.reads {
        reads.push(match item {
            ReadItem::ByKey(key) => PreviousSelection::Key(PreviousKey {
                database: key.database.clone(),
                schema: key.schema.clone(),
                key: key.key.clone(),
                via: key.via.clone(),
                limit: key.limit,
                cursor: key.cursor.clone(),
                keys_only: key.keys_only,
                file: key.file,
                file_dir: key.file_dir.clone(),
            }),
            ReadItem::KeyList(keys) => PreviousSelection::Keys(PreviousKeyList {
                database: keys.database.clone(),
                schema: keys.schema.clone(),
                keys_only: OnlyTrue,
                limit: keys.limit,
                cursor: keys.cursor.clone(),
            }),
            ReadItem::ByRange(_) => {
                return Err(Error::new(
                    ErrorCode::InvalidRequest,
                    "home copy does not read ranges",
                ))
            }
        });
    }
    let old = client.call::<PreviousRead>(&PreviousReads { reads })?;
    Ok(ReadReply {
        results: old.results.into_iter().map(Into::into).collect(),
    })
}
