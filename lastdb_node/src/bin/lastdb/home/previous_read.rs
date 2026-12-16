//! The API 5 forms used only when reading a previous home. The current daemon keeps its typed route.
use lastdb_api::read::{
    InlineFileInfo, ReadItem, ReadKeysPage, ReadRecordsPage, ReadReply, ReadRequest, ReadResult,
    Record,
};
use lastdb_api::route::{DatabasesListRoute, DatabasesRoute, ReadRoute};
use lastdb_api::{
    AnyRole, DatabaseName, DatabaseRowState, DatabasesListItem, DatabasesMay, DatabasesRequest,
    Error, ErrorCode, ErrorDetail, ErrorEnvelope, ErrorReason, FieldValues, FileInfo, Key,
    KeyInput, Method, NoRequest, OnlyTrue, PublishOutcome, PublishStatus, ResultKindKeys,
    ResultKindRecords, Role, Route, RouteInfo, SchemaName,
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
struct PreviousEnvelope {
    error: PreviousError,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousError {
    code: ErrorCode,
    message: String,
    index: Option<usize>,
    reason: Option<ErrorReason>,
    detail: Option<Box<ErrorDetail>>,
}

impl From<PreviousError> for Error {
    fn from(old: PreviousError) -> Self {
        let mut error = Error::new(old.code, old.message);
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

pub(super) fn read(client: &Client, request: &ReadRequest) -> Result<ReadReply, Error> {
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

// The API 5 database list names the remote owner and uses a different envelope.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousDatabases {
    ok: bool,
    #[serde(rename = "user_hash")]
    _user_hash: String,
    databases: Vec<PreviousDatabase>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousDatabase {
    id: String,
    name: Option<String>,
    state: DatabaseRowState,
    publisher: Option<String>,
    default: Option<bool>,
    may: Option<DatabasesMay>,
    role: Option<Role>,
    #[serde(rename = "publish")]
    _publish: Option<PreviousPublish>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousPublish {
    pending: Option<u64>,
    last_attempt: Option<PreviousAttempt>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousAttempt {
    at: String,
    outcome: PublishOutcome,
    status: Option<PublishStatus>,
}

struct PreviousDatabaseList;

impl Route for PreviousDatabaseList {
    const METHOD: Method = DatabasesListRoute::METHOD;
    const PATH: &'static str = DatabasesListRoute::PATH;
    const INFO: RouteInfo = DatabasesListRoute::INFO;
    type Request = NoRequest;
    type Reply = PreviousDatabases;
}

pub(super) fn databases(client: &Client) -> Result<Vec<DatabasesListItem>, Error> {
    let old = client.get::<PreviousDatabaseList>()?;
    if !old.ok {
        return Err(Error::new(
            ErrorCode::Internal,
            "the API 5 database list was refused",
        ));
    }
    Ok(old
        .databases
        .into_iter()
        .map(|db| DatabasesListItem {
            id: db.id,
            name: db.name,
            state: db.state,
            owner: db.publisher,
            default: db.default,
            may: db.may,
            role: db.role,
            // Home copy uses identity and ownership, not publication progress.
            publish: None,
        })
        .collect())
}

// The API 5 grants response uses node keys for members. Check the whole
// envelope before interpreting a 409 as the documented no-account result.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousGrants {
    ok: bool,
    user_hash: String,
    database_id: String,
    members: Vec<PreviousMember>,
    any: Option<AnyRole>,
    any_until_ms: Option<u64>,
    any_period_ms: Option<u64>,
    any_renew_until_ms: Option<u64>,
    entry_hash: Option<String>,
    writer_seq: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousMember {
    node_key: String,
    role: Role,
    until_ms: u64,
    period_ms: Option<u64>,
    renew_until_ms: Option<u64>,
}

struct PreviousGrantsRoute;

impl Route for PreviousGrantsRoute {
    const METHOD: Method = DatabasesRoute::METHOD;
    const PATH: &'static str = DatabasesRoute::PATH;
    const INFO: RouteInfo = DatabasesRoute::INFO;
    type Request = DatabasesRequest;
    type Reply = Result<PreviousGrants, PreviousEnvelope>;

    fn decode_for(
        _request: &Self::Request,
        status: u16,
        payload: &[u8],
    ) -> Option<serde_json::Result<Self::Reply>> {
        if status == 200 {
            return Some(serde_json::from_slice(payload).map(Ok));
        }
        if status == 409 {
            let envelope = serde_json::from_slice::<PreviousEnvelope>(payload).ok()?;
            if envelope.error.code == ErrorCode::NoCloudAccount {
                return Some(Ok(Err(envelope)));
            }
        }
        None
    }
}

pub(super) fn grants(
    client: &Client,
    request: &DatabasesRequest,
    id: &str,
) -> Result<Vec<String>, Error> {
    let old = match client.call::<PreviousGrantsRoute>(request)? {
        Ok(grants) => grants,
        Err(envelope) => {
            let error = Error::from(envelope.error);
            return if error.code == ErrorCode::NoCloudAccount {
                Ok(Vec::new())
            } else {
                Err(error)
            };
        }
    };
    if !old.ok || old.database_id != id {
        return Err(Error::new(
            ErrorCode::Internal,
            "the API 5 grants do not match the database",
        ));
    }
    let mut members: Vec<String> = old.members.into_iter().map(|m| m.node_key).collect();
    if old.any.is_some() {
        members.push("any".into());
    }
    Ok(members)
}
