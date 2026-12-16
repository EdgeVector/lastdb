//! Read the API 5 form of a previous home without changing the current route contract.
use lastdb_api::read::{
    InlineFileInfo, ReadKeysPage, ReadRecordsPage, ReadReply, ReadRequest, ReadResult, Record,
};
use lastdb_api::route::ReadRoute;
use lastdb_api::{
    Error, ErrorCode, ErrorDetail, ErrorEnvelope, ErrorReason, FieldValues, FileInfo, Key, Method,
    ResultKindKeys, ResultKindRecords, Route, RouteInfo,
};
use serde::Deserialize;
use serde_json::Value;

use crate::uds_client::Client;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousReply {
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
                let old = envelope.error;
                let mut error = Error::new(old.code, old.message);
                error.index = old.index;
                error.reason = old.reason;
                error.detail = old.detail;
                Self::Error(ErrorEnvelope::from(error))
            }
        }
    }
}

struct PreviousRead;

impl Route for PreviousRead {
    const METHOD: Method = ReadRoute::METHOD;
    const PATH: &'static str = ReadRoute::PATH;
    const INFO: RouteInfo = ReadRoute::INFO;
    type Request = Value;
    type Reply = PreviousReply;
}

pub(super) fn read(client: &Client, request: &ReadRequest) -> Result<ReadReply, Error> {
    let invalid = |message| Error::new(ErrorCode::InvalidRequest, message);
    let mut body = serde_json::to_value(request).map_err(|e| invalid(e.to_string()))?;
    let reads = body
        .get_mut("reads")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| invalid("missing reads".to_owned()))?;
    for item in reads {
        let object = item
            .as_object_mut()
            .ok_or_else(|| invalid("read is not an object".to_owned()))?;
        match object.remove("kind").as_ref().and_then(Value::as_str) {
            Some("key" | "range") => {}
            Some("key_list") => {
                object.insert("keys_only".to_owned(), Value::Bool(true));
            }
            _ => return Err(invalid("unknown read kind".to_owned())),
        }
    }
    let old = client.call::<PreviousRead>(&body)?;
    Ok(ReadReply {
        results: old.results.into_iter().map(Into::into).collect(),
    })
}
