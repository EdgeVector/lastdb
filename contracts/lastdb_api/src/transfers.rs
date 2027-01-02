//! Active attached-file transfer progress for apps (uploads and downloads).

use serde::{Deserialize, Serialize};

/// `POST /app/v6/transfers` request. An absent `sha` lists every active transfer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct TransfersProgressRequest {
    /// 64 lowercase hex content SHA-256 of one file. Omit to list every active transfer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub sha: Option<String>,
}

/// Direction of one file transfer on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum TransferDirection {
    Up,
    Down,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// State of one file transfer on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum TransferState {
    Transferring,
    Complete,
    Failed,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

/// One active or recently finished attached-file transfer, keyed by content SHA-256.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct FileTransferProgress {
    /// 64 lowercase hex content SHA-256 of the plaintext file.
    pub sha: String,
    pub direction: TransferDirection,
    /// Transfer bytes already moved (sealed attachment bytes on the wire).
    pub bytes_done: u64,
    /// Transfer bytes this file needs in total (sealed attachment bytes on the wire).
    pub bytes_total: u64,
    /// Chunk envelopes finished when `LASTDB_FILE_CHUNKS` splits the file. Absent otherwise.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub chunks_done: Option<u64>,
    /// Chunk envelopes this file needs, including the sealed transfer manifest. Absent otherwise.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub chunks_total: Option<u64>,
    pub state: TransferState,
}

/// `POST /app/v6/transfers` reply.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct TransfersProgressReply {
    pub transfers: Vec<FileTransferProgress>,
}

impl TransfersProgressRequest {
    /// A request that lists every active transfer.
    #[must_use]
    pub fn new() -> Self {
        Self { sha: None }
    }
}

impl FileTransferProgress {
    /// A transferring row with the required counters; chunk counters are absent.
    #[must_use]
    pub fn new(
        sha: String,
        direction: TransferDirection,
        bytes_done: u64,
        bytes_total: u64,
    ) -> Self {
        Self {
            sha,
            direction,
            bytes_done,
            bytes_total,
            chunks_done: None,
            chunks_total: None,
            state: TransferState::Transferring,
        }
    }
}

impl TransfersProgressReply {
    /// A reply that lists the given transfers.
    #[must_use]
    pub fn new(transfers: Vec<FileTransferProgress>) -> Self {
        Self { transfers }
    }
}
