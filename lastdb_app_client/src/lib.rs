//! A blocking client for the LastDB app API over the node's Unix socket.
//!
//! The Rust twin of `@lastdb/app-sdk`: it speaks `POST /v1/read`, `/v1/write`, `/v1/x/app_bind`,
//! `/v1/x/changes`, `/v1/x/databases`, and `/v1/x/mailbox`, finds the socket by the same rule, and
//! checks the node's `api_version`. Both SDKs are checked against
//! `contracts/snapshots/lastdb-app-api.openapi.json` by `scripts/lints/sdk_interface.py`, and
//! carry one version number.
//!
//! Add the released crate from crates.io in `Cargo.toml`: `lastdb_app_client = "=0.29.1"` and commit
//! the app's `Cargo.lock`.
//!
//! ```ignore
//! let client = lastdb_app_client::Client::connect("my-app")?;
//! let written = client.write(&[Write::create("my/Note", Key::hash("n1"), json!({"text": "hi"}))], None)?;
//! let answers = client.read(&[Read::key("my/Note", Key::hash("n1"))])?;
//! ```
//!
//! # Retries
//!
//! [`retry_busy`] runs a call again when the node refuses it as busy (`busy`, `upgrading`,
//! `birth_pending`, or HTTP 503), a few times with a short wait. A grant, remove_member, or
//! publication_status call before the first snapshot is published is that 503 `busy`.
//! It never runs a call again after a conflict, another refusal, or a transport error such as a
//! timeout: a timeout leaves the outcome
//! of a write unknown. A read through a key that is still filling has its own, longer budget:
//! [`retry_key_filling`]. What is safe to send twice is written on [`retry_busy`].
//!
//! ```ignore
//! let page = retry_busy(Retry::default(), || client.read(&[read.clone()])?.remove(0).into_records())?;
//! ```
//!
//! # Long lists
//!
//! [`Client::read_many`] splits reads into calls of at most 64 and returns the answers in order.
//! [`Client::write_many`] splits mutations into batches: each batch commits all or nothing, THE
//! LIST DOES NOT. A failure returns a [`SplitWriteError`] naming the batches already written.
//!
//! # A missing schema
//!
//! A request that names a schema this node does not hold fails with the code `schema_absent`:
//! [`Error::is_schema_absent`] (for a failed item of a read list, [`ApiError::is_schema_absent`]).
//! Install or declare the app's schemas; do not read the message text.
//!
//! # Node status and request counts
//!
//! [`node_status`] and [`node_ops`] run `lastdb status --json` and `lastdb ops --json` against
//! `<home>` and return the JSON. Spawning them requires owner context outside the macOS Seatbelt
//! app sandbox (which denies `<home>` and its owner socket to sandboxed apps).
//!
//! # The node's schemas
//!
//! [`Client::list_schemas`] (and [`Client::list_schemas_in`] for a named database) lists the schemas
//! the node holds, through the `schemas` action of `POST /v1/x/databases` on the app socket. It is
//! the twin of `listSchemas()` in `@lastdb/app-sdk`. An app does not call `GET /api/schemas`: that
//! route belongs to the owner socket.
//!
//! # Async programs
//!
//! Calls block. A tokio app keeps one small async facade over the client (one file) and runs
//! each call in `spawn_blocking`. `Client` is `Clone` and cheap, so clone it into the closure:
//!
//! ```ignore
//! #[derive(Clone)]
//! pub struct Db(lastdb_app_client::Client);
//!
//! impl Db {
//!     pub async fn read_many(&self, reads: Vec<Read>) -> Result<Vec<Answer>, lastdb_app_client::Error> {
//!         let client = self.0.clone();
//!         tokio::task::spawn_blocking(move || client.read_many(&reads, Retry::default()))
//!             .await
//!             .expect("the blocking task panicked")
//!     }
//! }
//! ```
//!
//! No async feature exists: the retry sleeps and the socket calls are blocking, and one facade
//! per app is the only place that needs `spawn_blocking`. Do not call the client from an async
//! task directly: a call can wait up to the client's timeout and would hold a runtime thread.
//!
//! Error classification uses [`Error`] variants and [`ApiError::code`] rather than message text
//! (except [`Client::write_many`]'s narrow fallback when a submit-only database refuses a
//! multi-mutation batch with 400 `invalid_request` asking for one mutation per proposal).
//! The timeout of a client is [`Client::with_timeout`]: how long one socket read or write waits.

mod api_version;
mod app_bind;
mod batch;
mod changes;
mod client;
pub mod contract;
mod databases;
mod discover;
mod error;
mod files;
mod http;
pub mod interface;
mod mailbox;
mod node_cli;
mod retry;
mod schemas;
mod wire;

pub use api_version::{API_VERSION, MIN_SUPPORTED_API_VERSION};
pub use app_bind::{AppBind, AppBindReply};
pub use batch::{
    SplitWriteError, SplitWritten, WrittenBatch, BATCH_BYTES, MAX_MUTATIONS_PER_REQUEST,
    MUTATIONS_PER_BATCH,
};
pub use changes::{ChangeEntry, Changes, ChangesReply};
pub use client::{Client, Version, READS_PER_REQUEST};
pub use contract::{
    AnyRole, DatabasesAcceptLinkRequest, DatabasesBootstrapRelayReply,
    DatabasesBootstrapRelayRequest, DatabasesCreateRequest, DatabasesDatabaseReply,
    DatabasesDeclareReply, DatabasesDeclareRequest, DatabasesGrantMember, DatabasesGrantReply,
    DatabasesGrantRequest, DatabasesGrantsReply, DatabasesGrantsRequest, DatabasesHead,
    DatabasesHeadsReply, DatabasesHeadsRequest, DatabasesListItem, DatabasesListReply,
    DatabasesListRequest, DatabasesMay, DatabasesPublicationStatusRequest, DatabasesPublish,
    DatabasesPublishAttempt, DatabasesRelaysReply, DatabasesRelaysRequest,
    DatabasesRemoveMemberRequest, DatabasesRequest, DatabasesRetention, DatabasesSchema,
    DatabasesSchemasReply, DatabasesSchemasRequest, DatabasesShareLinkReply,
    DatabasesShareLinkRequest, DatabasesStatusReply, DatabasesWriteStatusRequest,
    DeclareResolution, PublishOutcome, Role, APP_API_CHANGES_KEPT, APP_API_CHANGES_PAGE_CAP,
    APP_API_CHANGES_PAGE_DEFAULT, APP_API_ERROR_CODES, APP_API_ERROR_REASONS,
    APP_API_MANIFEST_ACCESS_ENTRIES, APP_API_MAX_BODY_BYTES, APP_API_MUTATIONS_PER_REQUEST,
    APP_API_READ_PAGE_CAP, APP_API_READ_PAGE_DEFAULT,
};
pub use discover::socket_path;
pub use error::{ApiError, Error, Result, BUSY_CODES, KEY_FILLING_CODE, SCHEMA_ABSENT_CODE};
pub use files::{FileInfo, FileLink, InlineFileInfo};
pub use mailbox::{
    decode_base64, encode_base64, MailboxEnvironment, MailboxHeader, MailboxKind, MailboxReply,
    MailboxRequest,
};
pub use node_cli::{node_ops, node_status};
pub use retry::{fail_on_busy, retry_busy, retry_key_filling, Retry};
pub use schemas::LoadedSchema;
pub use wire::{Answer, Key, KeysPage, Read, Record, RecordsPage, Write, Written};
