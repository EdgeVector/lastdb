//! A blocking client for the LastDB app API over the node's Unix socket.
//!
//! The Rust twin of `@lastdb/app-sdk`. It speaks `POST /v1/read`, `/v1/write`, `/v1/x/app_bind`,
//! `/v1/x/changes`, `/v1/x/databases`, and `/v1/x/mailbox`, and `GET /api/version`.
//!
//! # The contract
//!
//! This crate defines no wire type. Every request, reply and error is a type of the
//! [`lastdb_api`] contract crate, re-exported here as [`lastdb_api`] and, for the types an app
//! uses every day, at the crate root. Every call goes through a route marker of
//! [`lastdb_api::route`] (`ReadRoute`, `WriteRoute`, ...), which fixes its method, path, request
//! type and reply type. Every refusal, at every status, is parsed as the contract's
//! `ErrorEnvelope`; a body of another shape is [`Error::Unexpected`].
//!
//! The node and this client speak one [`API_VERSION`]; [`Client::check_version`] refuses any
//! other. An app declares [`APP_API_VERSION`] (2) as `app_api_version` in `lastdb-app.json`; a
//! node binds no app that declares another.
//!
//! Add the released crate from crates.io in `Cargo.toml`: `lastdb_app_client = "=1.0.0"` and commit
//! the app's `Cargo.lock`.
//!
//! ```ignore
//! use lastdb_app_client::{items, Client, ReadItem, ReadResultExt, WriteItem};
//!
//! let client = Client::connect("my-app")?;
//! let record = lastdb_app_client::FieldValues(serde_json::from_str(r#"{"text":"hi"}"#)?);
//! let written = client.write(
//!     &[WriteItem::Create(items::create("my/Note", items::key("n1"), record))],
//!     None,
//! )?;
//! let page = client
//!     .read(&[ReadItem::ByKey(items::by_key("my/Note", items::key("n1")))])?
//!     .remove(0)
//!     .into_records()?;
//! ```
//!
//! [`items`] builds read and write items with every option left out; set an option with struct
//! update syntax. [`ReadResultExt`] turns one result of a read list into a page or an [`Error`].
//!
//! # Retries
//!
//! [`retry_busy`] runs a call again when the node refuses it as busy (`busy`, `upgrading`,
//! `birth_pending`, or HTTP 503), a few times with a short wait. A grant, remove_member, or
//! publication_status call before the first snapshot is published is that 503 `busy`.
//! It never runs a call again after a conflict, another refusal, or a transport error such as a
//! timeout: a timeout leaves the outcome of a write unknown. A read through a key that is still
//! filling has its own, longer budget: [`retry_key_filling`]. What is safe to send twice is
//! written on [`retry_busy`].
//!
//! # Long lists
//!
//! [`Client::read_many`] splits reads into calls of at most 64 and returns the results in order.
//! [`Client::write_many`] splits mutations into batches: each batch commits all or nothing, THE
//! LIST DOES NOT. A failure returns a [`SplitWriteError`] naming the batches already written.
//!
//! # A missing schema
//!
//! A request that names a schema this node does not hold fails with the code `schema_absent`:
//! [`Error::is_schema_absent`] (for a failed item of a read list, [`ApiError::is_schema_absent`]).
//! Install or declare the app's schemas; do not read the message text.
//!
//! # Databases and mailbox actions
//!
//! [`Client::databases`] sends one action struct of the `/v1/x/databases` union and returns the
//! reply type the contract gives that action; [`Client::mailbox`] does the same for
//! `/v1/x/mailbox`. The named helpers ([`Client::list_databases`], [`Client::list_schemas`],
//! [`Client::grant_member`], ...) send one action each. An app does not call `GET /api/schemas`:
//! that route belongs to the owner socket.
//!
//! # Node status and request counts
//!
//! [`node_status`] and [`node_ops`] run `lastdb status --json` and `lastdb ops --json` against
//! `<home>` and return the contract's `CliStatusJson` and `CliOpsJson`. Spawning them requires
//! owner context outside the macOS Seatbelt app sandbox (which denies `<home>` and its owner
//! socket to sandboxed apps).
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
//!     pub async fn read_many(&self, reads: Vec<ReadItem>) -> Result<Vec<ReadResult>, lastdb_app_client::Error> {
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
//! (except [`Client::write_many`]'s narrow rule when a submit-only database refuses a
//! multi-mutation batch with 400 `invalid_request` asking for one mutation per proposal).
//! The timeout of a client is [`Client::with_timeout`]: how long one socket read or write waits.

mod batch;
mod client;
mod databases;
mod discover;
mod error;
mod http;
pub mod interface;
pub mod items;
mod mailbox;
mod node_cli;
mod results;
mod retry;

pub use lastdb_api;
pub use lastdb_api::limits;
pub use lastdb_api::{
    AppBindExtensionReply, AppBindExtensionRequest, ChangeEntry, ChangesReply, ChangesRequest,
    ErrorCode, ErrorEnvelope, ErrorReason, FieldValues, FileInfo, FileLink, FilePatch,
    InlineFileInfo, Key, KeyInput, Range, ReadByKey, ReadByRange, ReadItem, ReadKeyList,
    ReadKeysPage, ReadRecordsPage, ReadReply, ReadRequest, ReadResult, Record, VersionReply,
    WriteCreate, WriteDelete, WriteItem, WritePending, WriteReplace, WriteReply, WriteRequest,
    WriteResult, API_VERSION, APP_API_VERSION,
};
pub use lastdb_api::{
    AppDeclareSchemaReply, DatabasesAcceptLinkRequest, DatabasesBootstrapRelayReply,
    DatabasesBootstrapRelayRequest, DatabasesCreateRequest, DatabasesDatabaseReply,
    DatabasesDeclareRequest, DatabasesGrantReply, DatabasesGrantRequest, DatabasesGrantsReply,
    DatabasesGrantsRequest, DatabasesHeadsReply, DatabasesHeadsRequest, DatabasesListReply,
    DatabasesListRequest, DatabasesPublicationStatusRequest, DatabasesRelaysReply,
    DatabasesRelaysRequest, DatabasesRemoveMemberRequest, DatabasesReply, DatabasesRequest,
    DatabasesSchemasRequest, DatabasesShareLinkReply, DatabasesShareLinkRequest,
    DatabasesStatusReply, DatabasesWriteStatusRequest, SchemasListReply,
};
pub use lastdb_api::{
    MailboxEnvironment, MailboxFetchReply, MailboxFetchRequest, MailboxHeader,
    MailboxIdentityReply, MailboxIdentityRequest, MailboxKind, MailboxOpenReply,
    MailboxOpenRequest, MailboxRegisterVoucherReply, MailboxRegisterVoucherRequest, MailboxReply,
    MailboxRequest, MailboxSealReply, MailboxSealRequest, MailboxSignReply, MailboxSignRequest,
    MailboxUploadReply, MailboxUploadRequest, MailboxVerifyReply, MailboxVerifyRequest,
};

pub use batch::{SplitWriteError, SplitWritten, WrittenBatch, BATCH_BYTES, MUTATIONS_PER_BATCH};
pub use client::Client;
pub use databases::DatabasesAction;
pub use discover::socket_path;
pub use error::{ApiError, Error, Result, BUSY_CODES};
pub use mailbox::{decode_base64, encode_base64, MailboxAction};
pub use node_cli::{node_ops, node_status};
pub use results::ReadResultExt;
pub use retry::{fail_on_busy, retry_busy, retry_key_filling, Retry};
