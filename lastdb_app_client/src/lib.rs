//! A blocking client for the LastDB API over the node's Unix socket. The Rust twin of
//! `@lastdb/app-sdk`.
//!
//! Pin `lastdb_app_client = "=7.20.0"` under `[dependencies]` in `Cargo.toml`. The SDKs have their
//! own semver, apart from the app API version: a rise of the app or owner API version is a new
//! major, and any other contract change a new minor.
//! If a write returns [`ErrorCode::NeedsUpgrade`], prompt the user to upgrade LastDB
//! before retrying it.
//!
//! The client is generated from the contract at build time: `build.rs` reads the app and owner
//! OpenAPI documents of `contracts/lastdb_api` and writes `$OUT_DIR/generated.rs`, with one
//! method for each route of the app socket and the owner socket and one for each action of `/app/v6/x/databases` and
//! `/app/v6/x/mailbox` (`databases_create_action`, `mailbox_sign_action`, ...). The TypeScript SDK
//! has the same methods. Every request and reply is a type of [`lastdb_api`], re-exported here.
//! The only hand-written code is the transport (`http.rs` and `framing.rs`), which moves the bytes.
//!
//! Every method takes [`CallOptions`] (`&CallOptions::NONE` for none), sends the headers its
//! route declares, returns a refusal as [`Error::Api`] with its [`ErrorCode`], sends a retryable
//! refusal (its `retryable` member) again after its `retry_after_ms` ([`Retry`]), and splits a read or a
//! write list over its limit into several calls ([`Error::Split`] names the items committed
//! before a failed part). A transport failure is never sent again.
//!
//! Replies are read tolerantly: a member this build does not know is ignored, and a value of an
//! open enum it does not know reads as `Unknown` (an unknown error code is [`ErrorCode::Unknown`];
//! a retry follows the refusal's own `retryable` and `retry_after_ms`). Contract types are `#[non_exhaustive]`: build a
//! request with its `new` constructor and set the optional fields, and give every `match` on a
//! contract enum a `_` arm.
//!
//! ```ignore
//! use lastdb_app_client::{AppClient, CallOptions, ReadRequest};
//!
//! let client = AppClient::connect("my-app")?;
//! let reply = client.read(&ReadRequest::new(reads), &CallOptions::NONE)?;
//! ```
//!
//! Calls block. A tokio app runs each call in `spawn_blocking`; `Client` is `Clone` and cheap.

/// The client: one method for each route of the app socket and the owner socket, and one for
/// each action of an action route (`<route>_<action>_action`). Every method sends the headers
/// its route declares, parses the reply as the route's contract type, returns each refusal as
/// an [`ApiError`] with its [`ErrorCode`], sends a retryable refusal again after `Retry-After`,
/// and splits a list over its declared limit into several calls.
mod generated {
    include!(concat!(env!("OUT_DIR"), "/generated.rs"));
}
mod framing;
mod http;

pub use generated::*;
pub use lastdb_api;
