//! A blocking client for the LastDB app API over the node's Unix socket.
//!
//! The Rust twin of `@lastdb/app-sdk`: it speaks `POST /v1/read`, `/v1/write`, `/v1/x/changes` and
//! `/v1/x/databases`, finds the socket by the same rule, and checks the node's `api_version`. Both
//! SDKs are checked against `lastdb_node/app-api.json` by `scripts/lints/sdk_interface.py`, and
//! carry one version number.
//!
//! Until the crate is published, an app depends on a commit of the public repository, in its
//! `Cargo.toml`: `lastdb_app_client = { git = "https://github.com/EdgeVector/lastdb", rev = "<commit>" }`
//! (`Cargo.lock` then pins it; Cargo finds the crate by name inside the repository).
//!
//! ```ignore
//! let client = lastdb_app_client::Client::connect("my-app")?;
//! let written = client.write(&[Write::create("my/Note", Key::hash("n1"), json!({"text": "hi"}))], None)?;
//! let answers = client.read(&[Read::key("my/Note", Key::hash("n1"))])?;
//! ```
//!
//! Calls block. An async program calls them in `spawn_blocking`. No call matches on message
//! text: a failure is an [`Error`] variant with an [`ApiError::code`].

mod api_version;
mod client;
mod discover;
mod error;
mod http;
pub mod interface;
mod retry;
mod wire;

pub use api_version::{API_VERSION, MIN_SUPPORTED_API_VERSION};
pub use client::{Client, Version, READS_PER_REQUEST};
pub use discover::socket_path;
pub use error::{ApiError, Error, Result, KEY_FILLING_CODE};
pub use retry::retry_key_filling;
pub use wire::{
    Answer, ChangeEntry, Changes, ChangesReply, Key, KeysPage, Read, Record, RecordsPage, Write,
    Written,
};
