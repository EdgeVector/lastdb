//! Contract version constants for app-LastDB compatibility.
//!
//! Canonical values live in [`lastdb_api::version`].

pub use lastdb_api::version::{
    APP_API_VERSION, CURRENT_OUTBOX_FORMAT_VERSION, MIN_SUPPORTED_API_VERSION,
    MIN_SUPPORTED_APP_API_VERSION, MIN_SUPPORTED_OUTBOX_FORMAT_VERSION,
};

pub fn build_version() -> &'static str {
    env!("FOLDDB_BUILD_VERSION")
}
