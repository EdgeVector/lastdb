//! The app API version this node serves, and the build version.
//!
//! Canonical values live in [`lastdb_api::version`].

pub use lastdb_api::version::APP_API_VERSION;

pub fn build_version() -> &'static str {
    env!("FOLDDB_BUILD_VERSION")
}
