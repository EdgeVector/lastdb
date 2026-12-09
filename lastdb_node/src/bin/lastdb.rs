//! `lastdb` entry. The shipping CLI is `lastdb_cli.rs`, included unchanged.
//! The `embedded` feature compiles out Seatbelt, launchd, and the updater.

#[cfg(not(feature = "embedded"))]
include!("lastdb_cli.rs");

#[cfg(feature = "embedded")]
fn main() {
    eprintln!("lastdb: Seatbelt, launchd, and the updater are not part of the embedded node");
    std::process::exit(2);
}
