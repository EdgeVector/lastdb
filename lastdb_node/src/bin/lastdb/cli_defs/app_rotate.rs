//! Clap arguments for `lastdb app rotate-key`.

use clap::Args;
use std::path::PathBuf;

#[derive(Args, Debug)]
pub(crate) struct RotateKeyArgs {
    /// Owned app whose root publisher key should rotate to a new Ed25519 key.
    pub app_id: String,
    /// New canonical base64 32-byte Ed25519 root publisher public key.
    #[arg(long, value_name = "PUBKEY")]
    pub new_key: String,
    #[arg(long, value_parser = ["dev", "prod"])]
    pub env: Option<String>,
    #[arg(long)]
    pub api_key: Option<String>,
    /// Existing root publisher signing key. Use `-` to read it from stdin.
    #[arg(long)]
    pub key_file: Option<PathBuf>,
    #[arg(long)]
    pub registry_url: Option<String>,
    #[arg(long)]
    pub json: bool,
}
