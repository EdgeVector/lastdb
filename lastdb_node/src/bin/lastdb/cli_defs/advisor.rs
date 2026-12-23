//! Schema review, registry search, recommendation and scaffold arguments for `lastdb app`.

use clap::Args;
use std::path::PathBuf;

#[derive(Args, Debug, Clone)]
pub(crate) struct AdvisorRegistryArgs {
    /// Registry environment that hosts the signed rank file (`dev` or `prod`).
    #[arg(long, value_parser = ["dev", "prod"])]
    pub env: Option<String>,
    /// Registry channel for the signed rank file (`stable` or `next`).
    #[arg(long, default_value = "stable")]
    pub channel: String,
}

#[derive(Args, Debug)]
pub(crate) struct AppReviewArgs {
    /// Path to a LastDB app manifest or a standalone draft, or `-` for stdin.
    pub input: String,
    /// Print structured findings.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub registry: AdvisorRegistryArgs,
}

#[derive(Args, Debug)]
pub(crate) struct AppSearchArgs {
    /// Optional case-insensitive query matching app id, description, publisher, schemas, or extensions.
    pub query: Option<String>,
    /// Print structured JSON instead of a human-readable table.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub registry: AdvisorRegistryArgs,
}

#[derive(Args, Debug)]
pub(crate) struct AppRecommendArgs {
    /// Print structured JSON instead of a human-readable table.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub registry: AdvisorRegistryArgs,
}

#[derive(Args, Debug)]
pub(crate) struct AppNewArgs {
    /// App id for the new checkout directory and `lastdb-app.json`.
    pub app_id: String,
    /// Directory that receives the scaffold. Defaults to `./<app_id>`.
    #[arg(long)]
    pub dir: Option<PathBuf>,
}
