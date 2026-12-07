//! Schema Advisor and public registry inspection arguments for `lastdb app`.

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
pub(crate) struct AppPlanArgs {
    /// Path to a standalone schema draft, or `-` for stdin.
    pub input: String,
    /// Stable, unique string field to use as the primary hash.
    #[arg(long, value_name = "FIELD")]
    pub id: String,
    /// Hash field and order_by field for an alternate key mark. Repeat for multiple marks.
    #[arg(long, num_args = 2, value_names = ["HASH_FIELD", "ORDER_BY_FIELD"])]
    pub ordered: Vec<String>,
    #[command(flatten)]
    pub registry: AdvisorRegistryArgs,
}

#[derive(Args, Debug)]
pub(crate) struct AppRecommendArgs {
    /// Path to a standalone schema draft, or `-` for stdin.
    pub input: String,
    /// Path to a JSON array of query needs, or `-` for stdin.
    #[arg(long, value_name = "FILE")]
    pub queries: String,
    /// Choose a compatible query whose fields are stable and unique.
    #[arg(long, value_name = "QUERY")]
    pub primary: Option<String>,
    #[command(flatten)]
    pub registry: AdvisorRegistryArgs,
}

#[derive(Args, Debug)]
pub(crate) struct AppRankArgs {
    /// Print the verified rank document as JSON.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub registry: AdvisorRegistryArgs,
}

#[derive(Args, Debug)]
pub(crate) struct AppInfoArgs {
    /// Public app id to inspect in the signed registry catalog.
    pub app_id: String,
    /// Print structured JSON instead of a human-readable summary.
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
pub(crate) struct AppNewArgs {
    /// App id for the new checkout directory and `lastdb-app.json`.
    pub app_id: String,
    /// Directory that receives the scaffold. Defaults to `./<app_id>`.
    #[arg(long)]
    pub dir: Option<PathBuf>,
}
