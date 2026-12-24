//! Schema review, registry search, recommendation, rating and scaffold arguments for `lastdb app`.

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
    /// Optional case-insensitive query matching app id, name, description, publisher, category,
    /// tags, schemas, or extensions. Tokens narrow it: `tag:notes`, `category:finance`,
    /// `works-with:brain`, `reads:brain/Concept`, `publisher:name`, `rating:4.5` (a mean rating of
    /// at least 4.5).
    pub query: Option<String>,
    /// Order of the rows: `rank` (the signed registry rank score, highest first), `name` (app
    /// id), or a number of the signed store document, highest first: `popular` (the registry's
    /// store order), `rating` (the mean rating, then the number of ratings), `installs`, or `hot`
    /// (installs of the last 7 days). Installs order by the verified count, then by the
    /// anonymous one. An app whose number the registry has not published yet comes after the
    /// others, in rank order.
    #[arg(long, value_parser = ["rank", "name", "popular", "rating", "installs", "hot"], default_value = "rank")]
    pub sort: String,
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
pub(crate) struct RateAppArgs {
    /// An app installed on this node from the public registry.
    pub app_id: String,
    /// From 1 (worst) to 5 (best).
    #[arg(value_parser = clap::value_parser!(u8).range(1..=5))]
    pub stars: u8,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct AppNewArgs {
    /// App id for the new checkout directory and `lastdb-app.json`.
    pub app_id: String,
    /// Directory that receives the scaffold. Defaults to `./<app_id>`.
    #[arg(long)]
    pub dir: Option<PathBuf>,
}
