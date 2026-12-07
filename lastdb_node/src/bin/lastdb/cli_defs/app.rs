//! App subcommands for the `lastdb` CLI.

use clap::{Args, Subcommand};
use std::path::PathBuf;

#[path = "app_rotate.rs"]
mod app_rotate;

pub(crate) use app_rotate::RotateKeyArgs;

#[derive(Args, Debug)]
pub(crate) struct AppEarningsArgs {
    #[command(subcommand)]
    pub action: Option<AppEarningsAction>,
    /// Machine-readable output.
    #[arg(long)]
    pub json: bool,
}

#[derive(Subcommand, Debug)]
pub(crate) enum AppEarningsAction {
    /// Apply cleared developer earnings as a billing credit toward this home's LastDB Cloud subscription.
    Credit {
        /// Exact amount in USD cents (>= 100). Defaults to all available cleared cents.
        #[arg(long, value_name = "CENTS")]
        amount_cents: Option<u64>,
        /// Machine-readable output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args, Debug)]
pub(crate) struct PublishArgs {
    #[arg(long)]
    pub manifest: PathBuf,
    #[arg(long)]
    pub env: Option<String>,
    /// Existing publisher signing key. Use - to read it from stdin.
    #[arg(long)]
    pub key_file: Option<PathBuf>,
    #[arg(long)]
    pub api_key: Option<String>,
    /// Delegated CI publish key token (use `-` to read from stdin). Defaults to `LASTDB_PUBLISH_KEY`.
    #[arg(long, conflicts_with_all = ["key_file", "api_key", "prepare", "dry_run"])]
    pub publish_key: Option<String>,
    #[arg(long)]
    pub registry_url: Option<String>,
    #[arg(long)]
    pub channel: Option<String>,
    #[arg(long, conflicts_with_all = ["key_file", "api_key", "publish_key", "registry_url"])]
    pub prepare: Option<PathBuf>,
    /// Validate the checkout declaration and registry install plan locally.
    #[arg(long, conflicts_with_all = ["prepare", "key_file", "api_key", "publish_key", "registry_url"])]
    pub dry_run: bool,
    /// Machine-readable output.
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct OwnerAppArgs {
    /// Owned app id to inspect in the registry.
    pub app_id: String,
    #[arg(long, value_parser = ["dev", "prod"])]
    pub env: Option<String>,
    #[arg(long)]
    pub api_key: Option<String>,
    #[arg(long)]
    pub registry_url: Option<String>,
    /// Save the private list locator locally (0600) and omit the raw private list URL from stdout.
    #[arg(long)]
    pub save: bool,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct WithdrawAppArgs {
    /// Owned app whose releases should stop being eligible for this interface.
    pub app_id: String,
    #[arg(long, value_parser = ["dev", "prod"])]
    pub env: Option<String>,
    #[arg(long)]
    pub api_key: Option<String>,
    #[arg(long)]
    pub registry_url: Option<String>,
    /// Exact registry channel to withdraw from.
    #[arg(long)]
    pub channel: String,
    /// Exact app API interface. Without `--version`, every version on this interface is withdrawn.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    pub api_version: u32,
    /// Optional single app version to yank without withdrawing other versions on this interface.
    #[arg(long, value_name = "VERSION")]
    pub version: Option<String>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
#[group(required = true, multiple = false)]
pub(crate) struct RevokeTargetArgs {
    /// Revoke one published `app_version`.
    #[arg(long, value_name = "VERSION")]
    pub version: Option<String>,
    /// Revoke one exact git commit `sha`.
    #[arg(long, value_name = "SHA")]
    pub sha: Option<String>,
    /// Revoke all releases signed by one delegated CI key (base64 Ed25519 pubkey).
    #[arg(long, value_name = "PUBKEY")]
    pub delegate_key: Option<String>,
    /// Revoke all releases signed under one compromised root publisher key (base64 Ed25519 pubkey).
    #[arg(long, value_name = "PUBKEY")]
    pub publisher_key: Option<String>,
}

#[derive(Args, Debug)]
pub(crate) struct RevokeAppArgs {
    /// Owned app whose release or signing key should be revoked.
    pub app_id: String,
    /// Exact registry channel (`stable` or `next`).
    #[arg(long)]
    pub channel: String,
    /// Exact app API interface (defaults to 1).
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..), default_value_t = 1)]
    pub api_version: u32,
    #[command(flatten)]
    pub target: RevokeTargetArgs,
    /// Optional human-readable revocation reason (up to 512 chars).
    #[arg(long, value_name = "TEXT")]
    pub reason: Option<String>,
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

#[derive(Args, Debug)]
pub(crate) struct CatalogSource {
    #[arg(long, value_parser = ["dev", "prod"])]
    pub env: Option<String>,
    #[arg(long)]
    pub channel: Option<String>,
    /// Signed registry index URL, local directory, or saved `private[:<env>[:<account>]]` locator.
    #[arg(long)]
    pub index: Option<String>,
    #[arg(long)]
    pub trust_key: Option<String>,
}

#[derive(Args, Debug, Clone)]
pub(crate) struct AdvisorRegistryArgs {
    /// Registry environment that hosts the signed rank file.
    #[arg(long, value_parser = ["dev", "prod"], default_value = "prod")]
    pub env: String,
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
pub(crate) struct AppNewArgs {
    /// App id for the new checkout directory and `lastdb-app.json`.
    pub app_id: String,
    /// Directory that receives the scaffold. Defaults to `./<app_id>`.
    #[arg(long)]
    pub dir: Option<PathBuf>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum PublishKeyCommand {
    /// Mint a single-token delegated CI publish key bound to this node's publisher key.
    Create {
        /// Optional app id scope so this CI key can only publish one app.
        #[arg(long, value_name = "APP")]
        app: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List delegated CI publish keys for this node's LastDB Cloud account.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Revoke a CI publish key by its `em_...` prefix.
    Revoke {
        prefix: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum AppCommand {
    Status {
        app_id: Option<String>,
        #[arg(long)]
        check: bool,
        #[arg(long)]
        json: bool,
    },
    Rollback {
        app_id: String,
        #[arg(long)]
        json: bool,
    },
    /// Start a command of an installed app on the app socket.
    Run {
        app_id: String,
        command: String,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<std::ffi::OsString>,
    },
    /// Place an installed app's schemas in the database selected by --db.
    Prepare {
        app_id: String,
        /// Also confirm this installed command exists.
        #[arg(long)]
        command: Option<String>,
    },
    Publish(PublishArgs),
    /// Manage delegated CI publish keys bound to this node's publisher key.
    PublishKey {
        #[command(subcommand)]
        action: PublishKeyCommand,
    },
    /// Install an app from a checkout (a directory with `lastdb-app.json`) on a `lastdb dev` node. No registry.
    DevInstall(super::super::dev::InstallArgs),
    /// Show an app you own in the registry, including its private list location.
    Show(OwnerAppArgs),
    /// Inspect a public app's signed registry listing and optional rank score.
    Info(AppInfoArgs),
    /// Withdraw registry releases of one owned channel/API interface (or one `--version`). Installed apps stay.
    Withdraw(WithdrawAppArgs),
    /// Submit a root-signed revocation for a compromised app version, commit, or signing key.
    Revoke(RevokeAppArgs),
    /// Rotate an owned app's root publisher key with a signed continuity handoff.
    RotateKey(RotateKeyArgs),
    List {
        #[arg(value_name = "APP")]
        app_id: Option<String>,
        #[arg(long, requires = "app_id")]
        catalog_entry: bool,
        #[command(flatten)]
        source: CatalogSource,
        #[arg(long)]
        json: bool,
    },
    Install {
        #[arg(required = true)]
        app_ids: Vec<String>,
        #[command(flatten)]
        source: CatalogSource,
        /// Refuse this app anywhere in the selected dependency closure. Repeat for multiple apps.
        #[arg(long, value_name = "APP")]
        exclude_app: Vec<String>,
        #[arg(long)]
        accept_install: bool,
        /// Approve exactly the displayed dependency upgrade plan. Never read from the environment.
        #[arg(long, value_name = "SHA256")]
        accept_dependency_plan: Option<String>,
        /// Accept a changed publisher key for one installed app. The value must equal
        /// the publisher key of the listing. Never read from the environment.
        #[arg(long, value_name = "PUBLISHER_KEY")]
        accept_publisher: Option<String>,
        #[arg(long)]
        inactive: bool,
        #[arg(long)]
        json: bool,
    },
    Upgrade {
        #[arg(required_unless_present = "all")]
        app_ids: Vec<String>,
        #[arg(long, conflicts_with = "app_ids")]
        all: bool,
        /// Refuse this app anywhere in the selected dependency closure. Repeat for multiple apps.
        #[arg(long, value_name = "APP")]
        exclude_app: Vec<String>,
        #[arg(long)]
        accept_install: bool,
        /// Approve exactly the displayed dependency upgrade plan. Never read from the environment.
        #[arg(long, value_name = "SHA256")]
        accept_dependency_plan: Option<String>,
        /// Accept a changed publisher key for one installed app. The value must equal
        /// the publisher key of the listing. Not with `--all`; never read from the environment.
        #[arg(long, value_name = "PUBLISHER_KEY", conflicts_with = "all")]
        accept_publisher: Option<String>,
        #[command(flatten)]
        source: CatalogSource,
        #[arg(long)]
        json: bool,
    },
    /// Remove one installed app.
    ///
    /// Drops the app's grant and deletes its command links, version directories,
    /// links and receipt. Schemas and records stay; the app data folder stays
    /// unless `--delete-data` is set. A not installed app is an error, except a
    /// later run that only has a grant left. If the node is not running, the
    /// files go and the grant stays: run it again when the node is up. An app
    /// whose install ran `post_install` steps runs its manifest's `uninstall`
    /// steps first; without them it is refused: stop what they started, then
    /// pass `--post-install-stopped`. Prints JSON.
    Remove {
        app_id: String,
        /// Also remove the app data folder. Schemas and records stay.
        #[arg(long)]
        delete_data: bool,
        #[arg(long)]
        post_install_stopped: bool,
        #[arg(long)]
        json: bool,
    },
    /// Review a LastDB app manifest or a standalone schema draft.
    Review(AppReviewArgs),
    /// Plan keys for a draft and print the declaration and app-side key mapping.
    Plan(AppPlanArgs),
    /// Recommend a key layout for the queries a new schema needs.
    Recommend(AppRecommendArgs),
    /// Print the verified signed registry ranking for a channel.
    Rank(AppRankArgs),
    /// Inspect Origin App developer earnings or apply cleared balances as LastDB Cloud billing credits.
    Earnings(AppEarningsArgs),
    /// Scaffold a minimal LastDB app checkout.
    New(AppNewArgs),
}
