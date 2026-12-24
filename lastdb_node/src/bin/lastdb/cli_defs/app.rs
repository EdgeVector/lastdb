//! App subcommands for the `lastdb` CLI.

use super::relations::LinkedArg as _;
use super::{AppNewArgs, AppRecommendArgs, AppReviewArgs, AppSearchArgs};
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
    /// Start or resume Stripe Connect payout onboarding, or open the Express Dashboard when ready.
    PayoutSetup {
        /// Machine-readable output.
        #[arg(long)]
        json: bool,
    },
    /// Pay out cleared earnings as a Stripe Connect cash transfer (US, minimum $50.00 / 5000¢).
    Payout {
        /// Exact amount in USD cents (>= 5000). Defaults to all available cleared cents.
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
    /// Write the unsigned declaration to FILE without publishing. With --json also print it.
    #[arg(long, value_name = "FILE", conflicts_with_all = ["key_file", "api_key", "publish_key", "registry_url"])]
    pub prepare: Option<PathBuf>,
    /// Validate the checkout declaration and registry install plan locally.
    #[arg(long, conflicts_with_all = ["prepare", "key_file", "api_key", "publish_key", "registry_url"])]
    pub dry_run: bool,
    /// Run every local step of a publish (checkout, manifest, node versions, publisher key,
    /// account, ownership read, tarball, signature), print the listing it would sign, and
    /// send nothing. Exits non-zero when a check fails.
    #[arg(long, conflicts_with_all = ["prepare", "dry_run"])]
    pub check: bool,
    /// Send only the app profile of the manifest (display name, category, tags, skills).
    /// Not with --prepare, --dry-run or --check.
    #[arg(long)]
    pub profile_only: bool,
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
    #[arg(long, alias = "app-api-version", value_parser = clap::value_parser!(u32).range(1..))]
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
    /// Exact registry channel (`stable` or `next`). Defaults to `next` for release targets, or both `next` and `stable` for key targets.
    #[arg(long)]
    pub channel: Option<String>,
    /// Exact app API interface (defaults to 1).
    #[arg(long, alias = "app-api-version", value_parser = clap::value_parser!(u32).range(1..), default_value_t = 1)]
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
    /// Revoke a CI publish key by its prefix, as `lastdb app publish-key list` prints it.
    Revoke {
        prefix: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum AppCommand {
    /// Show installed apps. A terminal gets a table; a pipe gets JSON.
    Status {
        app_id: Option<String>,
        #[arg(long)]
        check: bool,
        /// Print the full JSON object (`{"items": [...]}`), whatever the output is.
        #[arg(long, conflicts_with = "table")]
        json: bool,
        /// Print the table, even when the output is not a terminal.
        #[arg(long)]
        table: bool,
        /// Table only: do not look up the signed registry listing.
        #[arg(long)]
        offline: bool,
    },
    /// Switch an installed app back to the version it ran before its last upgrade.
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
    /// Keep installed apps' background followers running (started by lastdbd).
    #[command(hide = true)]
    Supervise,
    /// Place an installed app's schemas in the database selected by --db.
    Prepare {
        app_id: String,
        /// Also confirm this installed command exists.
        #[arg(long)]
        command: Option<String>,
    },
    /// Publish an app release to the signed registry.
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
    /// Search public apps in the signed registry catalog.
    Search(AppSearchArgs),
    /// Recommend public apps that go with the apps installed on this machine.
    Recommend(AppRecommendArgs),
    /// Rate an installed app from 1 to 5 stars with this node's LastDB Cloud account. One rating
    /// for each account; a later one replaces it. The store publishes totals only.
    Rate(RateAppArgs),
    /// Discover and read an app's versioned agent instructions.
    Skills {
        #[command(subcommand)]
        action: AppSkillsCommand,
    },
    /// Withdraw registry releases of one owned channel/API interface (or one `--version`). Installed apps stay.
    Withdraw(WithdrawAppArgs),
    /// Submit a root-signed revocation for a compromised app version, commit, or signing key.
    Revoke(RevokeAppArgs),
    /// Rotate an owned app's root publisher key with a signed continuity handoff.
    RotateKey(RotateKeyArgs),
    /// List installed apps, or the registry versions of one app.
    List {
        #[arg(value_name = "APP")]
        app_id: Option<String>,
        #[arg(long, contract_requires = "app_id")]
        catalog_entry: bool,
        #[command(flatten)]
        source: CatalogSource,
        #[arg(long)]
        json: bool,
    },
    /// Install apps from the signed registry (or from a local checkout) and their dependencies.
    Install {
        #[arg(contract_required_unless = "from_checkout")]
        app_ids: Vec<String>,
        /// Install an unlisted app directly from a local checkout directory.
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with_all = [
                "app_ids",
                "index",
                "channel",
                "env",
                "trust_key",
                "accept_publisher",
            ]
        )]
        from_checkout: Option<PathBuf>,
        #[command(flatten)]
        source: CatalogSource,
        /// Refuse this app anywhere in the selected dependency closure. Repeat for multiple apps.
        #[arg(long, value_name = "APP")]
        exclude_app: Vec<String>,
        /// Accept the install steps of the named apps on their first install, or
        /// retry a release held after a rollback. Upgrades of installed apps and
        /// all dependencies apply automatically, without approval.
        #[arg(long)]
        accept_install: bool,
        /// Accept a changed publisher key for one installed app. The value must equal
        /// the publisher key of the listing. Never read from the environment.
        #[arg(long, value_name = "PUBLISHER_KEY")]
        accept_publisher: Option<String>,
        #[arg(long)]
        inactive: bool,
        #[arg(long)]
        json: bool,
    },
    /// Upgrade installed apps to their newest registry release.
    Upgrade {
        #[arg(contract_required_unless = "all")]
        app_ids: Vec<String>,
        #[arg(long, conflicts_with = "app_ids")]
        all: bool,
        /// Refuse this app anywhere in the selected dependency closure. Repeat for multiple apps.
        #[arg(long, value_name = "APP")]
        exclude_app: Vec<String>,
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
    /// Inspect Origin App developer earnings, apply bill credits, or request Stripe Connect cash payouts.
    Earnings(AppEarningsArgs),
    /// Scaffold a minimal LastDB app checkout.
    New(AppNewArgs),
}

#[derive(Subcommand, Debug)]
pub(crate) enum AppSkillsCommand {
    /// List skills from one installed release, or discover skills from all active apps.
    List {
        app_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Read one skill from the installed release.
    Show {
        app_id: String,
        skill: String,
        #[arg(long)]
        json: bool,
    },
    /// List skills from a verified registry release without installing it.
    Catalog {
        app_id: String,
        #[command(flatten)]
        source: CatalogSource,
        #[arg(long)]
        json: bool,
    },
}
