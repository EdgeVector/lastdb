//! Explicit cloud connection, payment, developer-key, and signed restore commands.
use super::relations::LinkedArg as _;
use super::*;

#[derive(Subcommand, Debug)]
pub(crate) enum CloudAccountCommand {
    /// Control background sync on this home. Subscription and cloud copies are independent.
    Sync {
        #[arg(value_parser = ["on", "off"])]
        mode: String,
        /// Also open the billing management flow to cancel a subscription.
        #[arg(long)]
        manage_subscription: bool,
    },
    /// List cloud backups owned by this account or manage their deletion.
    Databases(CloudDatabasesArgs),
    /// Inspect or manage the pseudonymous Stripe subscription for this home.
    #[command(subcommand)]
    Payment(CloudPaymentCommand),
    /// Create, list, or revoke developer API keys for this home's cloud account.
    #[command(subcommand)]
    DeveloperKey(CloudDeveloperKeyCommand),
}

#[derive(Subcommand, Debug)]
pub(crate) enum CloudCommand {
    #[command(flatten)]
    Backup(BackupCommand),
    #[command(flatten)]
    Account(CloudAccountCommand),
}

#[derive(Subcommand, Debug)]
pub(crate) enum CloudPaymentCommand {
    /// Query current cloud subscription status without exposing customer details.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Create or resume a hosted Stripe Checkout session for this home.
    Checkout {
        /// Attribute the $1/month Origin App share to an installed registry app.
        #[arg(long, value_name = "APP_ID", conflicts_with = "no_origin_app")]
        origin_app: Option<String>,
        /// Do not attribute an Origin App on this checkout.
        #[arg(long, conflicts_with = "origin_app")]
        no_origin_app: bool,
        #[arg(long)]
        json: bool,
    },
    /// Open a hosted Stripe Billing Portal session for this home's subscription.
    Portal {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum CloudDeveloperKeyCommand {
    /// Mint a new developer API key (requires an active paid cloud subscription).
    Create {
        /// Save the key atomically to `<home>/developer-api-key` (0600) and omit the raw key from stdout.
        #[arg(long)]
        save: bool,
        #[arg(long)]
        json: bool,
    },
    /// List developer API keys for this cloud account (excludes device sync keys).
    List {
        #[arg(long)]
        json: bool,
    },
    /// Revoke an active developer API key by its prefix, as `lastdb cloud developer-key list` prints it.
    Revoke {
        prefix: String,
        #[arg(long)]
        json: bool,
    },
}

/// Build a credentials-only home from an identity seed on standard input. The home registers
/// with a device id derived from the seed, so a rebuild replaces the device key of the
/// earlier build of the same identity. Do not run two builds of one identity at one time.
#[derive(Args, Debug)]
pub(crate) struct RecoverCredentialsArgs {
    #[arg(long)]
    pub(crate) into: PathBuf,
    #[arg(long, value_parser = ["dev", "prod"])]
    pub(crate) env: String,
    #[arg(long)]
    pub(crate) expected_user_hash: String,
    #[arg(long, required = true)]
    pub(crate) identity_seed_stdin: bool,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct BackupInitArgs {
    #[arg(long)]
    pub(crate) into: PathBuf,
    #[arg(long)]
    pub(crate) recovery_phrase_out: PathBuf,
    #[arg(long, default_value = "dev", value_parser = ["dev", "prod"])]
    pub(crate) env: String,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct BackupConnectArgs {
    /// Shorthand for `--env dev`.
    #[arg(long, conflicts_with_all = ["env", "existing"])]
    pub(crate) dev: bool,
    #[arg(long, conflicts_with = "dev", contract_requires = "api_key_stdin")]
    pub(crate) existing: bool,
    #[arg(long, value_parser = ["dev", "prod"], conflicts_with = "dev")]
    pub(crate) env: Option<String>,
    #[arg(long, contract_requires = "existing")]
    pub(crate) api_key_stdin: bool,
    #[arg(long, contract_requires = "existing")]
    pub(crate) expected_user_hash: Option<String>,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct BackupRestoreArgs {
    /// Restore databases from the recovery phrase on stdin. The phrase gives the node key
    /// and, with a database id, the read key of every database this node made. The
    /// command finds every device stream on the relay by itself.
    #[arg(long, required = true)]
    pub(crate) recovery_phrase_stdin: bool,
    /// Recover only the default private database from direct R2 with --env dev.
    #[cfg(feature = "direct-r2-dev")]
    #[arg(long, value_parser = ["r2"], conflicts_with_all = ["relay_url", "databases"])]
    pub(crate) sync_mode: Option<String>,
    /// Select this database (64 hex characters) besides the default. Repeat for several.
    /// Without this option, restore all owned databases listed by the relay, with a personal snapshot fallback on older relays.
    #[arg(long = "database")]
    pub(crate) databases: Vec<String>,
    /// Relay origin override. Conflicts with `--env`.
    #[arg(long)]
    pub(crate) relay_url: Option<String>,
    /// Cloud environment (`prod` or `dev`). Defaults to `prod` when no `--relay-url`, `LASTDB_RELAY_URL`, or saved credentials apply.
    #[arg(long, value_parser = ["dev", "prod"], conflicts_with = "relay_url")]
    pub(crate) env: Option<String>,
    /// A home that does not exist yet. It signs on a new device stream.
    #[arg(long)]
    pub(crate) into: PathBuf,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Subcommand, Debug)]
pub(crate) enum BackupCommand {
    /// Connect this home to LastDB Cloud using its node identity.
    Connect(BackupConnectArgs),
    /// Restore your databases into a new home using the recovery phrase.
    Restore(BackupRestoreArgs),
    /// Take a snapshot of a database of this node now and name it on the relay. The node
    /// asks what its key may do in that database, and refuses where it may not publish one.
    Snapshot {
        /// The id or the name of a database of this node. Defaults to the default database.
        #[arg(long)]
        database: Option<String>,
        /// Return after the snapshot entry is on the relay.
        #[arg(long)]
        wait: bool,
        /// For a home copied with `lastdb home` only: erase the old home's copy on the relay
        /// first, then publish this home's first snapshot. The old copy cannot come back.
        #[arg(long)]
        erase_old_backup: bool,
    },
    /// Sweep the relay storage of a database of this node, where its key may,
    /// now: the relay drops every entry the newest snapshot covers and every stored file
    /// that the snapshot and the entries after it do not name.
    Sweep {
        /// The id or the name of a database of this node. Defaults to the default database.
        #[arg(long)]
        database: Option<String>,
        /// Return after the sweep, and print what the relay dropped and what it holds.
        #[arg(long)]
        wait: bool,
    },
}

#[derive(Args, Debug)]
pub(crate) struct CloudDatabasesArgs {
    /// Schedule permanent cloud deletion after 30 days. Local data stays.
    #[arg(long, conflicts_with = "cancel_delete", contract_requires = "confirm")]
    pub(crate) delete: Option<String>,
    /// Repeat the exact database id for deletion.
    #[arg(long, contract_requires = "delete")]
    pub(crate) confirm: Option<String>,
    /// Withdraw a pending owner deletion before cleanup starts.
    #[arg(long)]
    pub(crate) cancel_delete: Option<String>,
    #[arg(long)]
    pub(crate) json: bool,
}
