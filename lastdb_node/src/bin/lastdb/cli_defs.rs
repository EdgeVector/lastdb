//! Declarative Clap schema definitions for the `lastdb` CLI.

use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

#[path = "cli_defs/advisor.rs"]
mod advisor;
#[path = "cli_defs/app.rs"]
mod app;
#[path = "cli_defs/cloud.rs"]
mod cloud;

pub(crate) use advisor::*;
pub(crate) use app::*;
pub(super) use cloud::*;

#[derive(Subcommand, Debug)]
pub(crate) enum AdminCommand {
    /// Clean up the storage of a database on this node.
    #[command(subcommand)]
    Storage(AdminStorageCommand),
    /// Set up or recover the cloud backup credentials of this home.
    #[command(subcommand)]
    Backup(AdminBackupCommand),
    /// Check or rebuild the alternate-key index of the schemas on this node.
    #[command(subcommand)]
    AlternateKeys(AdminAlternateKeysCommand),
}

#[derive(Subcommand, Debug)]
pub(crate) enum AdminStorageCommand {
    /// Clean the store of one database of this node: the default one, or the one
    /// `--database` names.
    Cleanup {
        /// The id or the name of a database of this node. Defaults to the default database.
        #[arg(long)]
        database: Option<String>,
        #[arg(long)]
        status: bool,
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value_t = 600, value_parser = clap::value_parser!(u64).range(1..=86400))]
        timeout: u64,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args, Debug)]
pub(crate) struct AlternateIndexArgs {
    /// The id or the name of a database of this node. Defaults to the default database.
    #[arg(long)]
    pub database: Option<String>,
    /// One schema. Defaults to every schema that declares alternate keys.
    #[arg(long)]
    pub schema: Option<String>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Subcommand, Debug)]
pub(crate) enum AdminAlternateKeysCommand {
    /// Compare the alternate-key index of each schema with its records. Changes nothing.
    /// Exits 1 when a row is missing, has no record, or does not match its record.
    Check(AlternateIndexArgs),
    /// Make the alternate-key index of each schema match its records. Safe to run again.
    Rebuild(AlternateIndexArgs),
}

#[derive(Subcommand, Debug)]
pub(crate) enum AdminBackupCommand {
    /// Create the cloud backup credentials of this home.
    Init(BackupInitArgs),
    /// Recover the cloud backup credentials of a home from its recovery phrase.
    RecoverCredentialsHome(RecoverCredentialsArgs),
}

#[derive(Args, Debug)]
pub(crate) struct RecordListArgs {
    pub schema: String,
    #[arg(long)]
    pub key_hash: Option<String>,
    #[arg(long, default_value_t = 100)]
    pub limit: usize,
    #[arg(long)]
    pub cursor: Option<String>,
    #[arg(long)]
    pub json: bool,
}

#[derive(Parser, Debug)]
#[command(name = "lastdb", about = "Tiny LastDB control CLI for LastDB Mini", version = env!("FOLDDB_BUILD_VERSION"))]
pub(super) struct Cli {
    #[arg(long)]
    pub(super) data_dir: Option<PathBuf>,
    #[arg(long, value_name = "ID_OR_NAME")]
    pub(super) db: Option<String>,
    #[command(subcommand)]
    pub(super) command: Option<Command>,
}

#[derive(Subcommand, Debug)]
pub(super) enum Command {
    /// Start or reuse your local database. Optionally install a signed registry app.
    Setup(crate::setup::SetupArgs),
    /// Compatibility spelling for cloud backup and recovery commands.
    #[command(subcommand)]
    Backup(BackupCommand),
    /// Connect to LastDB Cloud, manage backups, and handle billing and developer keys.
    #[command(subcommand)]
    Cloud(CloudCommand),
    /// Inspect this home's cryptographic identity and recovery phrase.
    #[command(subcommand)]
    Identity(crate::identity_cmds::IdentityCommand),
    /// Pair a phone with this node (`lastdb pair qr`), or a device that shows a code.
    ///
    /// `pair qr` is the owner's command and needs no flag. The other pairing
    /// commands are off unless `LASTDB_PAIRING=1`. None opens the app socket.
    #[command(subcommand)]
    Pair(crate::pair_cmds::PairCommand),
    /// Enable, disable, or inspect opt-in crash reports and the anonymous usage counts.
    #[command(subcommand)]
    Telemetry(crate::telemetry_cmds::TelemetryCommand),
    /// Share a database: make a link, accept one, and grant, list or end members' access.
    ///
    /// The owner makes a link with `share link`. The other person runs
    /// `share accept` to receive the database. The owner then gives that
    /// person a role with `share grant`, lists who has access with
    /// `share members`, and ends access with `share remove`.
    #[command(subcommand)]
    Share(ShareCommand),
    /// Create and list the databases of this node.
    #[command(subcommand)]
    Db(DatabaseCommand),
    /// Operator tasks: storage cleanup, cloud backup credentials, alternate-key index checks.
    #[command(subcommand)]
    Admin(AdminCommand),
    /// Show whether the node is running, its version, and its cloud sync state.
    Status {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// Show completed requests, by caller and by schema.
    ///
    /// The counts stay in memory. They start at zero when the node starts,
    /// and a backup does not include them. The call table holds at most 256
    /// rows. A further new caller and route counts on `{overflow}` and
    /// `other`. The schema table holds at most 256 rows and folds the same
    /// way. At most 32 unknown paths are kept. A further unknown path keeps
    /// its caller and uses `other`.
    ///
    /// With `--since`, the command reads the ops history files in the node
    /// home instead of asking the daemon. The daemon writes one line a minute
    /// and keeps 14 days, at most 64 MiB. The window sums across restarts.
    Ops {
        /// Sort by request count. The default sort is total time.
        #[arg(long)]
        by_count: bool,
        /// Print the JSON on stdout and nothing else.
        #[arg(long)]
        json: bool,
        /// Show the requests of a recent window from the ops history, such
        /// as `10m`, `24h` or `7d` (units s, m, h, d).
        #[arg(long, value_name = "DURATION")]
        since: Option<String>,
    },
    /// Write one conditional record.
    ///
    /// The request names a file by path. The command does not copy the file,
    /// and the file must stay where it is. On a replace, `"file": null` clears
    /// the record's file. A request with no `file` key sends no file.
    Mutate {
        #[arg(long)]
        request_file: PathBuf,
        #[arg(long)]
        durable: bool,
    },
    /// List the keys of one schema, one page at a time.
    GetKeys(RecordListArgs),
    /// Read one record by key.
    Get {
        schema: String,
        #[arg(long)]
        key_hash: Option<String>,
        #[arg(long)]
        key_range: Option<String>,
        #[arg(long)]
        json: bool,
        /// Folder the node writes the record's file into. A relative path is
        /// resolved to an absolute path. The folder must already exist. This
        /// command does not create it.
        #[arg(long, value_name = "DIR")]
        hydrate: Option<PathBuf>,
    },
    /// Search, install, list, run, upgrade and publish apps from the signed registry.
    #[command(subcommand)]
    App(AppCommand),
    /// Switch this host to a newer LastDB release, safely. The newest release this
    /// install may take, drained, stopped cleanly, started, verified and soaked, with
    /// an automatic rollback.
    Upgrade(super::upgrade::UpgradeArgs),
    /// Run isolated developer nodes and a local relay.
    #[command(disable_help_flag = true)]
    Dev {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<std::ffi::OsString>,
    },
    /// Copy this home into a new home across a home format change: precheck, plan, copy, verify.
    #[command(disable_help_flag = true)]
    Home {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<std::ffi::OsString>,
    },
    #[command(hide = true)]
    DevRelay {
        #[arg(long)]
        store: std::path::PathBuf,
        #[arg(long)]
        port: u16,
    },
    /// Install, or take over, the service that runs `<home>/current/lastdbd`.
    #[command(subcommand)]
    Service(super::upgrade::ServiceCommand),
}

#[derive(Subcommand, Debug)]
pub(super) enum DatabaseCommand {
    /// Create a database with this name on this node.
    Create {
        name: String,
        #[arg(long)]
        json: bool,
    },
    /// List the databases of this node.
    List {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum ShareCommand {
    /// Export this LastDB identity's public contact code.
    Contact {
        /// New path for the public contact file.
        #[arg(long)]
        out: PathBuf,
    },
    /// Verify a contact file against an independently trusted node key.
    VerifyContact {
        contact: PathBuf,
        #[arg(long)]
        recipient_key: String,
    },
    /// Register an open read link as a received database on this node.
    Accept {
        /// Open read link from the publisher (People wraps this in a consent code).
        #[arg(long)]
        link: String,
        /// Optional local database name.
        #[arg(long)]
        name: Option<String>,
    },
    /// Make an open read link for one shareable database (local; LastDB Cloud is not called).
    Link {
        /// Database id or name.
        database: String,
    },
    /// Give one node a role on a database you own (read, submit or write).
    ///
    /// The member is a node key (64 hex characters) or a contact file made by
    /// `share contact`. The node renews the grant each day until `--days` have
    /// passed, then access ends. Run it again to change the role or extend the time.
    Grant {
        /// Database id or name.
        database: String,
        /// Member node key, or the path of its contact file.
        #[arg(long)]
        member: String,
        /// `read` reads; `submit` proposes writes the owner decides; `write` writes directly.
        #[arg(long, default_value = "read", value_parser = ["read", "submit", "write"])]
        role: String,
        /// How many days the node keeps renewing the grant (1 to 366, default 30).
        #[arg(long)]
        days: Option<u64>,
        /// Length of one grant period in seconds (default one day). For CI proofs.
        #[arg(long, hide = true)]
        period_seconds: Option<u64>,
        /// Print the node's reply as JSON.
        #[arg(long)]
        json: bool,
    },
    /// List the members of a database you own, with role, access end and renewal.
    Members {
        /// Database id or name.
        database: String,
        /// Print the node's reply as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Stop renewing a member's grant. Access ends when the current grant ends.
    ///
    /// LastDB cannot end a grant earlier. The command prints the time access ends.
    Remove {
        /// Database id or name.
        database: String,
        /// Member node key, or the path of its contact file.
        #[arg(long)]
        member: String,
        /// Print the result as JSON.
        #[arg(long)]
        json: bool,
    },
}
