//! Declarative Clap schema definitions for the `lastdb` CLI.

use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

#[path = "cli_defs/cloud.rs"]
mod cloud;

pub(super) use cloud::*;

#[derive(Subcommand, Debug)]
pub(crate) enum AdminCommand {
    #[command(subcommand)]
    Storage(AdminStorageCommand),
    #[command(subcommand)]
    Backup(AdminBackupCommand),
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
    Init(BackupInitArgs),
    RecoverCredentialsHome(RecoverCredentialsArgs),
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
    #[arg(long)]
    pub registry_url: Option<String>,
    #[arg(long)]
    pub channel: Option<String>,
    #[arg(long, conflicts_with_all = ["key_file", "api_key", "registry_url"])]
    pub prepare: Option<PathBuf>,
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
    #[command(subcommand)]
    Share(ShareCommand),
    #[command(subcommand)]
    Db(DatabaseCommand),
    #[command(subcommand)]
    Admin(AdminCommand),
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
    GetKeys(RecordListArgs),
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
    Create {
        name: String,
        #[arg(long)]
        json: bool,
    },
    List {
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
    Publish(PublishArgs),
    /// Install an app from a checkout (a directory with `lastdb-app.json`) on a `lastdb dev` node. No registry.
    DevInstall {
        dir: PathBuf,
    },
    /// Show an app you own in the registry, including its private list location.
    Show(OwnerAppArgs),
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
    Upgrade {
        #[arg(required_unless_present = "all")]
        app_ids: Vec<String>,
        #[arg(long, conflicts_with = "app_ids")]
        all: bool,
        #[arg(long)]
        accept_install: bool,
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
    /// Drops the app's grant and deletes the command links this app installed,
    /// every version directory, the current and previous links, and the install
    /// receipt. Schemas and records stay. The app data folder stays unless
    /// `--delete-data` is set. There is no flag that deletes schemas or records.
    /// An app that is not installed is an error, except a later run that only
    /// has a grant left to drop. If the node is not running, the files are still
    /// removed and the command says the grant was not. Run it again when the
    /// node is up. An app whose install ran `post_install` steps is refused:
    /// the manifest has no uninstall step, and the command cannot stop what
    /// those steps started. Stop it yourself, then add `--post-install-stopped`.
    /// The flag is your statement that it is stopped; the command does not
    /// check it. Prints JSON.
    Remove {
        app_id: String,
        /// Also remove the app data folder. Schemas and records stay.
        #[arg(long)]
        delete_data: bool,
        /// Say that you stopped what the app's `post_install` steps started, so
        /// the removal goes ahead. The command does not check this.
        #[arg(long)]
        post_install_stopped: bool,
        #[arg(long)]
        json: bool,
    },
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
    },
    /// Sweep the relay storage of a database of this node, where its key may,
    /// now: the relay drops every entry the newest snapshot covers and every stored file
    /// that the snapshot and the entries after it do not name.
    Reclaim {
        /// The id or the name of a database of this node. Defaults to the default database.
        #[arg(long)]
        database: Option<String>,
        /// Return after the sweep, and print what the relay dropped and what it holds.
        #[arg(long)]
        wait: bool,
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
    /// Make an open read link for one shareable database (local; no ExeMem).
    Link {
        /// Database id or name.
        database: String,
    },
}
