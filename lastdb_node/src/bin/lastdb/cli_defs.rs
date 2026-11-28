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
}

#[derive(Subcommand, Debug)]
pub(crate) enum AdminStorageCommand {
    Cleanup {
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
    #[command(subcommand)]
    Backup(BackupCommand),
    #[command(subcommand)]
    Cloud(CloudAccountCommand),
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
    /// Install, or take over, the service that runs `<home>/current/lastdbd`.
    #[command(subcommand)]
    Service(super::upgrade::ServiceCommand),
}

#[derive(Subcommand, Debug)]
pub(super) enum DatabaseCommand {
    Create {
        name: String,
        #[arg(long)]
        private: bool,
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
    /// the manifest has no uninstall step. Prints JSON.
    Remove {
        app_id: String,
        /// Also remove the app data folder. Schemas and records stay.
        #[arg(long)]
        delete_data: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum BackupCommand {
    Connect(BackupConnectArgs),
    Restore(BackupRestoreArgs),
    /// Take a snapshot of the personal database now and name it on the relay.
    Snapshot {
        /// `personal` or its database id. Defaults to the personal database.
        #[arg(long)]
        database: Option<String>,
        /// Return after the snapshot entry is on the relay.
        #[arg(long)]
        wait: bool,
    },
    /// Sweep the relay storage of the personal database now: the relay drops every stored
    /// file that the newest snapshot and the entries after it do not name.
    Reclaim {
        /// `personal` or its database id. Defaults to the personal database.
        #[arg(long)]
        database: Option<String>,
        /// Return after the sweep, and print what the relay dropped and what it holds.
        #[arg(long)]
        wait: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum ShareCommand {
    /// Register a database or manage the current node's scoped relay permissions.
    #[command(subcommand)]
    Relay(RelayPermissionsCommand),
    /// Sign a relay permission update using this home's node identity.
    SignPermissions {
        /// JSON permission update with the database ID and expected policy revision.
        config: PathBuf,
        /// New path for the forwardable signed update.
        #[arg(long)]
        out: PathBuf,
    },
    /// Verify a signed relay permission update against a known database and authority.
    VerifyPermissions {
        /// Owner-signed permission update.
        signed: PathBuf,
        #[arg(long)]
        database_id: String,
        #[arg(long)]
        owner_key: String,
    },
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
    /// Show the write lease of a database, or set or clear the lease length of
    /// one you publish. With no option it shows the lease this node holds.
    Lease {
        /// Database id or name.
        database: String,
        /// Lease length to set, from 10s to 90d: a number and s, m, h or d (`24h`).
        #[arg(long, conflicts_with = "clear")]
        length: Option<String>,
        /// Stop signing new leases. A lease already signed runs to its end.
        #[arg(long)]
        clear: bool,
    },
}
