//! The frozen commands: the part of the command line that other programs call.
//!
//! An app, an installer, a CI job and another LastDB build run these commands, so their
//! name, arguments, exit codes and `--json` output do not change (contract rule 2 in
//! `scripts/ci/contract_versions.py`). Every other command is for the owner and stays free.
//!
//! [`FROZEN`] marks a command by its path and adds what clap does not know: the exit codes
//! and the type printed as JSON. The arguments are read from the clap definitions of this
//! build, so the list cannot differ from the command line that ships. `lastdb
//! __frozen-commands` prints the list; the `contracts` job of CI writes it into
//! `contracts/snapshots/lastdb-api-surface.json`, and the contracts gate compares it with
//! the base commit.

use clap::{Arg, ArgAction, Command, CommandFactory as _};
use serde::Serialize;

/// The first argument that makes `lastdb` print the frozen list and exit.
pub(crate) const EMIT_ARGUMENT: &str = "__frozen-commands";

/// `(when, type, list, document)`: when the command prints the JSON, the type name, whether
/// it prints a list of that type, and the contract document that holds the type: `owner`,
/// `app`, `cloud`, `home` (the disk format manifest), or `None` for a type that is not in a
/// contract document yet.
type Json = (&'static str, &'static str, bool, Option<&'static str>);

/// `(code, meaning)`. Every command also ends with 2 for a command line that clap refuses.
type Exit = (i32, &'static str);

struct Frozen {
    /// The subcommand names under `lastdb`, separated by one space.
    path: &'static str,
    exits: &'static [Exit],
    json: &'static [Json],
    /// The command replaces itself with another program: after a start that works, the
    /// exit status and the output are that program's.
    passes_through: bool,
}

const OK: Exit = (0, "done");
const FAILED: Exit = (1, "failed; the reason is on stderr");
const NO_APP: Exit = (3, "no app of that name");
const PLAIN: &[Exit] = &[OK, FAILED];
const WITH_APP: &[Exit] = &[OK, FAILED, NO_APP];
const UPGRADE: &[Exit] = &[
    (0, "upgraded, or already current"),
    (1, "failed before the upgrade began"),
    (2, "refused before any change"),
    (3, "rolled back"),
    (4, "needs a human"),
    (5, "busy: another upgrade holds the lock"),
];
const SERVICE: &[Exit] = &[
    OK,
    (1, "failed before the service was touched"),
    (2, "refused before any change"),
    (4, "needs a human"),
    (5, "busy: another upgrade holds the lock"),
];
/// A step reports its own failure as `ok: false` in the reply and still ends with 0.
const STEP: &[Exit] = &[(0, "the reply was printed"), (1, "no reply")];
const OUTCOME: Json = ("--json", "UpgradeOutcomeJson", false, Some("owner"));
const STEP_REPLY: &[Json] = &[("always", "UpgradeStepReply", false, Some("home"))];

const fn plain(path: &'static str, json: &'static [Json]) -> Frozen {
    Frozen {
        path,
        exits: PLAIN,
        json,
        passes_through: false,
    }
}

const fn with(path: &'static str, exits: &'static [Exit], json: &'static [Json]) -> Frozen {
    Frozen {
        path,
        exits,
        json,
        passes_through: false,
    }
}

const fn passes(path: &'static str) -> Frozen {
    Frozen {
        path,
        exits: &[(1, "the program did not start")],
        json: &[],
        passes_through: true,
    }
}

const FROZEN: &[Frozen] = &[
    with(
        "setup",
        WITH_APP,
        &[("--json", "SetupJson", false, Some("owner"))],
    ),
    with(
        "status",
        &[(0, "the node is running"), (1, "the node is not running")],
        &[("--json", "CliStatusJson", false, Some("owner"))],
    ),
    plain(
        "ops",
        &[
            ("--json", "CliOpsJson", false, Some("owner")),
            ("--json --since", "CliOpsSinceJson", false, Some("owner")),
        ],
    ),
    plain("read", &[("always", "ReadReply", false, Some("app"))]),
    plain("write", &[("always", "WriteReply", false, Some("app"))]),
    with(
        "app status",
        &[OK, (1, "failed, or an app is not healthy")],
        &[(
            "--json, or stdout is not a terminal and --table is absent",
            "StatusRow",
            true,
            None,
        )],
    ),
    with(
        "app install",
        WITH_APP,
        &[("always", "ManagedAppReceiptFile", true, Some("home"))],
    ),
    plain("app upgrade", &[("--json", "UpgradeRow", true, None)]),
    plain(
        "app rollback",
        &[("always", "ManagedAppReceiptFile", false, Some("home"))],
    ),
    plain(
        "app remove",
        &[("always", "AppRemoveJson", false, Some("owner"))],
    ),
    passes("app run"),
    plain("app prepare", &[]),
    with(
        "app publish",
        WITH_APP,
        &[
            ("always", "AppPublishJson", false, Some("owner")),
            ("--check --json", "PublishCheckSummary", false, None),
            ("--dry-run --json", "PreviewSummary", false, None),
        ],
    ),
    plain("app review", &[("--json", "SchemaFindings", true, None)]),
    with(
        "app list",
        WITH_APP,
        &[
            (
                "--json",
                "VersionedInterfaceListDoc",
                false,
                Some("cloud"),
            ),
            (
                "APP --json, or APP --catalog-entry",
                "VersionedInterfaceListEntry",
                false,
                Some("cloud"),
            ),
        ],
    ),
    with(
        "app show",
        WITH_APP,
        &[("--json", "AppShowSummary", false, None)],
    ),
    plain(
        "app skills list",
        &[
            ("APP --json", "AppSkillsJson", false, Some("owner")),
            ("--json", "AppSkillsJson", true, Some("owner")),
        ],
    ),
    plain(
        "app skills show",
        &[("--json", "AppSkillShowJson", false, Some("owner"))],
    ),
    with(
        "upgrade",
        UPGRADE,
        &[
            OUTCOME,
            (
                "--status --json, the first line",
                "UpgradeStatusJson",
                false,
                Some("owner"),
            ),
        ],
    ),
    with(
        "upgrade step probe",
        STEP,
        &[("always", "UpgradeProbe", false, Some("home"))],
    ),
    with("upgrade step before", STEP, STEP_REPLY),
    with("upgrade step after", STEP, STEP_REPLY),
    with("upgrade step cancel-stop", STEP, STEP_REPLY),
    with("service install", SERVICE, &[OUTCOME]),
    with("service restart", SERVICE, &[OUTCOME]),
    with(
        "pair qr",
        &[OK, (1, "failed, or the code expired")],
        &[
            (
                "--json, the first line",
                "PairQrLineJson",
                false,
                Some("owner"),
            ),
            (
                "--json without --no-wait, the second line",
                "PairQrDoneJson",
                false,
                Some("owner"),
            ),
        ],
    ),
    passes("dev"),
];

#[derive(Serialize)]
struct ArgOut {
    /// `--long` for a flag or an option, `<id>` for a positional argument.
    name: String,
    /// `flag` (takes no value), `option` (takes a value) or `positional`.
    kind: &'static str,
    /// The place of a positional argument, from 1.
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<usize>,
    required: bool,
    multiple: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    values: Vec<String>,
}

#[derive(Serialize)]
struct ExitOut {
    code: i32,
    meaning: &'static str,
}

#[derive(Serialize)]
struct JsonOut {
    when: &'static str,
    #[serde(rename = "type")]
    name: &'static str,
    list: bool,
    document: Option<&'static str>,
}

#[derive(Serialize)]
struct CommandOut {
    program: &'static str,
    path: String,
    args: Vec<ArgOut>,
    exit_codes: Vec<ExitOut>,
    json: Vec<JsonOut>,
    passes_through: bool,
}

#[derive(Serialize)]
struct FrozenList {
    /// The exit status of a command line that the parser refuses, for every command.
    usage_error_exit_code: i32,
    /// The arguments of `lastdb` itself, given before the subcommand.
    global_args: Vec<ArgOut>,
    commands: Vec<CommandOut>,
}

fn arg_out(arg: &Arg) -> ArgOut {
    let takes_value = arg.get_action().takes_values();
    let (name, kind) = match arg.get_long() {
        Some(long) if takes_value => (format!("--{long}"), "option"),
        Some(long) => (format!("--{long}"), "flag"),
        None => (format!("<{}>", arg.get_id()), "positional"),
    };
    ArgOut {
        name,
        kind,
        index: arg.get_index(),
        required: arg.is_required_set(),
        multiple: matches!(arg.get_action(), ArgAction::Append),
        values: if takes_value {
            arg.get_possible_values()
                .iter()
                .map(|value| value.get_name().to_owned())
                .collect()
        } else {
            Vec::new()
        },
    }
}

/// The arguments of one command that a caller can give, sorted by name. The help and the
/// version flags, and hidden arguments, are not part of the promise.
fn args_of(command: &Command) -> Vec<ArgOut> {
    let mut args: Vec<ArgOut> = command
        .get_arguments()
        .filter(|arg| !arg.is_hide_set() && !matches!(arg.get_id().as_str(), "help" | "version"))
        .map(arg_out)
        .collect();
    args.sort_by(|a, b| a.name.cmp(&b.name));
    args
}

fn command_out(root: &Command, frozen: &Frozen) -> Result<CommandOut, String> {
    let mut command = root;
    for name in frozen.path.split(' ') {
        command = command.find_subcommand(name).ok_or_else(|| {
            format!(
                "the frozen command 'lastdb {}' is not in the command line: no '{name}'",
                frozen.path
            )
        })?;
    }
    Ok(CommandOut {
        program: "lastdb",
        path: frozen.path.to_owned(),
        args: args_of(command),
        exit_codes: frozen
            .exits
            .iter()
            .map(|&(code, meaning)| ExitOut { code, meaning })
            .collect(),
        json: frozen
            .json
            .iter()
            .map(|&(when, name, list, document)| JsonOut {
                when,
                name,
                list,
                document,
            })
            .collect(),
        passes_through: frozen.passes_through,
    })
}

/// `lastdbd --accepted-home-format`: the updater of another build runs it. The daemon is
/// another program, so its one frozen flag is written here; the `contracts` job runs it.
fn daemon_flag() -> CommandOut {
    CommandOut {
        program: "lastdbd",
        path: "--accepted-home-format".to_owned(),
        args: Vec::new(),
        exit_codes: vec![
            ExitOut {
                code: 0,
                meaning: "the node marker bytes this build opens are on stdout",
            },
            ExitOut {
                code: 1,
                meaning: "failed",
            },
        ],
        json: Vec::new(),
        passes_through: false,
    }
}

/// The frozen list as pretty JSON, commands sorted by program and path.
pub(crate) fn frozen_list_json() -> Result<String, String> {
    let mut root = super::Cli::command();
    root.build();
    let mut commands = FROZEN
        .iter()
        .map(|frozen| command_out(&root, frozen))
        .collect::<Result<Vec<_>, _>>()?;
    commands.push(daemon_flag());
    commands.sort_by(|a, b| (a.program, &a.path).cmp(&(b.program, &b.path)));
    let list = FrozenList {
        usage_error_exit_code: 2,
        global_args: args_of(&root),
        commands,
    };
    serde_json::to_string_pretty(&list).map_err(|error| error.to_string())
}
