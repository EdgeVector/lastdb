//! The frozen commands: the part of the command line that other programs call.
//!
//! An app, an installer, a CI job and another LastDB build run these commands, so their
//! name, arguments, exit codes and `--json` output are listed here. Every other command is
//! for the owner and stays free.
//! lint:file-size-ok one flat table entry per frozen command, no logic
//!
//! [`FROZEN`] marks a command by its path and adds what clap does not know: the exit codes
//! and the type printed as JSON. The arguments are read from the clap definitions of this
//! build, so the list cannot differ from the command line that ships. `lastdb
//! __frozen-commands` prints the list; the `contracts` job of CI writes it into
//! `contracts/snapshots/lastdb-api-surface.json`, and the contracts job checks that the
//! committed list is current.

use super::relations::{name, relations, Relation};
use clap::{Arg, ArgAction, Command, CommandFactory as _};
use serde::Serialize;

/// The first argument that makes `lastdb` print the frozen list and exit.
pub(crate) const EMIT_ARGUMENT: &str = "__frozen-commands";

/// A frozen output and its optional failure schema in the same document.
#[derive(Clone, Copy, Serialize)]
struct JsonOut {
    when: &'static str,
    #[serde(rename = "type")]
    name: &'static str,
    /// The output is `{"items": [<type>, ...]}` (`lastdb_api::cli::CliItems`), never a
    /// top-level array.
    list: bool,
    document: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure_type: Option<&'static str>,
}

const fn output(
    when: &'static str,
    name: &'static str,
    list: bool,
    document: &'static str,
) -> JsonOut {
    JsonOut {
        when,
        name,
        list,
        document,
        failure_type: None,
    }
}

/// `(code, meaning)`. Every command also ends with 2 for a command line that clap refuses, and
/// only then: 2 is never a runtime failure. Under `--json` a failure prints one `ErrorEnvelope`
/// on stdout.
type Exit = (i32, &'static str);

struct Frozen {
    /// The subcommand names under `lastdb`, separated by one space.
    path: &'static str,
    exits: &'static [Exit],
    json: &'static [JsonOut],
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
    (3, "rolled back"),
    (4, "needs a human"),
    (5, "busy: another upgrade holds the lock"),
    (6, "refused before any change"),
];
const SERVICE: &[Exit] = &[
    OK,
    (1, "failed before the service was touched"),
    (4, "needs a human"),
    (5, "busy: another upgrade holds the lock"),
    (6, "refused before any change"),
];
/// A step reports its own failure as `ok: false` in the reply and still ends with 0.
const STEP: &[Exit] = &[(0, "the reply was printed"), (1, "no reply")];
const OUTCOME: JsonOut = output("--json", "UpgradeOutcomeJson", false, "owner");
const STEP_REPLY: &[JsonOut] = &[output("always", "UpgradeStepReply", false, "home")];

const fn plain(path: &'static str, json: &'static [JsonOut]) -> Frozen {
    Frozen {
        path,
        exits: PLAIN,
        json,
        passes_through: false,
    }
}

const fn with(path: &'static str, exits: &'static [Exit], json: &'static [JsonOut]) -> Frozen {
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
        &[output("--json", "SetupJson", false, "owner")],
    ),
    with(
        "status",
        &[(0, "the node is running"), (7, "the node is not running")],
        &[output("--json", "CliStatusJson", false, "owner")],
    ),
    plain(
        "ops",
        &[
            output("--json", "CliOpsJson", false, "owner"),
            output("--json --since", "CliOpsSinceJson", false, "owner"),
        ],
    ),
    plain("mcp", &[]),
    plain("read", &[output("always", "ReadReply", false, "app")]),
    plain("write", &[output("always", "WriteReply", false, "app")]),
    with(
        "app status",
        &[OK, (1, "failed, or an app is not healthy")],
        &[output(
            "--json, or stdout is not a terminal and --table is absent",
            "StatusRow",
            true,
            "owner",
        )],
    ),
    with(
        "app install",
        WITH_APP,
        &[output("always", "InstallReceipt", true, "owner")],
    ),
    plain(
        "app upgrade",
        &[output("--json", "UpgradeRow", true, "owner")],
    ),
    plain(
        "app rollback",
        &[output("always", "InstallReceipt", false, "owner")],
    ),
    plain(
        "app remove",
        &[output("always", "AppRemoveJson", false, "owner")],
    ),
    passes("app run"),
    plain("app prepare", &[]),
    with(
        "app publish",
        WITH_APP,
        &[
            output(
                "without --prepare, --check or --dry-run",
                "AppPublishJson",
                false,
                "owner",
            ),
            output(
                "--prepare FILE --json",
                "AppReleaseStatement",
                false,
                "cloud",
            ),
            output("--check --json", "PublishCheckSummary", false, "owner"),
            JsonOut {
                failure_type: Some(stringify!(PreviewFailed)),
                ..output("--dry-run --json", "PreviewSummary", false, "owner")
            },
        ],
    ),
    plain(
        "app review",
        &[output("--json", "SchemaFindings", true, "owner")],
    ),
    with(
        "app list",
        WITH_APP,
        &[
            output("--json", "VerifiedInterfaceList", false, "cloud"),
            output(
                "APP --json, or APP --catalog-entry",
                "VerifiedListEntry",
                false,
                "cloud",
            ),
        ],
    ),
    with(
        "app show",
        WITH_APP,
        &[output("--json", "AppShowSummary", false, "owner")],
    ),
    plain(
        "app skills list",
        &[
            output("APP --json", "AppSkillsJson", false, "owner"),
            output("--json", "AppSkillsJson", true, "owner"),
        ],
    ),
    plain(
        "app skills show",
        &[output("--json", "AppSkillShowJson", false, "owner")],
    ),
    with(
        "upgrade",
        UPGRADE,
        &[
            OUTCOME,
            output(
                "--status --json, the first line",
                "UpgradeStatusJson",
                false,
                "owner",
            ),
        ],
    ),
    with(
        "upgrade step probe",
        STEP,
        &[output("always", "UpgradeProbe", false, "home")],
    ),
    with("upgrade step before", STEP, STEP_REPLY),
    with("upgrade step after", STEP, STEP_REPLY),
    with("upgrade step cancel-stop", STEP, STEP_REPLY),
    with("service install", SERVICE, &[OUTCOME]),
    with("service restart", SERVICE, &[OUTCOME]),
    with(
        "pair qr",
        &[OK, FAILED, (8, "the code expired")],
        &[
            output("--json, the first line", "PairQrLineJson", false, "owner"),
            output(
                "--json without --no-wait, the second line",
                "PairQrDoneJson",
                false,
                "owner",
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
struct CommandOut {
    program: &'static str,
    path: String,
    args: Vec<ArgOut>,
    relations: Vec<Relation>,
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
    global_relations: Vec<Relation>,
    commands: Vec<CommandOut>,
}

fn arg_out(arg: &Arg) -> ArgOut {
    let takes_value = arg.get_action().takes_values();
    let kind = match arg.get_long() {
        Some(_) if takes_value => "option",
        Some(_) => "flag",
        None => "positional",
    };
    ArgOut {
        name: name(arg),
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
        relations: relations(command)?,
        exit_codes: frozen
            .exits
            .iter()
            .map(|&(code, meaning)| ExitOut { code, meaning })
            .collect(),
        json: frozen.json.to_vec(),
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
        relations: Vec::new(),
        exit_codes: vec![
            ExitOut {
                code: 0,
                meaning: "this build's home format is on stdout: `format=<n>` then `min_reader=<n>`, each with a line feed; it opens a home whose `min_reader` is at most format, and refuses a home whose `writer` is below min_reader",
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
        global_relations: relations(&root)?,
        commands,
    };
    serde_json::to_string_pretty(&list).map_err(|error| error.to_string())
}
