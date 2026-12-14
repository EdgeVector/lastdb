//! Argument relationships for frozen commands. Clap exposes conflicts, but not
//! requires or required_unless_present. Attach those to the very same Arg when
//! setting the parser rule so the emitter never needs a second command list.
use clap::{Arg, Command};
use serde::Serialize;

#[derive(Clone, Debug)]
struct Requirement {
    kind: &'static str,
    target: &'static str,
}
#[derive(Clone, Debug, Default)]
struct Requirements(Vec<Requirement>);
impl clap::builder::ArgExt for Requirements {}

fn record(arg: Arg, kind: &'static str, target: &'static str) -> Arg {
    let mut rules = arg.get::<Requirements>().cloned().unwrap_or_default();
    rules.0.push(Requirement { kind, target });
    arg.add(rules)
}

pub(super) trait LinkedArg {
    fn contract_requires(self, target: &'static str) -> Self;
    fn contract_required_unless(self, target: &'static str) -> Self;
}

impl LinkedArg for Arg {
    fn contract_requires(self, target: &'static str) -> Self {
        record(self.requires(target), "requires", target)
    }

    fn contract_required_unless(self, target: &'static str) -> Self {
        record(
            self.required_unless_present(target),
            "required_unless_present",
            target,
        )
    }
}

#[derive(Serialize, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct Relation {
    argument: String,
    kind: &'static str,
    target: String,
}

pub(super) fn name(arg: &Arg) -> String {
    arg.get_long()
        .map_or_else(|| format!("<{}>", arg.get_id()), |long| format!("--{long}"))
}

pub(super) fn relations(command: &Command) -> Result<Vec<Relation>, String> {
    let mut links = Vec::new();
    for arg in command.get_arguments().filter(|arg| !arg.is_hide_set()) {
        for target in command.get_arg_conflicts_with(arg) {
            if target.is_hide_set() {
                continue;
            }
            // Conflicts apply in both directions regardless of declaration order.
            let mut pair = [name(arg), name(target)];
            pair.sort();
            let [argument, target] = pair;
            links.push(Relation {
                argument,
                kind: "conflicts_with",
                target,
            });
        }
        for rule in arg
            .get::<Requirements>()
            .into_iter()
            .flat_map(|rules| &rules.0)
        {
            let other = command
                .get_arguments()
                .find(|a| a.get_id().as_str() == rule.target && !a.is_hide_set())
                .ok_or_else(|| {
                    format!("unknown argument {} in {}", rule.target, command.get_name())
                })?;
            links.push(Relation {
                argument: name(arg),
                kind: rule.kind,
                target: name(other),
            });
        }
    }
    links.sort();
    links.dedup();
    Ok(links)
}
