//! The members of [`crate::dto_store::AcceptedBodyRow`] this build reads: the names a `crit`
//! list may hold and still be understood.

/// Every member this build reads.
pub const ALL: [&str; 15] = [
    "file.repaired",
    "file.missing",
    "file.chunks",
    "version",
    "mutation_id",
    "kind",
    "crit",
    "schema",
    "action",
    "key",
    "fields",
    "file",
    "inline_file",
    "definition_id",
    "definition",
];

/// True when this build reads the member `name`.
#[must_use]
pub fn known(name: &str) -> bool {
    ALL.contains(&name)
}
