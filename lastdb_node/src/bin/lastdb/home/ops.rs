//! Precheck counts, verify comparisons, and erase-old-backup.

use std::path::Path;

use lastdb_api::route::BackupSnapshotRequestRoute;
use lastdb_api::BackupSnapshotRequest;

use super::catalog::{self, keys_of, split_databases, Endpoint, READ_OUTER};
use super::flow::Unit;
use super::records::{file_digests, has_file, inline_matches, read_records};
use super::report::{ErasedDatabase, KeptDatabase, Report};
use super::{Args, Mode};
use crate::uds_client::describe;

pub(super) fn precheck(path: &Path) -> Result<i32, String> {
    let src = &Endpoint::connect(path)?;
    let mut total = PrecheckTotal::default();
    let rows = catalog::database_rows(src)?;
    let (_default, owned, _joined) = split_databases(&rows);
    let mut databases: Vec<Option<String>> = vec![None];
    databases.extend(owned.iter().map(|row| Some(row.id.clone())));
    for db in databases {
        let catalog = catalog::catalog(src, db.as_deref())?;
        for name in catalog.keys() {
            let keys = keys_of(src, name, db.as_deref())?;
            let mut found = FileCounts::default();
            for chunk in keys.chunks(READ_OUTER) {
                for sourced in read_records(src, name, chunk, None, db.as_deref())?.values() {
                    found.files += u64::from(has_file(sourced));
                    found.inline_files += u64::from(sourced.inline.is_some());
                }
            }
            total.records += keys.len() as u64;
            total.files += found.files;
            total.inline_files += found.inline_files;
            if found.files > 0 || found.inline_files > 0 {
                println!(
                    "{name}: {} records, {} with a file, {} with an inline file",
                    keys.len(),
                    found.files,
                    found.inline_files
                );
            }
        }
    }
    println!("{}", serde_json::to_string(&total).unwrap_or_default());
    Ok(0)
}

#[derive(Default, serde::Serialize)]
struct PrecheckTotal {
    records: u64,
    files: u64,
    inline_files: u64,
    inline_files_without_data: u64,
}

#[derive(Default)]
struct FileCounts {
    files: u64,
    inline_files: u64,
}

pub(super) fn verify_records(
    src: &Endpoint,
    dst: &Endpoint,
    schema: &str,
    keys: &[(String, Option<String>)],
    sdb: Option<&str>,
    ddb: Option<&str>,
    label: &str,
) -> Result<Vec<String>, String> {
    let mut problems = Vec::new();
    for chunk in keys.chunks(READ_OUTER) {
        let a = read_records(src, schema, chunk, None, sdb)?;
        let b = read_records(dst, schema, chunk, None, ddb)?;
        let source_files = file_digests(src, schema, sdb, &a)?;
        let target_files = file_digests(dst, schema, ddb, &b)?;
        for key in chunk {
            let left = a.get(key);
            let right = b.get(key);
            let differ = match (left, right) {
                (Some(left), Some(right)) => {
                    left.record != right.record
                        || source_files.get(key) != target_files.get(key)
                        || !inline_matches(left.inline.as_ref(), right.inline.as_ref())
                }
                _ => true,
            };
            if differ {
                problems.push(format!("{label}{schema} {key:?}: record differs"));
            }
        }
    }
    Ok(problems)
}

pub(super) fn erase_old_copies(
    args: &Args,
    src: &Endpoint,
    dst: &Endpoint,
    units: &[Unit],
    report: &mut Report,
) -> Result<Vec<String>, String> {
    let check = Args {
        mode: Mode::Verify,
        erase_old_backup: false,
        report: None,
        ..args.clone()
    };
    let mut problems = Vec::new();
    for unit in units {
        let mut scratch = Report::default();
        match super::flow::copy_database(&check, src, dst, unit, None, &mut scratch) {
            Ok((_moved, bad)) => problems.extend(bad),
            Err(error) => problems.push(error),
        }
    }
    if !problems.is_empty() {
        println!("NOT ERASED: the copy did not verify, so no old backup was erased");
        return Ok(problems);
    }
    let mut erased = Vec::new();
    let mut kept = Vec::new();
    for (name, ids) in &report.database_ids {
        if !ids.members.is_empty() {
            println!(
                "KEPT: the old cloud copy of database {name} ({}) stays, because its members still read it",
                ids.source
            );
            kept.push(KeptDatabase {
                name: name.clone(),
                id: ids.source.clone(),
                reason: "members".into(),
            });
            continue;
        }
        match erase_relay_copy(src, &ids.source) {
            Ok(()) => {
                println!(
                    "ERASED: the old cloud copy of database {name} ({})",
                    ids.source
                );
                erased.push(ErasedDatabase {
                    name: name.clone(),
                    id: ids.source.clone(),
                });
            }
            Err(error) => {
                let text = error.clone();
                if text.contains("no relay is configured") {
                    println!("NOTHING TO ERASE: database {name} has no cloud copy");
                } else if text.contains("unknown field") {
                    problems.push(format!(
                        "{name}: the source node is too old to erase a cloud copy; run the source on a build that does, then erase by hand"
                    ));
                } else {
                    problems.push(format!("{name}: the old cloud copy was not erased: {text}"));
                }
            }
        }
    }
    report.erased_old_databases = Some(erased);
    report.kept_old_databases = Some(kept);
    Ok(problems)
}

fn erase_relay_copy(src: &Endpoint, database_id: &str) -> Result<(), String> {
    let body = BackupSnapshotRequest {
        database: Some(database_id.to_owned()),
        sweep: false,
        erase_old_backup: false,
        erase_relay_copy: true,
    };
    catalog::client(src)
        .call::<BackupSnapshotRequestRoute>(&body)
        .map(|_| ())
        .map_err(|error| describe(&error))
}
