//! Modes of `lastdb home`: plan, copy, and verify orchestration.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Instant;

use lastdb_api::DatabasesListItem;

use super::catalog::{
    self, create_database, declare_schema, field_keys_of, keys_of, members_of, split_databases,
    Endpoint, RecordKey, READ_OUTER,
};
use super::ops::{erase_old_copies, precheck, verify_records};
use super::records::write_all;
use super::report::{self, DatabaseIds, JoinedDatabase, Report, SchemaCounts};
use super::{Args, Mode};

pub(super) fn run(args: &Args) -> Result<i32, String> {
    if args.mode == Mode::Precheck {
        return precheck(&args.source_socket);
    }
    let started = Instant::now();
    let src = args.source_socket.as_path();
    let dst = args
        .target_socket
        .as_ref()
        .ok_or_else(|| "name a target socket other than the source".to_owned())?;
    let src = &Endpoint::connect(src)?;
    let dst = &Endpoint::connect(dst)?;
    let mut report = Report {
        source_api: src.version.api_version,
        target_api: dst.version.api_version,
        ..Report::default()
    };
    let rows = catalog::database_rows(src)?;
    let (_default, owned, joined) = split_databases(&rows);
    report.databases = std::iter::once("(default)".to_owned())
        .chain(
            owned
                .iter()
                .map(|row| row.name.clone().unwrap_or_else(|| row.id.clone())),
        )
        .collect();
    report.joined_databases = joined.iter().map(|row| joined_line(row)).collect();
    for row in &report.joined_databases {
        let label = row.name.as_deref().unwrap_or(row.id.as_str());
        println!(
            "NOT COPIED: database {label} is joined from {}; its data stays with the publisher. To join it again: {}",
            row.publisher, row.rejoin
        );
    }
    let files = prepare_files_dir(args)?;
    let (units, mut failed) = collect_units(args, src, dst, &owned, &mut report);
    let (moved, mut problems) = copy_units(
        args,
        src,
        dst,
        &units,
        files.as_deref(),
        &mut report,
        &mut failed,
    );
    problems.extend(failed.iter().map(|f| format!("database {f}")));
    if args.erase_old_backup && problems.is_empty() {
        problems.extend(erase_old_copies(args, src, dst, &units, &mut report)?);
    }
    report.problems = problems;
    report::finish(&mut report, moved, started);
    if let Some(path) = &args.report {
        report::write_file(&report, path)?;
    }
    report::print_summary(&report);
    if !failed.is_empty() {
        println!(
            "INCOMPLETE: these databases were not copied: {}",
            failed.join("; ")
        );
    }
    Ok(if report.problems.is_empty() { 0 } else { 1 })
}

fn collect_units(
    args: &Args,
    src: &Endpoint,
    dst: &Endpoint,
    owned: &[&DatabasesListItem],
    report: &mut Report,
) -> (Vec<Unit>, Vec<String>) {
    let mut units = vec![Unit {
        label: String::new(),
        source_db: None,
        target_db: None,
        name: "(default)".into(),
    }];
    let mut failed = Vec::new();
    for row in owned {
        match prepare_owned(args, src, dst, row, report) {
            Ok(unit) => units.push(unit),
            Err(error) => {
                let name = row.name.clone().unwrap_or_else(|| row.id.clone());
                failed.push(format!("{name}: {error}"));
                println!("FAILED database {name}: {error}");
            }
        }
    }
    (units, failed)
}

fn copy_units(
    args: &Args,
    src: &Endpoint,
    dst: &Endpoint,
    units: &[Unit],
    files: Option<&Path>,
    report: &mut Report,
    failed: &mut Vec<String>,
) -> (u64, Vec<String>) {
    let mut moved = 0u64;
    let mut problems = Vec::new();
    for unit in units {
        if unit.source_db.is_some() && unit.target_db.is_none() && args.mode != Mode::Plan {
            failed.push(format!(
                "{}: the target holds no database with this name",
                unit.name
            ));
            println!(
                "FAILED database {}: the target holds no database with this name",
                unit.name
            );
            continue;
        }
        match copy_database(args, src, dst, unit, files, report) {
            Ok((did, bad)) => {
                moved += did;
                problems.extend(bad);
            }
            Err(error) => {
                failed.push(format!("{}: {error}", unit.name));
                println!("FAILED database {}: {error}", unit.name);
            }
        }
    }
    (moved, problems)
}

pub(super) struct Unit {
    pub(super) label: String,
    pub(super) source_db: Option<String>,
    pub(super) target_db: Option<String>,
    pub(super) name: String,
}

fn joined_line(row: &DatabasesListItem) -> JoinedDatabase {
    let name = row.name.clone();
    let label = name.clone().unwrap_or_else(|| row.id.clone());
    JoinedDatabase {
        id: row.id.clone(),
        name,
        publisher: row.publisher.clone().unwrap_or_default(),
        rejoin: format!(
            "accept a new invitation to {label} from the publisher, in the app you share with"
        ),
    }
}

fn prepare_files_dir(args: &Args) -> Result<Option<PathBuf>, String> {
    let Some(files) = &args.files_dir else {
        return Ok(None);
    };
    std::fs::create_dir_all(files).map_err(|error| format!("files-dir: {error}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(files, std::fs::Permissions::from_mode(0o700));
    }
    Ok(Some(files.clone()))
}

fn prepare_owned(
    args: &Args,
    src: &Endpoint,
    dst: &Endpoint,
    row: &DatabasesListItem,
    report: &mut Report,
) -> Result<Unit, String> {
    let name = row.name.clone().unwrap_or_else(|| row.id.clone());
    let followers = if args.mode == Mode::Verify {
        Vec::new()
    } else {
        members_of(src, &row.id)?
    };
    if !followers.is_empty() && !args.accept_new_id {
        let preview = followers
            .iter()
            .map(|key| key.chars().take(12).collect::<String>())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "it has members ({}: {preview}) and the copy gets a new database id, so they would lose it. Nothing was copied for it. To copy it anyway and give them the new database, run again with --accept-new-id and follow docs/home-format-change.md#databases-you-shared",
            followers.len()
        ));
    }
    let target_db = target_database(dst, row, args.mode)?;
    if !followers.is_empty() {
        if let Some(ddb) = &target_db {
            println!(
                "NEW ID: database {name} has {} member(s). Old id {}, new id {ddb}. After the swap, share the new database with each member again from the app you share with; that grants them access and sends them a new invitation",
                followers.len(),
                row.id
            );
        }
    }
    report.database_ids.insert(
        name.clone(),
        DatabaseIds {
            source: row.id.clone(),
            target: target_db.clone(),
            members: followers,
        },
    );
    Ok(Unit {
        label: format!("[{name}] "),
        source_db: Some(row.id.clone()),
        target_db,
        name,
    })
}

fn target_database(
    dst: &Endpoint,
    row: &DatabasesListItem,
    mode: Mode,
) -> Result<Option<String>, String> {
    for there in catalog::database_rows(dst)? {
        if there.name == row.name && there.default != Some(true) && there.publisher.is_none() {
            return Ok(Some(there.id));
        }
    }
    if mode != Mode::Copy {
        return Ok(None);
    }
    let name = row
        .name
        .as_deref()
        .ok_or_else(|| "owned database has no name".to_owned())?;
    Ok(Some(create_database(dst, name, &row.id)?))
}

pub(super) fn copy_database(
    args: &Args,
    src: &Endpoint,
    dst: &Endpoint,
    unit: &Unit,
    files: Option<&Path>,
    report: &mut Report,
) -> Result<(u64, Vec<String>), String> {
    let sdb = unit.source_db.as_deref();
    let ddb = unit.target_db.as_deref();
    let wanted = catalog::catalog(src, sdb)?;
    if args.mode == Mode::Copy {
        for (name, row) in &wanted {
            let definition = row
                .definition
                .as_ref()
                .and_then(|inner| inner.as_ref())
                .ok_or_else(|| format!("{name}: missing definition"))?;
            declare_schema(dst, ddb, name, definition)?;
        }
    }
    if args.mode != Mode::Plan {
        let placed = catalog::catalog(dst, ddb)?;
        for (name, row) in &wanted {
            let want = field_keys_of(row);
            let have = placed.get(name).and_then(field_keys_of);
            if have != want {
                return Err(format!("{name}: the target holds other marked fields"));
            }
        }
    }
    let mut problems = Vec::new();
    let mut moved = 0u64;
    let ctx = SchemaCopy {
        args,
        src,
        dst,
        unit,
        files,
        sdb,
        ddb,
    };
    for name in wanted.keys() {
        moved += copy_one_schema(&ctx, name, &mut problems, report)?;
    }
    Ok((moved, problems))
}

struct SchemaCopy<'a> {
    args: &'a Args,
    src: &'a Endpoint,
    dst: &'a Endpoint,
    unit: &'a Unit,
    files: Option<&'a Path>,
    sdb: Option<&'a str>,
    ddb: Option<&'a str>,
}

fn copy_one_schema(
    ctx: &SchemaCopy<'_>,
    name: &str,
    problems: &mut Vec<String>,
    report: &mut Report,
) -> Result<u64, String> {
    let keys = keys_of(ctx.src, name, ctx.sdb)?;
    let have = if ctx.args.mode != Mode::Plan && (ctx.ddb.is_some() || ctx.sdb.is_none()) {
        keys_of(ctx.dst, name, ctx.ddb)?
            .into_iter()
            .collect::<BTreeSet<_>>()
    } else {
        BTreeSet::new()
    };
    let schema_key = format!("{}{name}", ctx.unit.label);
    report.schemas.insert(
        schema_key.clone(),
        SchemaCounts {
            source: keys.len(),
            target: have.len(),
            copied: None,
        },
    );
    if ctx.args.mode == Mode::Plan {
        return Ok(0);
    }
    let mut moved = 0u64;
    if ctx.args.mode == Mode::Copy {
        let todo: Vec<RecordKey> = keys
            .iter()
            .filter(|key| !have.contains(*key))
            .cloned()
            .collect();
        for chunk in todo.chunks(READ_OUTER) {
            let rows = super::records::read_records(ctx.src, name, chunk, ctx.files, ctx.sdb)?;
            write_all(ctx.dst, name, &rows, ctx.ddb, ctx.args.skip_inline)?;
            moved += rows.len() as u64;
        }
        if let Some(entry) = report.schemas.get_mut(&schema_key) {
            entry.copied = Some(todo.len());
        }
    }
    let have = keys_of(ctx.dst, name, ctx.ddb)?
        .into_iter()
        .collect::<BTreeSet<_>>();
    let source_keys: BTreeSet<_> = keys.iter().cloned().collect();
    if have != source_keys {
        problems.push(format!(
            "{}{name}: keys differ (source {}, target {})",
            ctx.unit.label,
            keys.len(),
            have.len()
        ));
        return Ok(moved);
    }
    if ctx.args.mode == Mode::Verify {
        problems.extend(verify_records(
            ctx.src,
            ctx.dst,
            name,
            &keys,
            ctx.sdb,
            ctx.ddb,
            &ctx.unit.label,
        )?);
    }
    if let Some(entry) = report.schemas.get_mut(&schema_key) {
        entry.target = have.len();
    }
    Ok(moved)
}
