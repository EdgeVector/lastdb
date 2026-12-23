//! Helpers around the contract `HomeCopyReportJson`.

use std::path::Path;
use std::time::Instant;

use lastdb_api::cli::home::HomeCopyReportJson;

pub(super) use lastdb_api::cli::home::{
    HomeCopyDatabaseIdsJson as DatabaseIds, HomeCopyErasedDatabaseJson as ErasedDatabase,
    HomeCopyJoinedDatabaseJson as JoinedDatabase, HomeCopyKeptDatabaseJson as KeptDatabase,
    HomeCopyReportJson as Report, HomeCopySchemaCountsJson as SchemaCounts,
};

pub(super) fn finish(report: &mut HomeCopyReportJson, moved: u64, started: Instant) {
    report.records_total = report.schemas.values().map(|row| row.source as u64).sum();
    report.records_copied = moved;
    report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if moved > 0 {
        let seconds = (report.elapsed_ms.max(1) as f64) / 1000.0;
        report.records_per_second = Some(((moved as f64) / seconds * 10.0).round() / 10.0);
    }
}

pub(super) fn write_file(report: &HomeCopyReportJson, path: &Path) -> Result<(), String> {
    let text =
        serde_json::to_string_pretty(report).map_err(|error| format!("encode report: {error}"))?;
    std::fs::write(path, text).map_err(|error| format!("write report: {error}"))
}

pub(super) fn print_summary(report: &HomeCopyReportJson) {
    match serde_json::to_string(report) {
        Ok(text) => println!("{text}"),
        Err(error) => eprintln!("cannot encode home copy summary: {error}"),
    }
}
