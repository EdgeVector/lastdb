//! JSON report of a home copy run.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Serialize;

#[derive(Debug, Default, Serialize)]
pub(super) struct Report {
    pub(super) source_api: u32,
    pub(super) target_api: u32,
    pub(super) databases: Vec<String>,
    pub(super) joined_databases: Vec<JoinedDatabase>,
    pub(super) database_ids: BTreeMap<String, DatabaseIds>,
    pub(super) schemas: BTreeMap<String, SchemaCounts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) erased_old_databases: Option<Vec<ErasedDatabase>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) kept_old_databases: Option<Vec<KeptDatabase>>,
    pub(super) records_total: u64,
    pub(super) records_copied: u64,
    pub(super) seconds: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) records_per_second: Option<f64>,
    pub(super) problems: Vec<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct JoinedDatabase {
    pub(super) id: String,
    pub(super) name: Option<String>,
    pub(super) publisher: String,
    pub(super) rejoin: String,
}

#[derive(Debug, Serialize)]
pub(super) struct DatabaseIds {
    pub(super) source: String,
    pub(super) target: Option<String>,
    pub(super) members: Vec<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct SchemaCounts {
    pub(super) source: usize,
    pub(super) target: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) copied: Option<usize>,
}

#[derive(Debug, Serialize)]
pub(super) struct ErasedDatabase {
    pub(super) name: String,
    pub(super) id: String,
}

#[derive(Debug, Serialize)]
pub(super) struct KeptDatabase {
    pub(super) name: String,
    pub(super) id: String,
    pub(super) reason: String,
}

#[derive(Debug, Serialize)]
struct Summary<'a> {
    source_api: u32,
    target_api: u32,
    databases: &'a [String],
    joined_databases: &'a [JoinedDatabase],
    database_ids: &'a BTreeMap<String, DatabaseIds>,
    #[serde(skip_serializing_if = "Option::is_none")]
    erased_old_databases: Option<&'a Vec<ErasedDatabase>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_old_databases: Option<&'a Vec<KeptDatabase>>,
    records_total: u64,
    records_copied: u64,
    seconds: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    records_per_second: Option<f64>,
    problems: &'a [String],
}

impl Report {
    pub(super) fn finish(&mut self, moved: u64, started: std::time::Instant) {
        self.records_total = self.schemas.values().map(|row| row.source as u64).sum();
        self.records_copied = moved;
        self.seconds = (started.elapsed().as_secs_f64() * 100.0).round() / 100.0;
        if moved > 0 {
            self.records_per_second =
                Some(((moved as f64) / self.seconds.max(0.001) * 10.0).round() / 10.0);
        }
    }

    pub(super) fn write_file(&self, path: &Path) -> Result<(), String> {
        let text = serde_json::to_string_pretty(self)
            .map_err(|error| format!("encode report: {error}"))?;
        // Python used indent=1; pretty is fine for proof json.loads.
        std::fs::write(path, text).map_err(|error| format!("write report: {error}"))
    }

    pub(super) fn print_summary(&self) {
        let summary = Summary {
            source_api: self.source_api,
            target_api: self.target_api,
            databases: &self.databases,
            joined_databases: &self.joined_databases,
            database_ids: &self.database_ids,
            erased_old_databases: self.erased_old_databases.as_ref(),
            kept_old_databases: self.kept_old_databases.as_ref(),
            records_total: self.records_total,
            records_copied: self.records_copied,
            seconds: self.seconds,
            records_per_second: self.records_per_second,
            problems: &self.problems,
        };
        match serde_json::to_string(&summary) {
            Ok(text) => println!("{text}"),
            Err(error) => eprintln!("cannot encode home copy summary: {error}"),
        }
    }
}
