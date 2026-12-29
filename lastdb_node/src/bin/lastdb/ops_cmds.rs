//! `lastdb ops`: completed requests, read timing and committed write phases.
//! `--since` reads the ops history instead.

use std::fmt::Write;
use std::io::{self, Write as IoWrite};
use std::time::Duration;

use lastdb_api::{CliOpsJson, OpsCallRow, OpsSchemaRow, OpsWritePhases};

use super::uds_client::{describe, resolve_client_home_and_socket, Client};

#[path = "ops_cmds/since.rs"]
mod since;

const TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn ops(
    data_dir: Option<std::path::PathBuf>,
    by_count: bool,
    json: bool,
    window: Option<&str>,
) -> Result<(), String> {
    if let Some(window) = window {
        return since::ops_since(data_dir, window, by_count, json);
    }
    let (_, socket) = resolve_client_home_and_socket(data_dir)?;
    let reply: CliOpsJson = Client::at(socket)
        .timeout(TIMEOUT)
        .get::<lastdb_api::route::OpsRoute>()
        .map_err(|error| format!("ops: {}", describe(&error)))?;
    if json {
        return write_json_line(&reply);
    }
    print_tables(
        &reply.calls,
        &reply.schemas,
        reply.write_phases.as_ref(),
        by_count,
        false,
    );
    Ok(())
}

/// Write one contract value as one JSON line on stdout.
fn write_json_line<T: serde::Serialize>(value: &T) -> Result<(), String> {
    let mut out = serde_json::to_vec(value).map_err(|error| format!("ops: {error}"))?;
    out.push(b'\n');
    IoWrite::write_all(&mut io::stdout(), &out).map_err(|error| format!("ops: {error}"))
}

/// The call, schema and phase tables. `mean` adds a mean column to the call table.
fn print_tables(
    calls: &[OpsCallRow],
    schemas: &[OpsSchemaRow],
    phases: Option<&OpsWritePhases>,
    by_count: bool,
    mean: bool,
) {
    let mut lines = call_lines(calls);
    let mut schemas = schema_lines(schemas);
    sort_calls(&mut lines, by_count);
    sort_schemas(&mut schemas, by_count);
    let call_rows: Vec<Vec<String>> = lines.iter().map(|line| line.cells(mean)).collect();
    let mut header = vec![
        "caller", "call", "count", "items", "total", "slowest", "refused",
    ];
    let mut right = vec![false, false, true, true, true, true, false];
    if mean {
        header.insert(5, "mean");
        right.insert(5, true);
    }
    write_table(&header, &call_rows, &right);
    println!();
    let schema_rows: Vec<Vec<String>> = schemas.iter().map(SchemaLine::cells).collect();
    write_table(
        &["caller", "schema", "op", "items", "total"],
        &schema_rows,
        &[false, false, false, true, true],
    );
    print_read_phases(calls);
    if let Some(phases) = phases {
        println!();
        print_write_phases(phases);
    }
}

fn print_read_phases(calls: &[OpsCallRow]) {
    let mut rows = Vec::new();
    for call in calls {
        let Some(phases) = &call.read_phases else {
            continue;
        };
        let caller = shown_caller(&call.caller, call.client.as_deref().unwrap_or_default());
        for (label, t) in [("total", &phases.total), ("slowest", &phases.slowest)] {
            let cpu = if t.cpu_samples == t.reads && t.reads != 0 {
                format_ns(t.worker_cpu_ns)
            } else {
                "-".to_owned()
            };
            rows.push(vec![
                caller.clone(),
                call.call.clone(),
                label.to_owned(),
                t.reads.to_string(),
                format_ns(t.receive_ns),
                format_ns(t.execute_ns),
                format_ns(t.encode_ns),
                format_ns(t.send_ns),
                cpu,
                t.response_bytes.to_string(),
                t.send_errors.to_string(),
            ]);
        }
    }
    if rows.is_empty() {
        return;
    }
    println!("\nMeasured reads only. Worker CPU overlaps elapsed time.");
    write_table(
        &[
            "caller",
            "call",
            "read",
            "reads",
            "receive",
            "execute",
            "encode",
            "send",
            "worker CPU",
            "bytes",
            "send errors",
        ],
        &rows,
        &[
            false, false, false, true, true, true, true, true, true, true, true,
        ],
    );
}

/// One line for each phase of `/app/v6/write`: committed writes, mean, total, and the slowest
/// single value of that phase.
fn print_write_phases(value: &OpsWritePhases) {
    let writes = value.writes;
    let rows: Vec<Vec<String>> = value
        .phases
        .iter()
        .map(|phase| {
            let mean = phase
                .total_ns
                .checked_div(writes)
                .map_or_else(|| "-".to_owned(), format_ns);
            vec![
                phase.phase.clone(),
                writes.to_string(),
                mean,
                format_ns(phase.total_ns),
                format_ns(phase.slowest_ns),
            ]
        })
        .collect();
    write_table(
        &["write phase", "writes", "mean", "total", "slowest"],
        &rows,
        &[false, true, true, true, true],
    );
}

struct CallLine {
    caller: String,
    client: String,
    call: String,
    count: u64,
    items: u64,
    total_ns: u64,
    slowest_ns: u64,
    refused: String,
}

impl CallLine {
    fn cells(&self, mean: bool) -> Vec<String> {
        let mut cells = vec![
            shown_caller(&self.caller, &self.client),
            self.call.clone(),
            self.count.to_string(),
            self.items.to_string(),
            format_ns(self.total_ns),
            format_ns(self.slowest_ns),
            self.refused.clone(),
        ];
        if mean {
            let value = self.total_ns.checked_div(self.count).unwrap_or(0);
            cells.insert(5, format_ns(value));
        }
        cells
    }
}

struct SchemaLine {
    caller: String,
    client: String,
    schema: String,
    op: String,
    items: u64,
    total_ns: u64,
}

impl SchemaLine {
    fn cells(&self) -> Vec<String> {
        vec![
            shown_caller(&self.caller, &self.client),
            self.schema.clone(),
            self.op.clone(),
            self.items.to_string(),
            format_ns(self.total_ns),
        ]
    }
}

fn call_lines(rows: &[OpsCallRow]) -> Vec<CallLine> {
    rows.iter()
        .map(|row| CallLine {
            caller: row.caller.clone(),
            client: row.client.clone().unwrap_or_default(),
            call: row.call.clone(),
            count: row.count,
            items: row.items,
            total_ns: row.total_ns,
            slowest_ns: row.slowest_ns,
            refused: refused_text(&row.refused),
        })
        .collect()
}

fn schema_lines(rows: &[OpsSchemaRow]) -> Vec<SchemaLine> {
    rows.iter()
        .map(|row| SchemaLine {
            caller: row.caller.clone(),
            client: row.client.clone().unwrap_or_default(),
            schema: row.schema.clone(),
            op: row.op.clone(),
            items: row.items,
            total_ns: row.total_ns,
        })
        .collect()
}

fn sort_calls(rows: &mut [CallLine], by_count: bool) {
    rows.sort_by(|left, right| {
        let order = if by_count {
            right.count.cmp(&left.count)
        } else {
            right.total_ns.cmp(&left.total_ns)
        };
        order
            .then(if by_count {
                right.total_ns.cmp(&left.total_ns)
            } else {
                right.count.cmp(&left.count)
            })
            .then(left.caller.cmp(&right.caller))
            .then(left.client.cmp(&right.client))
            .then(left.call.cmp(&right.call))
    });
}

fn sort_schemas(rows: &mut [SchemaLine], by_count: bool) {
    rows.sort_by(|left, right| {
        let order = if by_count {
            right.items.cmp(&left.items)
        } else {
            right.total_ns.cmp(&left.total_ns)
        };
        order
            .then(if by_count {
                right.total_ns.cmp(&left.total_ns)
            } else {
                right.items.cmp(&left.items)
            })
            .then(left.caller.cmp(&right.caller))
            .then(left.client.cmp(&right.client))
            .then(left.schema.cmp(&right.schema))
            .then(left.op.cmp(&right.op))
    });
}

fn refused_text(refused: &std::collections::BTreeMap<String, u64>) -> String {
    let parts: Vec<String> = refused
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(code, count)| format!("{code} {count}"))
        .collect();
    if parts.is_empty() {
        "-".to_owned()
    } else {
        parts.join(", ")
    }
}

fn shown_caller(caller: &str, client: &str) -> String {
    if client.is_empty() {
        caller.to_owned()
    } else {
        format!("{caller} {client}")
    }
}

fn format_ns(ns: u64) -> String {
    if ns < 1_000 {
        format!("{ns}ns")
    } else if ns < 1_000_000 {
        format!("{}us", ns / 1_000)
    } else if ns < 1_000_000_000 {
        format!("{:.3}ms", ns as f64 / 1_000_000.0)
    } else {
        format!("{:.3}s", ns as f64 / 1_000_000_000.0)
    }
}

fn write_table(header: &[&str], rows: &[Vec<String>], right: &[bool]) {
    let widths: Vec<usize> = (0..header.len())
        .map(|index| {
            rows.iter().fold(header[index].len(), |width, row| {
                width.max(row[index].len())
            })
        })
        .collect();
    emit(header, &widths, right);
    for row in rows {
        emit(row, &widths, right);
    }
}

fn emit(cells: &[impl AsRef<str>], widths: &[usize], right: &[bool]) {
    let mut line = String::new();
    for (index, cell) in cells.iter().enumerate() {
        if index > 0 {
            line.push_str("  ");
        }
        let cell = cell.as_ref();
        let width = widths[index];
        let written = if right[index] {
            write!(line, "{cell:>width$}")
        } else {
            write!(line, "{cell:<width$}")
        };
        written.expect("a string accepts the cell");
    }
    println!("{line}");
}
