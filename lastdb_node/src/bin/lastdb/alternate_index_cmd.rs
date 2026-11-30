//! `lastdb admin alternate-keys check|rebuild`.

use super::*;
use serde_json::{json, Value};
use std::path::PathBuf;

/// `lastdb admin alternate-keys check|rebuild`: one call for the schemas asked.
pub(super) fn alternate_index(
    data_dir: Option<PathBuf>,
    action: &str,
    args: &AlternateIndexArgs,
) -> Result<(), String> {
    let (_, socket) = resolve_client_home_and_socket(data_dir)?;
    require_reachable(&socket)?;
    let path = args.database.as_ref().map_or_else(
        || "/api/db/alternate-index".to_owned(),
        |id| format!("/api/databases/{id}/db/alternate-index"),
    );
    let mut body = json!({ "action": action });
    if let Some(schema) = &args.schema {
        body["schema"] = json!(schema);
    }
    let raw = post_json_admin(&socket, &path, &body)?;
    let reply = parse_json_response(&raw, "alternate-key index")?;
    let reports = reply["alternate_index"]["schemas"]
        .as_array()
        .ok_or("response missing alternate_index.schemas")?;
    let count = |report: &Value, field: &str| report[field].as_u64().unwrap_or(0);
    let damaged: u64 = reports
        .iter()
        .map(|r| {
            count(r, "missing_rows")
                + count(r, "rows_without_record")
                + count(r, "rows_not_matching")
        })
        .sum();
    if args.json {
        print_pretty_json(&reply["alternate_index"]);
    } else {
        for r in reports {
            println!(
                "{}\t{} keys\t{} records walked\t{} rows walked\t{} missing rows\t{} rows without a record\t{} rows not matching\t{} rows deleted\t{} rows written\t{} ms",
                r["schema"].as_str().unwrap_or("?"),
                count(r, "alternate_keys"),
                count(r, "records"),
                count(r, "rows"),
                count(r, "missing_rows"),
                count(r, "rows_without_record"),
                count(r, "rows_not_matching"),
                count(r, "rows_deleted"),
                count(r, "rows_written"),
                count(r, "millis"),
            );
        }
    }
    if action == "check" && damaged > 0 {
        return Err(format!(
            "{damaged} alternate-key index rows are missing or wrong; run `lastdb admin alternate-keys rebuild`"
        ));
    }
    Ok(())
}
