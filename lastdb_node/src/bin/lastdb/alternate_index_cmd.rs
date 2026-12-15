//! `lastdb admin alternate-keys check|rebuild`.

use super::*;
use lastdb_api::route::{DatabaseDbAlternateKeysRoute, DbAlternateKeysRoute};
use lastdb_api::{DbAlternateKeysAction, DbAlternateKeysReply, DbAlternateKeysRequest};
use std::path::PathBuf;

/// `lastdb admin alternate-keys check|rebuild`: one call for the schemas asked.
pub(super) fn alternate_index(
    data_dir: Option<PathBuf>,
    action: DbAlternateKeysAction,
    args: &AlternateIndexArgs,
) -> Result<(), String> {
    let (_, socket) = resolve_client_home_and_socket(data_dir)?;
    require_reachable(&socket)?;
    let body = DbAlternateKeysRequest {
        action,
        schema: args.schema.clone(),
    };
    let client = Client::at(&socket);
    let reply: DbAlternateKeysReply = match &args.database {
        None => client.call::<DbAlternateKeysRoute>(&body),
        Some(id) => client
            .param("database", id)
            .call::<DatabaseDbAlternateKeysRoute>(&body),
    }
    .map_err(|error| format!("alternate-key index: {}", describe(&error)))?;
    let reports = &reply.alternate_index.schemas;
    let damaged: u64 = reports
        .iter()
        .map(|r| r.missing_rows + r.rows_without_record + r.rows_not_matching)
        .sum();
    if args.json {
        print_pretty_json(&reply.alternate_index);
    } else {
        for r in reports {
            println!(
                "{}\t{} keys\t{} records walked\t{} rows walked\t{} missing rows\t{} rows without a record\t{} rows not matching\t{} rows deleted\t{} rows written\t{} ms",
                r.schema,
                r.alternate_keys,
                r.records,
                r.rows,
                r.missing_rows,
                r.rows_without_record,
                r.rows_not_matching,
                r.rows_deleted,
                r.rows_written,
                r.millis,
            );
        }
    }
    if action == DbAlternateKeysAction::Check && damaged > 0 {
        return Err(format!(
            "{damaged} alternate-key index rows are missing or wrong; run `lastdb admin alternate-keys rebuild`"
        ));
    }
    Ok(())
}
