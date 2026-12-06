//! Review, plan, recommend, and rank entry points for `lastdb app`.

use super::registry::{parse_environment, RegistryClient, RegistrySnapshot};
use crate::cli_defs::{
    AdvisorRegistryArgs, AppPlanArgs, AppRankArgs, AppRecommendArgs, AppReviewArgs,
};
use schema_service_core::{advice::SchemaAdviceRequest, ranking::RankDocument, SchemaServiceState};
use schema_types::expand_manifest_schema;
use serde_json::{json, Value};
use std::io::{self, Read};
use std::path::Path;

fn read_input(input: &str) -> Result<Value, String> {
    let bytes = if input == "-" {
        let mut bytes = Vec::new();
        io::stdin()
            .read_to_end(&mut bytes)
            .map_err(|error| error.to_string())?;
        bytes
    } else {
        std::fs::read(Path::new(input)).map_err(|error| error.to_string())?
    };
    serde_json::from_slice(&bytes).map_err(|error| error.to_string())
}

fn client(registry: &AdvisorRegistryArgs) -> Result<RegistryClient, String> {
    RegistryClient::new(parse_environment(&registry.env)?, &registry.channel)
}

fn prepare_schema(schema: &Value) -> Result<Value, String> {
    let mut prepared = schema.clone();
    if let Some(object) = prepared.as_object_mut() {
        object.remove("retention");
    }
    expand_manifest_schema(&mut prepared)?;
    Ok(prepared)
}

fn load_optional_snapshot(
    registry: &AdvisorRegistryArgs,
) -> Result<Option<RegistrySnapshot>, String> {
    let client = client(registry)?;
    match client.load_snapshot() {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err(error) => {
            eprintln!(
                "Note: registry catalog unavailable ({error}); running offline vocabulary advice only."
            );
            Ok(None)
        }
    }
}

fn advise_schema(
    state: &SchemaServiceState,
    snapshot: Option<&RegistrySnapshot>,
    app_id: Option<&str>,
    schema: &Value,
) -> Result<Value, String> {
    let prepared = prepare_schema(schema)?;
    let request = SchemaAdviceRequest {
        app_id: app_id.map(str::to_owned),
        schema: prepared,
    };
    let mut advice = state.schema_advice(&request)?;
    if let Some(snapshot) = snapshot {
        let canonical = state.canonical_field_names();
        let catalog = snapshot.catalog();
        advice.add_catalog_examples(&request, catalog, Some(&canonical));
    }
    serde_json::to_value(advice.findings).map_err(|error| error.to_string())
}

fn findings_for_draft(draft: &Value, registry: &AdvisorRegistryArgs) -> Result<Value, String> {
    let state = SchemaServiceState::from_builtin()?;
    let snapshot = load_optional_snapshot(registry)?;
    advise_schema(&state, snapshot.as_ref(), None, draft)
}

fn review_document(
    input: &Value,
    machine_readable: bool,
    registry: &AdvisorRegistryArgs,
) -> Result<(), String> {
    let doc = input
        .as_object()
        .ok_or_else(|| "expected a JSON object".to_owned())?;
    let schemas = match doc.get("schemas") {
        Some(value) => value
            .as_array()
            .ok_or_else(|| "schemas must be an array".to_owned())?
            .as_slice(),
        None => std::slice::from_ref(input),
    };
    let state = SchemaServiceState::from_builtin()?;
    let snapshot = load_optional_snapshot(registry)?;
    let app_id = doc.get("app_id").and_then(Value::as_str);
    let mut reports = Vec::new();
    for schema in schemas {
        let name = schema
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("Draft");
        let findings = advise_schema(&state, snapshot.as_ref(), app_id, schema)?;
        if machine_readable {
            reports.push(json!({ "schema": name, "findings": findings }));
        } else {
            println!("{name}");
            let Some(items) = findings.as_array() else {
                println!("  No findings.");
                continue;
            };
            if items.is_empty() {
                println!("  No findings.");
            }
            for message in items
                .iter()
                .filter_map(|finding| finding["message"].as_str())
            {
                println!("  {message}");
            }
        }
    }
    if machine_readable {
        println!(
            "{}",
            serde_json::to_string_pretty(&reports).map_err(|error| error.to_string())?
        );
    } else if schemas.is_empty() {
        println!("This app declares no schemas.");
    }
    Ok(())
}

pub(crate) fn review(args: &AppReviewArgs) -> Result<(), String> {
    review_document(&read_input(&args.input)?, args.json, &args.registry)
}

pub(crate) fn plan(args: &AppPlanArgs) -> Result<(), String> {
    let draft = read_input(&args.input)?;
    let mut proposal = super::plan::schema(&draft, &args.id, &args.ordered)?;
    let findings = findings_for_draft(&draft, &args.registry)?;
    if let Some(object) = proposal.as_object_mut() {
        object.insert("findings".into(), findings);
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&proposal).map_err(|error| error.to_string())?
    );
    Ok(())
}

pub(crate) fn recommend(args: &AppRecommendArgs) -> Result<(), String> {
    if args.input == "-" && args.queries == "-" {
        return Err("supply either the draft or the queries on standard input, not both".into());
    }
    let draft = read_input(&args.input)?;
    let mut recommendation =
        super::recommend::schema(&draft, &read_input(&args.queries)?, args.primary.as_deref())?;
    let findings = findings_for_draft(&draft, &args.registry)?;
    if let Some(object) = recommendation.as_object_mut() {
        object.insert("findings".into(), findings);
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&recommendation).map_err(|error| error.to_string())?
    );
    Ok(())
}

pub(crate) fn rank(args: &AppRankArgs) -> Result<(), String> {
    let rank = client(&args.registry)?.load_rank()?;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&rank).map_err(|error| error.to_string())?
        );
    } else {
        print_rank(&rank);
    }
    Ok(())
}

fn print_rank(rank: &RankDocument) {
    println!(
        "channel={} api_version={} seq={} generated_at={} apps={} schemas={}",
        rank.channel,
        rank.api_version,
        rank.seq,
        rank.generated_at,
        rank.apps.len(),
        rank.schemas.len()
    );
    for app in &rank.apps {
        println!(
            "  app {} score={} indexer={} reader_writer={} adoption={}",
            app.app_id, app.score, app.links.indexer, app.links.reader_writer, app.links.adoption
        );
    }
    for schema in &rank.schemas {
        println!(
            "  schema {} score={} apps={} indexer={} reader_writer={} adoption={}",
            schema.name,
            schema.score,
            schema.apps.len(),
            schema.links.indexer,
            schema.links.reader_writer,
            schema.links.adoption
        );
    }
}

/// Run advisor findings for a manifest without failing the caller when rank
/// verification is unavailable. Used by publish so advice never blocks.
pub(crate) fn advice_messages_for_manifest(
    manifest: &Value,
    env: &str,
    channel: &str,
) -> Vec<String> {
    let registry = AdvisorRegistryArgs {
        env: env.to_owned(),
        channel: channel.to_owned(),
    };
    match review_messages(manifest, &registry) {
        Ok(messages) => messages,
        Err(error) => vec![format!("schema advice unavailable: {error}")],
    }
}

fn review_messages(
    manifest: &Value,
    registry: &AdvisorRegistryArgs,
) -> Result<Vec<String>, String> {
    let doc = manifest
        .as_object()
        .ok_or_else(|| "expected a JSON object".to_owned())?;
    let schemas = match doc.get("schemas") {
        Some(value) => value
            .as_array()
            .ok_or_else(|| "schemas must be an array".to_owned())?
            .as_slice(),
        None => return Ok(Vec::new()),
    };
    let state = SchemaServiceState::from_builtin()?;
    let (snapshot, mut messages) = match client(registry)?.load_snapshot() {
        Ok(snapshot) => (Some(snapshot), Vec::new()),
        Err(error) => (None, vec![format!("schema catalog unavailable: {error}")]),
    };
    let app_id = doc.get("app_id").and_then(Value::as_str);
    for schema in schemas {
        let name = schema
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("Draft");
        let findings = advise_schema(&state, snapshot.as_ref(), app_id, schema)?;
        for message in findings
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|finding| finding["message"].as_str())
        {
            messages.push(format!("{name}: {message}"));
        }
    }
    Ok(messages)
}
