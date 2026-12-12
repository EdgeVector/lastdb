//! Review, plan, recommend, and rank entry points for `lastdb app`.

use super::plan::DraftDocument;
use super::registry::{prepare_definition, resolve_environment, RegistryClient, RegistrySnapshot};
use crate::cli_defs::{
    AdvisorRegistryArgs, AppPlanArgs, AppRankArgs, AppRecommendArgs, AppReviewArgs,
};
use fold_db::schema::{schema_superset::incompatible_declaration_diffs, Schema};
use lastdb_api::DatabasesSchema;
use schema_service_core::{
    advice::{AdviceEvidence, AdviceFinding, AdviceKind, SchemaAdviceRequest},
    ranking::RankDocument,
    SchemaServiceState,
};
use schema_types::DeclarativeSchemaDefinition;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};
use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;

/// A command's output with the advisor findings for its draft added.
#[derive(Serialize)]
struct WithFindings<T> {
    #[serde(flatten)]
    body: T,
    findings: Vec<AdviceFinding>,
}

/// One schema's findings in `lastdb app review --json`.
#[derive(Serialize)]
struct SchemaFindings<'a> {
    schema: &'a str,
    findings: Vec<AdviceFinding>,
}

fn read_input<T: DeserializeOwned>(input: &str) -> Result<T, String> {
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
    RegistryClient::new(
        resolve_environment(registry.env.as_deref())?,
        &registry.channel,
    )
}

/// A draft schema as the contract declaration. A `retention` entry is an
/// install option, not part of the declaration, so it is dropped first.
fn prepare_schema(schema: &DraftDocument) -> Result<DatabasesSchema, String> {
    let mut prepared = schema.clone();
    if let Some(object) = prepared.as_object_mut() {
        object.remove("retention");
    }
    serde_json::from_value(prepared).map_err(|error| format!("not a schema declaration: {error}"))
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

fn dev_node_definitions() -> BTreeMap<String, DeclarativeSchemaDefinition> {
    if std::env::var("LASTDB_DEV_ACTIVE").as_deref() != Ok("1") {
        return BTreeMap::new();
    }
    let Ok((_, sock)) = crate::uds_client::resolve_client_home_and_socket(None) else {
        return BTreeMap::new();
    };
    let query = lastdb_api::ListSchemasQuery {
        include_definitions: Some(true),
        ..lastdb_api::ListSchemasQuery::default()
    };
    let Ok(reply) = crate::uds_client::Client::at(&sock)
        .timeout(Duration::from_secs(5))
        .call::<lastdb_api::route::ListSchemasRoute>(&query)
    else {
        return BTreeMap::new();
    };
    reply
        .schemas
        .into_iter()
        .filter_map(|row| {
            let def = row.definition.flatten()?;
            // The node's stored definition and the schema crate's definition share one
            // wire form; the schema crate's type carries the comparison rules.
            let parsed_def: DeclarativeSchemaDefinition =
                serde_json::from_value(serde_json::to_value(def).ok()?).ok()?;
            Some((parsed_def.name.clone(), parsed_def))
        })
        .collect()
}

fn diff_field_name(diff: &str) -> Option<String> {
    let after = diff.strip_prefix("field '")?;
    let end = after.find('\'')?;
    Some(after[..end].to_owned())
}

fn add_immutable_diff_findings(
    findings: &mut Vec<AdviceFinding>,
    snapshot: Option<&RegistrySnapshot>,
    dev_schemas: &BTreeMap<String, DeclarativeSchemaDefinition>,
    app_id: Option<&str>,
    schema: &DatabasesSchema,
) {
    let Some(app_id) = app_id else {
        return;
    };
    let Ok(draft_def) = prepare_definition(app_id, schema) else {
        return;
    };
    let draft_schema = Schema::from(draft_def);
    let mut seen_diffs = HashSet::new();
    let mut sources: Vec<(&str, &DeclarativeSchemaDefinition)> = Vec::new();
    if let Some(existing) = dev_schemas.get(&draft_schema.name) {
        sources.push(("installed dev node", existing));
    }
    if let Some(snapshot) = snapshot {
        for row in snapshot.catalog() {
            if row.app_id == app_id && row.definition.name == draft_schema.name {
                sources.push(("published registry", row.definition));
            }
        }
    }
    for (source_label, existing) in sources {
        let existing_schema = Schema::from(existing.clone());
        for diff in incompatible_declaration_diffs(&existing_schema, &draft_schema) {
            if !seen_diffs.insert(diff.clone()) {
                continue;
            }
            findings.push(AdviceFinding {
                kind: AdviceKind::SameNameDifferentMeaning,
                field: diff_field_name(&diff),
                message: format!(
                    "Incompatible change against {source_label} schema '{}': {diff}; declare a new schema name or keep the existing definition.",
                    draft_schema.name
                ),
                evidence: AdviceEvidence::default(),
            });
        }
    }
}

fn advise_schema(
    state: &SchemaServiceState,
    snapshot: Option<&RegistrySnapshot>,
    dev_schemas: &BTreeMap<String, DeclarativeSchemaDefinition>,
    app_id: Option<&str>,
    schema: &DraftDocument,
) -> Result<Vec<AdviceFinding>, String> {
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
    add_immutable_diff_findings(
        &mut advice.findings,
        snapshot,
        dev_schemas,
        app_id,
        &request.schema,
    );
    Ok(advice.findings)
}

fn findings_for_draft(
    draft: &DraftDocument,
    registry: &AdvisorRegistryArgs,
) -> Result<Vec<AdviceFinding>, String> {
    let state = SchemaServiceState::from_builtin()?;
    let snapshot = load_optional_snapshot(registry)?;
    let dev_schemas = BTreeMap::new();
    advise_schema(&state, snapshot.as_ref(), &dev_schemas, None, draft)
}

fn review_document(
    input: &DraftDocument,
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
    let dev_schemas = dev_node_definitions();
    let app_id = doc.get("app_id").and_then(DraftDocument::as_str);
    let mut reports = Vec::new();
    for schema in schemas {
        let name = schema
            .get("name")
            .and_then(DraftDocument::as_str)
            .unwrap_or("Draft");
        let findings = advise_schema(&state, snapshot.as_ref(), &dev_schemas, app_id, schema)?;
        if machine_readable {
            reports.push(SchemaFindings {
                schema: name,
                findings,
            });
        } else {
            println!("{name}");
            if findings.is_empty() {
                println!("  No findings.");
            }
            for finding in &findings {
                println!("  {}", finding.message);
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
    let input: DraftDocument = read_input(&args.input)?;
    review_document(&input, args.json, &args.registry)
}

pub(crate) fn plan(args: &AppPlanArgs) -> Result<(), String> {
    let draft: DraftDocument = read_input(&args.input)?;
    let proposal = super::plan::schema(&draft, &args.id, &args.ordered)?;
    let findings = findings_for_draft(&draft, &args.registry)?;
    let output = WithFindings {
        body: proposal,
        findings,
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&output).map_err(|error| error.to_string())?
    );
    Ok(())
}

pub(crate) fn recommend(args: &AppRecommendArgs) -> Result<(), String> {
    if args.input == "-" && args.queries == "-" {
        return Err("supply either the draft or the queries on standard input, not both".into());
    }
    let draft: DraftDocument = read_input(&args.input)?;
    let queries: Vec<super::recommend::QueryInput> = read_input(&args.queries)?;
    let recommendation = super::recommend::schema(&draft, &queries, args.primary.as_deref())?;
    let findings = findings_for_draft(&draft, &args.registry)?;
    let output = WithFindings {
        body: recommendation,
        findings,
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&output).map_err(|error| error.to_string())?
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
    manifest: &lastdb_api::local::AppManifest,
    env: &str,
    channel: &str,
) -> Vec<String> {
    let registry = AdvisorRegistryArgs {
        env: Some(env.to_owned()),
        channel: channel.to_owned(),
    };
    match review_messages(manifest, &registry) {
        Ok(messages) => messages,
        Err(error) => vec![format!("schema advice unavailable: {error}")],
    }
}

fn review_messages(
    manifest: &lastdb_api::local::AppManifest,
    registry: &AdvisorRegistryArgs,
) -> Result<Vec<String>, String> {
    if manifest.schemas.is_empty() {
        return Ok(Vec::new());
    }
    let state = SchemaServiceState::from_builtin()?;
    let (snapshot, mut messages) = match client(registry)?.load_snapshot() {
        Ok(snapshot) => (Some(snapshot), Vec::new()),
        Err(error) => (None, vec![format!("schema catalog unavailable: {error}")]),
    };
    let dev_schemas = dev_node_definitions();
    let app_id = Some(manifest.app_id.as_str());
    for schema in &manifest.schemas {
        // The advisor reviews drafts as JSON, so a typed manifest schema is encoded first.
        let draft = serde_json::to_value(schema).map_err(|error| error.to_string())?;
        let findings = advise_schema(&state, snapshot.as_ref(), &dev_schemas, app_id, &draft)?;
        for finding in findings {
            messages.push(format!("{}: {}", schema.name, finding.message));
        }
    }
    Ok(messages)
}
