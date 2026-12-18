//! OpenAPI 3.1.0 generators for the app socket (`contracts/snapshots/lastdb-app-api.openapi.json`)
//! and the owner socket (`contracts/snapshots/lastdb-owner-api.openapi.json`).
//!
//! `paths` come from [`lastdb_api::route::ROUTES`]; `components.schemas` come from the request and
//! reply types of those routes. Nothing here restates a shape by hand.

use schemars::SchemaGenerator;
use serde_json::{json, Map, Value};

use lastdb_api::limits::{
    APP_MAX_BODY_BYTES, CHANGES_KEPT, CHANGES_PAGE_CAP, CHANGES_PAGE_DEFAULT,
    MANIFEST_ACCESS_ENTRIES, MAX_MUTATIONS, READS_PER_REQUEST, READ_PAGE_CAP, READ_PAGE_DEFAULT,
};
use lastdb_api::route::Surface;
use lastdb_api::version::APP_API_VERSION;

mod normalize;
mod owner;
mod paths;

pub use owner::owner_api_document;

/// Marker present in `info.description` of every generated document.
pub const GENERATED_MARK: &str = "Generated from the lastdb_api crate";

/// The component schemas of one surface: every route's request and reply types, the error
/// envelope, and `extra`.
fn component_schemas(surface: Surface, extra: fn(&mut SchemaGenerator)) -> Map<String, Value> {
    let mut generator = SchemaGenerator::default();
    lastdb_api::route::register_schemas(&mut generator, surface);
    let _ = generator.subschema_for::<lastdb_api::ErrorEnvelope>();
    extra(&mut generator);
    normalize::schemas(generator.definitions().clone())
}

/// `x-lastdb-launcher-environment`: variable name to description, from [`lastdb_api::LaunchEnvironment`].
fn launcher_environment() -> Map<String, Value> {
    let schema = schemars::schema_for!(lastdb_api::LaunchEnvironment).to_value();
    schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|props| {
            props
                .iter()
                .map(|(name, prop)| {
                    let description = prop.get("description").cloned().unwrap_or(Value::Null);
                    (name.clone(), description)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `x-lastdb-socket`: how a client finds the socket and its app id, from
/// [`lastdb_api::limits::sockets::SOCKET_RULE`].
fn socket_rule() -> Value {
    let rule = lastdb_api::limits::sockets::SOCKET_RULE;
    json!({
        "description": "An explicit client path takes precedence, followed by nonempty path_env. AppClient in Rust and TypeScript defaults to <home>/app_socket. Owner and legacy clients default to <home>/owner_socket. The home is nonempty home_env or default_home under the user's home directory. A leading ~/ in either variable is the user's home directory. The app id sent as X-LastDB-App is the caller's choice, else app_env when set and not empty.",
        "path_env": rule.path_env,
        "home_env": rule.home_env,
        "default_home": rule.default_home,
        "owner_socket": rule.owner_socket,
        "app_socket": rule.app_socket,
        "app_env": rule.app_env
    })
}

fn app_extra_schemas(generator: &mut SchemaGenerator) {
    let _ = generator.subschema_for::<lastdb_api::ManifestAccess>();
    let _ = generator.subschema_for::<lastdb_api::ListingAccess>();
    let _ = generator.subschema_for::<lastdb_api::AppManifest>();
    let _ = generator.subschema_for::<lastdb_api::LaunchEnvironment>();
}

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/lastdb-app-api.openapi.json`.
#[must_use]
pub fn app_api_document() -> Value {
    let schemas = component_schemas(Surface::App, app_extra_schemas);
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB app API",
            "version": APP_API_VERSION.to_string(),
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p lastdb_api_openapi --features schema --bin lastdb-api-openapi`. Do not edit: change the types under `contracts/lastdb_api`. The app API lastdbd serves: GET /app/v6/version identifies compatibility. GET /app/v6/features lists the supported app operations. info.version is x-lastdb-app-api-version, the one app API version the node binds: a change to a shape that exists, or a removal, raises it. The app socket accepts a request body of at most {APP_MAX_BODY_BYTES} bytes. The owner socket does not use that cap. A request object is closed: the node refuses an unknown field. A reply object is open (additionalProperties true): a client ignores a member it does not know, and reads a value of an x-lastdb-open enum that it does not know as unknown. A type that both a request and a reply carry is open. Every refusal is an ErrorEnvelope. A read that fails one item returns HTTP 200 and puts the same error envelope in that item."
            )
        },
        "x-lastdb-app-api-version": APP_API_VERSION,
        "x-lastdb-app-socket-max-body-bytes": APP_MAX_BODY_BYTES,
        "x-lastdb-error-http-status": normalize::error_http_status(),
        "x-lastdb-limits": {
            "reads_per_request": READS_PER_REQUEST,
            "mutations_per_request": MAX_MUTATIONS,
            "read_page_default": READ_PAGE_DEFAULT,
            "read_page_cap": READ_PAGE_CAP,
            "changes_page_default": CHANGES_PAGE_DEFAULT,
            "changes_page_cap": CHANGES_PAGE_CAP,
            "changes_kept": CHANGES_KEPT,
            "manifest_access_entries": MANIFEST_ACCESS_ENTRIES
        },
        "x-lastdb-launcher-environment": launcher_environment(),
        "x-lastdb-socket": socket_rule(),
        "x-lastdb-app-manifest": { "$ref": "#/components/schemas/AppManifest" },
        "security": [{}, { "app": [] }],
        "paths": paths::paths(Surface::App),
        "components": {
            "securitySchemes": paths::security_schemes(),
            "responses": paths::responses(),
            "schemas": schemas
        }
    })
}
