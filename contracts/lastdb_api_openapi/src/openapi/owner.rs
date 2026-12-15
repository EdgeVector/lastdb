//! OpenAPI 3.1.0 generator for the owner socket API
//! (`contracts/snapshots/lastdb-owner-api.openapi.json`).

use serde_json::{json, Value};

use crate::openapi::{component_schemas, paths, socket_rule, GENERATED_MARK};
use lastdb_api::limits::sockets::OWNER_SOCKET_FILE_NAME;
use lastdb_api::route::Surface;
use lastdb_api::version::API_VERSION;

/// Every CLI output type. The outputs of `lastdb_api::cli::app_outputs` embed whole documents
/// of other contracts as type parameters; here they get the contract types the CLI prints, so
/// each output is in this document under the name the frozen command list gives it.
fn register_cli_outputs(generator: &mut schemars::SchemaGenerator) {
    use lastdb_api::cli::app_outputs::{
        AppShowSummary, PreviewSummary, PublishCheckSummary, SchemaFindings, StatusRow, UpgradeRow,
    };
    use lastdb_cloud_api::registry::{
        EntrySignedFields, OwnerAppInterface, OwnerAppTarball, PublishAppRequest, RankLinksDto,
        SignedAppKeyRotation, SignedAppRevocation,
    };
    use portable_formats::install_receipt::InstallReceipt as Receipt;
    lastdb_api::cli::register_schemas(generator);
    let _ = generator.subschema_for::<StatusRow<Receipt>>();
    let _ = generator.subschema_for::<UpgradeRow<Receipt, SignedAppRevocation>>();
    let _ = generator.subschema_for::<PublishCheckSummary<EntrySignedFields>>();
    let _ = generator.subschema_for::<PreviewSummary<PublishAppRequest>>();
    let _ = generator.subschema_for::<SchemaFindings<RankLinksDto>>();
    let _ = generator.subschema_for::<AppShowSummary<
        OwnerAppInterface,
        SignedAppKeyRotation,
        SignedAppRevocation,
        OwnerAppTarball,
    >>();
}

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/lastdb-owner-api.openapi.json`.
#[must_use]
pub fn owner_api_document() -> Value {
    let schemas = component_schemas(Surface::Owner, register_cli_outputs);
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB owner socket API",
            "version": API_VERSION.to_string(),
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p lastdb_api_openapi --features schema --bin lastdb-api-openapi -- --owner`. Do not edit: change the types under `contracts/lastdb_api`. Owner-only control and maintenance API served on `{OWNER_SOCKET_FILE_NAME}`. info.version is the node api_version; any change to this document changes it. The owner socket also serves every `/app/v6/*` route of `contracts/snapshots/lastdb-app-api.openapi.json` without requiring `X-LastDB-App` or enforcing the app body cap (an `X-LastDB-App` header is honored on `declare_schema`, `/api/v2/apps/declare-schema`, and `/api/v2/databases/{{database}}/apps/declare-schema` to apply cross-namespace `retention` and `field_keys` limits when it differs from `app_id`). A request object is closed; a reply object and a CLI output are open (additionalProperties true), and a reader ignores a member it does not know. Every refusal is an ErrorEnvelope."
            )
        },
        "x-lastdb-socket": socket_rule(),
        "paths": paths::paths(Surface::Owner),
        "components": {
            "responses": paths::responses(),
            "schemas": schemas
        }
    })
}
