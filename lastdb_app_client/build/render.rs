//! The Rust client text of the SDK model: the route table, one method per operation and per
//! action, and the fixed code of `types.rs.in` and `client.rs.in` with the model's values.

use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::method::{method, route_const, rs_str, Method};
use crate::model::{pascal, snake, Fallible, Model, REF_PREFIX};

const TYPES: &str = include_str!("types.rs.in");
const CLIENT: &str = include_str!("client.rs.in");

/// The schema of the items of the list `field` of the schema `name`, when it is a `$ref`.
fn item_type(schemas: &Map<String, Value>, name: &str, field: &str) -> Option<String> {
    let reference = schemas
        .get(name)?
        .pointer(&format!("/properties/{field}/items/$ref"))?
        .as_str()?;
    let name = reference.strip_prefix(REF_PREFIX)?;
    name.rsplit('/').next().map(str::to_owned)
}

struct Parts {
    names: BTreeSet<String>,
    methods: Vec<String>,
    owner_methods: Vec<String>,
    routes: Vec<String>,
}

fn operations(model: &Model) -> Fallible<Parts> {
    let mut parts = Parts {
        names: [
            "ErrorCode",
            "ErrorEnvelope",
            "ErrorDetail",
            "ErrorReason",
            "AppVersionReply",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
        methods: Vec::new(),
        owner_methods: Vec::new(),
        routes: Vec::new(),
    };
    for op in &model.operations {
        parts.routes.push(route_const(op));
        parts.names.extend(op.rust_request.iter().cloned());
        parts.names.insert(op.reply.clone());
        parts.names.extend(op.responses.values().cloned());
        if let Some(batch) = &op.batch {
            parts.names.insert(batch.schema.clone());
            let request = op.request.as_deref().unwrap_or_default();
            parts
                .names
                .extend(item_type(&model.schemas, request, &batch.field));
            parts
                .names
                .extend(item_type(&model.schemas, &batch.schema, &batch.reply_field));
        }
        let methods = if op.owner_only {
            &mut parts.owner_methods
        } else {
            &mut parts.methods
        };
        let call = Method {
            name: &op.rust_name,
            request: op.rust_request.as_deref(),
            reply: &op.reply,
            action: None,
        };
        methods.push(method(op, &call)?);
        for action in &op.actions {
            parts.names.insert(action.request.clone());
            parts.names.insert(action.reply.clone());
            let call = Method {
                name: &action.rust_name,
                request: Some(action.request.as_str()),
                reply: &action.reply,
                action: Some(action.action.as_str()),
            };
            methods.push(method(op, &call)?);
        }
    }
    Ok(parts)
}

fn code_methods(model: &Model) -> String {
    let mut out = Vec::new();
    for code in &model.codes {
        out.push(format!(
            "    /// The refusal code `{code}`.\n    #[must_use]\n    pub fn is_{}(&self) -> bool {{\n        self.error.code == ErrorCode::{}\n    }}",
            snake(code),
            pascal(code)
        ));
    }
    out.join("\n\n")
}

fn joined(model: &Model, separator: &str, line: &dyn Fn(&str, &str) -> String) -> String {
    let lines: Vec<String> = model
        .caller_headers
        .iter()
        .map(|(name, option)| line(name, option))
        .collect();
    lines.join(separator)
}

/// The whole generated client.
pub fn generate(model: &Model) -> Fallible<String> {
    let parts = operations(model)?;
    let mut reexports = "pub use lastdb_api::{\n".to_owned();
    for name in &parts.names {
        reexports.push_str("    ");
        reexports.push_str(name);
        reexports.push_str(",\n");
    }
    reexports.push_str("};");
    let socket: Vec<String> = model
        .socket
        .iter()
        .map(|(key, value)| format!("    {key}: {},", rs_str(value)))
        .collect();
    let retryable: Vec<String> = model
        .retryable
        .iter()
        .map(|code| format!("    ErrorCode::{},", pascal(code)))
        .collect();
    let types = TYPES
        .replace("@@REEXPORTS@@", &reexports)
        .replace("@@OWNER_VERSION@@", &model.owner_version.to_string())
        .replace("@@APP_API_VERSION@@", &model.app_api_version.to_string())
        .replace("@@SOCKET@@", &socket.join("\n"))
        .replace("@@RETRYABLE@@", &retryable.join("\n"))
        .replace("@@CODE_METHODS@@", &code_methods(model))
        .replace("@@RETRY_ATTEMPTS@@", &model.retry[0].to_string())
        .replace("@@RETRY_DELAY_MS@@", &model.retry[1].to_string())
        .replace("@@RETRY_MAX_WAIT_MS@@", &model.retry[2].to_string())
        .replace("@@TIMEOUT_MS@@", &model.retry[3].to_string())
        .replace(
            "@@CALLER_FIELDS@@",
            &joined(model, "\n", &|name, option| {
                format!("    /// `{name}`.\n    pub {option}: Option<String>,")
            }),
        )
        .replace(
            "@@CALLER_NONE@@",
            &joined(model, "\n", &|_, option| format!("        {option}: None,")),
        )
        .replace(
            "@@CALLER_MATCH@@",
            &joined(model, "\n", &|_, option| {
                format!(
                    "            CallerHeader::{} => self.{option}.as_deref(),",
                    pascal(option)
                )
            }),
        )
        .replace(
            "@@CALLER_VARIANTS@@",
            &joined(model, "\n", &|_, option| format!("    {},", pascal(option))),
        )
        .replace(
            "@@CALLER_LIST@@",
            &joined(model, ", ", &|_, option| {
                format!("CallerHeader::{}", pascal(option))
            }),
        );
    let client = CLIENT
        .replace("@@METHODS@@", &parts.methods.join("\n\n"))
        .replace("@@OWNER_METHODS@@", &parts.owner_methods.join("\n\n"))
        .replace("@@ROUTES@@", &parts.routes.join("\n\n"));
    Ok(format!(
        "// Generated by build.rs from the OpenAPI snapshots lastdb-app-api.openapi.json and\n// lastdb-owner-api.openapi.json. Do not edit.\n\n{types}\n{client}"
    ))
}
