//! One operation of an OpenAPI document as the SDK model reads it: the request and reply
//! schemas, the success statuses, the parameters and headers, the list limit, the item retry
//! and the actions.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::model::{
    fail, header_option, is_ident, ref_name, snake, template_params, text, Action, Batch, Body,
    Fallible, Header, Operation, Query, HEADER_SOURCES, REF_PREFIX,
};

fn success_responses(op: &Value, location: &str) -> Fallible<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    if let Some(responses) = op.get("responses").and_then(Value::as_object) {
        for (status, response) in responses {
            if !status.starts_with('2') {
                continue;
            }
            let Some(schema) = response.pointer("/content/application~1json/schema") else {
                return fail(location, &format!("response {status} has no JSON schema"));
            };
            let name = ref_name(schema.get("$ref"), &format!("{location} {status}"))?;
            out.insert(status.clone(), name);
        }
    }
    if out.is_empty() {
        return fail(location, "no success response");
    }
    Ok(out)
}

fn properties<'a>(schemas: &'a Map<String, Value>, name: &str) -> Option<&'a Map<String, Value>> {
    schemas.get(name)?.get("properties")?.as_object()
}

fn is_list(schemas: &Map<String, Value>, name: &str, field: &str) -> bool {
    properties(schemas, name)
        .and_then(|props| props.get(field))
        .and_then(|prop| text(prop, "type"))
        == Some("array")
}

fn batch_model(
    batch: &Value,
    request: Option<&str>,
    responses: &BTreeMap<String, String>,
    schemas: &Map<String, Value>,
    location: &str,
) -> Fallible<Batch> {
    let field = text(batch, "field");
    let reply_field = text(batch, "reply_field");
    let limit = batch
        .get("limit")
        .and_then(Value::as_u64)
        .filter(|l| *l > 0);
    let (Some(field), Some(reply_field), Some(limit)) = (field, reply_field, limit) else {
        return fail(
            location,
            "x-lastdb-batch-limit needs field, reply_field and a positive limit",
        );
    };
    let request = request.unwrap_or_default();
    if !is_list(schemas, request, field) {
        return fail(
            location,
            &format!("the request {request} has no list field {field}"),
        );
    }
    let found: Vec<(&String, &String)> = responses
        .iter()
        .filter(|(_, name)| is_list(schemas, name, reply_field))
        .collect();
    let [(status, schema)] = found.as_slice() else {
        return fail(
            location,
            &format!("exactly one success response must hold the list {reply_field}"),
        );
    };
    let Some(split) = batch.get("split").and_then(Value::as_bool) else {
        return fail(location, "x-lastdb-batch-limit needs split true or false");
    };
    let sum_field = text(batch, "sum_field").map(str::to_owned);
    if let Some(sum) = &sum_field {
        if !properties(schemas, schema).is_some_and(|props| props.contains_key(sum)) {
            return fail(location, &format!("the reply {schema} has no field {sum}"));
        }
    }
    Ok(Batch {
        field: field.to_owned(),
        reply_field: reply_field.to_owned(),
        limit,
        split,
        sum_field,
        status: (*status).clone(),
        schema: (*schema).clone(),
    })
}

/// `x-lastdb-item-retry`: after a reply, the client sends again only the list items whose result
/// is an `ErrorEnvelope` with a retryable code. Absent is false.
fn item_retry_model(
    op: &Value,
    body: &Body,
    batch: Option<&Batch>,
    reply: &str,
    schemas: &Map<String, Value>,
    location: &str,
) -> Fallible<bool> {
    match op.get("x-lastdb-item-retry") {
        None | Some(Value::Bool(false)) => return Ok(false),
        Some(Value::Bool(true)) => {}
        Some(_) => return fail(location, "x-lastdb-item-retry must be true or absent"),
    }
    let Some(batch) = batch.filter(|_| *body == Body::Json) else {
        return fail(
            location,
            "x-lastdb-item-retry needs a JSON body and x-lastdb-batch-limit",
        );
    };
    if batch.schema != reply {
        return fail(
            location,
            "x-lastdb-item-retry needs the list reply to be the reply type",
        );
    }
    let items = schemas.get(reply).and_then(|schema| {
        schema.pointer(&format!("/properties/{}/items/$ref", batch.reply_field))
    });
    let item = ref_name(items, &format!("{location} {} items", batch.reply_field))?;
    let error = format!("{REF_PREFIX}ErrorEnvelope");
    let has_error = schemas
        .get(&item)
        .and_then(|schema| schema.get("oneOf"))
        .and_then(Value::as_array)
        .is_some_and(|branches| {
            branches
                .iter()
                .any(|branch| text(branch, "$ref") == Some(error.as_str()))
        });
    if !has_error {
        return fail(
            location,
            &format!("x-lastdb-item-retry needs {item} to be a oneOf with an ErrorEnvelope branch"),
        );
    }
    Ok(true)
}

fn action_model(
    op: &Value,
    location: &str,
    schemas: &Map<String, Value>,
    op_id: &str,
) -> Fallible<Vec<Action>> {
    let requests = op.get("x-lastdb-action-requests");
    let replies = op.get("x-lastdb-action-replies");
    if requests.is_none() && replies.is_none() {
        return Ok(Vec::new());
    }
    let (Some(requests), Some(replies)) = (
        requests.and_then(Value::as_object),
        replies.and_then(Value::as_object),
    ) else {
        return fail(
            location,
            "x-lastdb-action-requests and x-lastdb-action-replies must be objects",
        );
    };
    if !requests.keys().eq(replies.keys()) {
        return fail(
            location,
            "x-lastdb-action-requests and x-lastdb-action-replies must name the same actions",
        );
    }
    let mut actions = Vec::new();
    for (action, request) in requests {
        let at = format!("{location} {action}");
        let request = ref_name(request.get("$ref"), &at)?;
        let reply = ref_name(replies.get(action).and_then(|r| r.get("$ref")), &at)?;
        for name in [&request, &reply] {
            if !schemas.contains_key(name) {
                return fail(
                    location,
                    &format!("action {action}: {name} is not a schema"),
                );
            }
        }
        actions.push(Action {
            rust_name: format!("{}_{}_action", snake(op_id), snake(action)),
            action: action.clone(),
            request,
            reply,
        });
    }
    Ok(actions)
}

struct Parameters {
    headers: Vec<Header>,
    path_params: Vec<String>,
    query: Vec<Query>,
}

fn parameters(op: &Value, location: &str) -> Fallible<Parameters> {
    let mut out = Parameters {
        headers: Vec::new(),
        path_params: Vec::new(),
        query: Vec::new(),
    };
    let list = op.get("parameters").and_then(Value::as_array);
    for param in list.into_iter().flatten() {
        let name = text(param, "name").unwrap_or_default().to_owned();
        let required = param.get("required").and_then(Value::as_bool) == Some(true);
        match text(param, "in") {
            Some("header") => {
                let source = text(param, "x-lastdb-header-source").unwrap_or_default();
                if !HEADER_SOURCES.contains(&source) {
                    return fail(
                        location,
                        &format!("header {name} has x-lastdb-header-source {source:?}"),
                    );
                }
                let option = if source == "caller" {
                    Some(header_option(&name)?)
                } else {
                    None
                };
                out.headers.push(Header {
                    name,
                    required,
                    source: source.to_owned(),
                    option,
                });
            }
            Some("path") => out.path_params.push(name),
            Some("query") => {
                let kind = param.pointer("/schema/type");
                let is_string = kind.and_then(Value::as_str) == Some("string")
                    || kind
                        .and_then(Value::as_array)
                        .is_some_and(|kinds| kinds.iter().any(|k| k.as_str() == Some("string")));
                out.query.push(Query {
                    name,
                    required,
                    is_string,
                });
            }
            other => {
                return fail(
                    location,
                    &format!("unsupported parameter location {other:?}"),
                );
            }
        }
    }
    Ok(out)
}

fn request_body(op: &Value, location: &str, has_query: bool) -> Fallible<(Body, Option<String>)> {
    let Some(body) = op.get("requestBody") else {
        return Ok((if has_query { Body::Query } else { Body::None }, None));
    };
    if has_query {
        return fail(location, "both a body and query parameters");
    }
    let Some(reference) = body.pointer("/content/application~1json/schema/$ref") else {
        return fail(location, "requestBody has no JSON schema $ref");
    };
    let request = ref_name(Some(reference), location)?;
    let required = body.get("required").and_then(Value::as_bool) == Some(true);
    Ok((
        if required {
            Body::Json
        } else {
            Body::OptionalJson
        },
        Some(request),
    ))
}

fn validate_success_mapping(
    reply: &str,
    responses: &BTreeMap<String, String>,
    schemas: &Map<String, Value>,
    location: &str,
) -> Fallible<()> {
    if responses.len() <= 1 {
        return Ok(());
    }
    let variants = schemas
        .get(reply)
        .and_then(|schema| schema.get("oneOf"))
        .and_then(Value::as_array)
        .ok_or_else(|| format!("{location}: multi-success reply {reply} must be a oneOf"))?
        .iter()
        .map(|variant| ref_name(variant.get("$ref"), &format!("{location} {reply}")))
        .collect::<Fallible<Vec<_>>>()?;
    for (status, schema) in responses {
        if !variants.contains(schema) {
            return fail(
                location,
                &format!("success response {status} schema {schema} is not a variant of {reply}"),
            );
        }
    }
    Ok(())
}

pub fn operation(
    method: &str,
    path: &str,
    op: &Value,
    schemas: &Map<String, Value>,
    owner_only: bool,
) -> Fallible<Operation> {
    let location = format!("{} {path}", method.to_uppercase());
    let location = location.as_str();
    let op_id = text(op, "operationId").unwrap_or_default();
    if !is_ident(op_id) {
        return fail(
            location,
            &format!("operationId {op_id:?} is not an identifier"),
        );
    }
    let params = parameters(op, location)?;
    if template_params(path) != params.path_params {
        return fail(location, "path parameters differ from the path template");
    }
    let (body, request) = request_body(op, location, !params.query.is_empty())?;
    let rust_request = text(op, "x-lastdb-request").map(str::to_owned);
    match body {
        Body::None if rust_request.is_some() => {
            return fail(location, "x-lastdb-request on a route without a request");
        }
        Body::Json | Body::OptionalJson if rust_request != request => {
            return fail(
                location,
                &format!(
                    "x-lastdb-request {rust_request:?} differs from the request body {request:?}"
                ),
            );
        }
        Body::Query if !rust_request.as_deref().is_some_and(is_ident) => {
            return fail(location, "a query route needs x-lastdb-request");
        }
        _ => {}
    }
    let reply = text(op, "x-lastdb-reply").unwrap_or_default().to_owned();
    if !schemas.contains_key(&reply) {
        return fail(
            location,
            &format!("x-lastdb-reply {reply:?} is not a schema"),
        );
    }
    let responses = success_responses(op, location)?;
    for name in request.iter().chain(responses.values()) {
        if !schemas.contains_key(name) {
            return fail(location, &format!("{name} is not a schema"));
        }
    }
    validate_success_mapping(&reply, &responses, schemas, location)?;
    let batch = op
        .get("x-lastdb-batch-limit")
        .map(|batch| batch_model(batch, request.as_deref(), &responses, schemas, location))
        .transpose()?;
    let item_retry = item_retry_model(op, &body, batch.as_ref(), &reply, schemas, location)?;
    let actions = action_model(op, location, schemas, op_id)?;
    let rust_name = snake(op_id);
    Ok(Operation {
        owner_only,
        id: op_id.to_owned(),
        const_name: rust_name.to_uppercase(),
        rust_name,
        method: method.to_uppercase(),
        path: path.to_owned(),
        summary: text(op, "summary")
            .unwrap_or_default()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" "),
        body,
        request,
        rust_request,
        query: params.query,
        reply,
        errors: op["responses"]
            .as_object()
            .into_iter()
            .flat_map(|map| map.keys())
            .filter(|code| !code.starts_with('2'))
            .cloned()
            .collect(),
        responses,
        headers: params.headers,
        path_params: params.path_params,
        batch,
        item_retry,
        actions,
    })
}
