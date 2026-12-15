//! One client method of an operation or of one of its actions, and the route table entry of
//! an operation.

use crate::model::{fail, pascal, Body, Fallible, Header, Operation};

const RUST_KEYWORDS: [&str; 12] = [
    "type", "match", "ref", "move", "self", "fn", "mod", "use", "loop", "where", "async", "await",
];

/// A list over its limit is sent in parts and the replies are joined.
const BATCH: &str = "        if request.@@FIELD@@.len() > @@LIMIT@@ {
            let mut template = request.clone();
            template.@@FIELD@@ = Vec::new();
            let mut joined: Option<@@JOINED@@> = None;
            let mut completed = 0usize;
            for chunk in request.@@FIELD@@.chunks(@@LIMIT@@) {
                let mut part = template.clone();
                part.@@FIELD@@ = chunk.to_vec();
                let answer: @@JOINED@@ = body(&part)
                    .and_then(|body| self.exchange(&@@ROUTE@@, @@PATH@@, Some(body.as_slice()), options))
                    .and_then(|reply| {
                        if reply.status == @@STATUS@@ {
                            parse::<@@JOINED@@>(&@@ROUTE@@, &reply)
                        } else {
                            Err(Error::Unexpected(format!(
                                \"@@ID@@ answered {} to one part of a split list; expected @@STATUS@@\",
                                reply.status
                            )))
                        }
                    })
                    .and_then(|answer| {
                        if answer.@@REPLY_FIELD@@.len() != chunk.len() {
                            return Err(Error::Unexpected(format!(
                                \"@@ID@@ answered {} results for {} items in one split part\",
                                answer.@@REPLY_FIELD@@.len(),
                                chunk.len()
                            )));
                        }@@SUM_CHECK@@
                        Ok(answer)
                    })
                    .map_err(|error| split_error(completed, error))?;
                if let Some(joined) = joined.as_mut() {
                    joined.@@REPLY_FIELD@@.extend(answer.@@REPLY_FIELD@@);@@SUM@@
                } else {
                    joined = Some(answer);
                }
                completed += chunk.len();
            }
            let joined = joined
                .filter(|joined| joined.@@REPLY_FIELD@@.len() == request.@@FIELD@@.len())
                .ok_or_else(|| {
                    Error::Unexpected(format!(
                        \"@@ID@@: the joined reply does not answer {} items\",
                        request.@@FIELD@@.len()
                    ))
                })?;
            return @@FINISH@@;
        }";

/// A list over its limit on a route that does not split (a write): refused before anything is
/// sent, because the list is one atomic request.
const WHOLE: &str = "        if request.@@FIELD@@.len() > @@LIMIT@@ {
            return Err(Error::Request(format!(
                \"@@ID@@ takes at most @@LIMIT@@ @@FIELD@@ in one request; this one has {}\",
                request.@@FIELD@@.len()
            )));
        }";

/// `x-lastdb-item-retry`: the items whose result is a retryable refusal are sent again on their
/// own, in order, with the call's retry policy, and each new result takes the item's place.
/// After the last run a failed item keeps its refusal.
const ITEM_RETRY: &str = "        let mut merged = send(request)?;
        let retry = options.retry.unwrap_or(self.retry);
        for run in 1..retry.attempts {
            let failed: Vec<usize> = merged
                .@@REPLY_FIELD@@
                .iter()
                .enumerate()
                .filter_map(|(index, item)| {
                    lastdb_api::route::ItemResult::item_error(item)
                        .is_some_and(|envelope| envelope.error.retryable)
                        .then_some(index)
                })
                .collect();
            if failed.is_empty() {
                break;
            }
            sleep(retry.wait(run, None));
            let mut again = request.clone();
            again.@@FIELD@@ = failed
                .iter()
                .map(|&index| request.@@FIELD@@[index].clone())
                .collect();
            let answer = send(&again)?;
            if answer.@@REPLY_FIELD@@.len() != failed.len() {
                return Err(Error::Unexpected(format!(
                    \"@@ID@@: the retry of {} failed items answered {} results\",
                    failed.len(),
                    answer.@@REPLY_FIELD@@.len()
                )));
            }
            for (index, item) in failed.into_iter().zip(answer.@@REPLY_FIELD@@) {
                merged.@@REPLY_FIELD@@[index] = item;
            }
        }
        Ok(merged)";

pub fn rs_str(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Doc comment lines of `text`, wrapped at 92 characters.
fn doc(text: &str, indent: &str) -> String {
    let mut lines: Vec<String> = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        if !line.is_empty() && line.chars().count() + 1 + word.chars().count() > 92 {
            lines.push(std::mem::take(&mut line));
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(word);
    }
    if !line.is_empty() {
        lines.push(line);
    }
    lines
        .iter()
        .map(|part| format!("{indent}/// {part}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn ident<'a>(name: &'a str, location: &str) -> Fallible<&'a str> {
    let mut chars = name.chars();
    let usable = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !RUST_KEYWORDS.contains(&name);
    if usable {
        Ok(name)
    } else {
        fail(
            location,
            &format!("{name:?} is not a usable Rust identifier"),
        )
    }
}

fn header_line(header: &Header) -> String {
    let source = header.option.as_ref().map_or_else(
        || format!("Source::{}", pascal(&header.source)),
        |option| format!("Source::Caller(CallerHeader::{})", pascal(option)),
    );
    format!(
        "        Header {{\n            name: {},\n            required: {},\n            source: {source},\n        }},",
        rs_str(&header.name),
        header.required
    )
}

pub fn route_const(op: &Operation) -> String {
    let statuses: Vec<&str> = op.responses.keys().map(String::as_str).collect();
    let errors: Vec<String> = op.errors.iter().map(|code| rs_str(code)).collect();
    let mut lines = vec![
        format!("    /// `{} {}`.", op.method, op.path),
        format!(
            "    pub(super) const {}: RouteFacts = RouteFacts {{",
            op.const_name
        ),
        format!("        id: {},", rs_str(&op.id)),
        format!("        method: {},", rs_str(&op.method)),
        format!("        statuses: &[{}],", statuses.join(", ")),
        format!("        errors: &[{}],", errors.join(", ")),
        "        headers: &[".to_owned(),
    ];
    lines.extend(op.headers.iter().map(header_line));
    lines.push("        ],".to_owned());
    lines.push("    };".to_owned());
    lines.join("\n")
}

fn path_expr(op: &Operation) -> Fallible<String> {
    if op.path_params.is_empty() {
        return Ok(rs_str(&op.path));
    }
    let mut template = op.path.clone();
    let mut args = Vec::new();
    for param in &op.path_params {
        template = template.replace(&format!("{{{param}}}"), "{}");
        args.push(format!("encode_path({})", ident(param, &op.id)?));
    }
    Ok(format!(
        "format!({}, {})",
        rs_str(&template),
        args.join(", ")
    ))
}

fn path_arg(op: &Operation) -> &'static str {
    if op.path_params.is_empty() {
        "path"
    } else {
        "&path"
    }
}

fn batch_block(op: &Operation) -> String {
    let Some(batch) = &op.batch else {
        return String::new();
    };
    if !batch.split {
        return WHOLE
            .replace("@@FIELD@@", &batch.field)
            .replace("@@LIMIT@@", &batch.limit.to_string())
            .replace("@@ID@@", &op.id);
    }
    let route = format!("routes::{}", op.const_name);
    let sum = batch.sum_field.as_ref().map_or_else(String::new, |sum| {
        format!("\n                    joined.{sum} += answer.{sum};")
    });
    let sum_check = batch.sum_field.as_ref().map_or_else(String::new, |sum| {
        format!(
            "\n                        if answer.{sum} != chunk.len() {{\n                            return Err(Error::Unexpected(format!(\n                                \"{} answered written count {{}} for {{}} items in one split part\",\n                                answer.{sum},\n                                chunk.len()\n                            )));\n                        }}",
            op.id
        )
    });
    let finish = if batch.schema == op.reply {
        "Ok(joined)".to_owned()
    } else {
        format!("retype(&{route}, &joined)")
    };
    BATCH
        .replace("@@FIELD@@", &batch.field)
        .replace("@@REPLY_FIELD@@", &batch.reply_field)
        .replace("@@LIMIT@@", &batch.limit.to_string())
        .replace("@@JOINED@@", &batch.schema)
        .replace("@@ROUTE@@", &route)
        .replace("@@SUM_CHECK@@", &sum_check)
        .replace("@@PATH@@", path_arg(op))
        .replace("@@STATUS@@", &batch.status)
        .replace("@@ID@@", &op.id)
        .replace("@@SUM@@", &sum)
        .replace("@@FINISH@@", &finish)
}

fn route_type(op: &Operation) -> String {
    format!("lastdb_api::route::{}Route", pascal(&op.id))
}

fn success_parse(op: &Operation, route: &str, call: &Method<'_>) -> String {
    let generic_action = call.action.is_none() && !op.actions.is_empty();
    if op.body == Body::Json && (op.batch.is_some() || generic_action) {
        let route_type = route_type(op);
        return format!(
            "        <{route_type} as lastdb_api::route::Route>::decode_for(request, reply.status, &reply.body)\n            .ok_or_else(|| Error::Unexpected(format!(\"{{}} answered undeclared success status {{}}\", {route}.id, reply.status)))?\n            .map_err(|error| Error::Unexpected(format!(\"{{}} (HTTP {{}}): reply does not match the request: {{error}}\", {route}.id, reply.status)))"
        );
    }
    if op.responses.len() == 1 {
        return format!("        parse(&{route}, &reply)");
    }
    let arms = op
        .responses
        .iter()
        .map(|(status, schema)| {
            format!(
                "            {status} => parse::<{schema}>(&{route}, &reply).map({}::from),",
                op.reply
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "        match reply.status {{\n{arms}\n            _ => parse(&{route}, &reply),\n        }}"
    )
}

fn query_lines(op: &Operation) -> Fallible<String> {
    let mut lines = vec!["        let mut query: Vec<(&str, String)> = Vec::new();".to_owned()];
    for query in &op.query {
        let name = ident(&query.name, &op.id)?;
        let convert = if query.is_string {
            "clone"
        } else {
            "to_string"
        };
        let key = rs_str(&query.name);
        if query.required {
            lines.push(format!(
                "        query.push(({key}, request.{name}.{convert}()));"
            ));
        } else {
            lines.push(format!(
                "        if let Some(value) = &request.{name} {{\n            query.push(({key}, value.{convert}()));\n        }}"
            ));
        }
    }
    Ok(lines.join("\n"))
}

/// One client method: the operation itself, or one action of it (`action` is its name).
pub struct Method<'a> {
    pub name: &'a str,
    pub request: Option<&'a str>,
    pub reply: &'a str,
    pub action: Option<&'a str>,
}

fn method_summary(op: &Operation, call: &Method<'_>) -> String {
    call.action.map_or_else(
        || format!("`{} {}`. {}", op.method, op.path, op.summary),
        |action| {
            format!(
                "`{} {}` action `{action}`. {}",
                op.method, op.path, op.summary
            )
        },
    )
}

pub fn method(op: &Operation, call: &Method<'_>) -> Fallible<String> {
    let mut args = vec!["&self".to_owned()];
    for param in &op.path_params {
        args.push(format!("{}: &str", ident(param, &op.id)?));
    }
    let request = call.request.unwrap_or_default();
    let route = format!("routes::{}", op.const_name);
    let mut body = Vec::new();
    if op.owner_only && !matches!(op.id.as_str(), "version" | "health") {
        body.push("        self.check_owner_version(options)?;".to_owned());
    }
    let send_body = match op.body {
        Body::Query => {
            args.push(format!("request: &{request}"));
            body.push(query_lines(op)?);
            let base = path_expr(op)?;
            let base = if op.path_params.is_empty() {
                base
            } else {
                format!("&{base}")
            };
            body.push(format!("        let path = with_query({base}, &query);"));
            "None"
        }
        Body::Json => {
            body.push(format!("        let path = {};", path_expr(op)?));
            args.push(format!("request: &{request}"));
            if call.action.is_none() && op.batch.is_some() {
                body.push(batch_block(op));
            }
            body.push("        let body = body(request)?;".to_owned());
            "Some(body.as_slice())"
        }
        Body::OptionalJson => {
            body.push(format!("        let path = {};", path_expr(op)?));
            args.push(format!("request: Option<&{request}>"));
            body.push("        let body = request.map(body).transpose()?;".to_owned());
            "body.as_deref()"
        }
        Body::None => {
            body.push(format!("        let path = {};", path_expr(op)?));
            "None"
        }
    };
    let path = if op.body == Body::Query {
        "&path"
    } else {
        path_arg(op)
    };
    args.push("options: &CallOptions".to_owned());
    let mut lines = vec![
        doc(&method_summary(op, call), "    "),
        "    ///".to_owned(),
        "    /// # Errors".to_owned(),
        "    /// A transport failure, the node's refusal, or a reply that is not the contract type."
            .to_owned(),
        format!("    pub fn {}({}) -> Result<{}> {{", call.name, args.join(", "), call.reply),
    ];
    body.push(format!(
        "        let reply = self.exchange(&{route}, {path}, {send_body}, options)?;"
    ));
    body.push(success_parse(op, &route, call));
    let item_retry = op
        .batch
        .as_ref()
        .filter(|_| op.item_retry && call.action.is_none());
    if let Some(batch) = item_retry {
        // The one call becomes the closure `send`, which the item retry calls again with the
        // failed items only.
        lines.push(format!(
            "        let send = |request: &{request}| -> Result<{}> {{",
            call.reply
        ));
        for line in body.join("\n").lines() {
            lines.push(if line.is_empty() {
                String::new()
            } else {
                format!("    {line}")
            });
        }
        lines.push("        };".to_owned());
        lines.push(
            ITEM_RETRY
                .replace("@@FIELD@@", &batch.field)
                .replace("@@REPLY_FIELD@@", &batch.reply_field)
                .replace("@@ID@@", &op.id),
        );
    } else {
        lines.extend(body);
    }
    lines.push("    }".to_owned());
    Ok(lines.join("\n"))
}
