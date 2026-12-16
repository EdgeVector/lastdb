//! The list limit of an operation (`x-lastdb-batch-limit`): a longer list is sent in parts and
//! the replies joined, or, on a route that does not split, refused before anything is sent.

use crate::method::path_arg;
use crate::model::Operation;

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

pub fn batch_block(op: &Operation) -> String {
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
