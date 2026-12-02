//! One HTTP/1.1 request over the node's Unix socket. The request says `Connection: close`, so the
//! reply ends where the node closes the socket.

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use crate::error::{Error, Result};

/// A reply: status, `Retry-After`, and the decoded body.
pub(crate) struct Response {
    pub status: u16,
    pub retry_after: Option<u64>,
    pub body: Vec<u8>,
}

/// A request: the method, the path, headers and a JSON body.
pub(crate) struct Request<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub headers: &'a [(&'a str, String)],
    pub body: Option<&'a [u8]>,
}

fn transport(what: &str, error: &std::io::Error) -> Error {
    Error::Transport(format!("{what}: {error}"))
}

pub(crate) fn send(socket: &Path, timeout: Duration, request: &Request<'_>) -> Result<Response> {
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nConnection: close\r\n",
        request.method, request.path
    );
    for (name, value) in request.headers {
        if value.bytes().any(|byte| byte == b'\r' || byte == b'\n') {
            return Err(Error::Request(format!(
                "the header {name} holds a line break"
            )));
        }
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if let Some(body) = request.body {
        head.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        ));
    }
    head.push_str("\r\n");

    let mut stream = UnixStream::connect(socket)
        .map_err(|error| transport(&format!("connect {}", socket.display()), &error))?;
    stream
        .set_read_timeout(Some(timeout))
        .and_then(|()| stream.set_write_timeout(Some(timeout)))
        .map_err(|error| transport("set the timeout", &error))?;
    stream
        .write_all(head.as_bytes())
        .map_err(|error| transport("write the request", &error))?;
    if let Some(body) = request.body {
        stream
            .write_all(body)
            .map_err(|error| transport("write the request body", &error))?;
    }
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|error| transport("read the reply", &error))?;
    parse(&raw)
}

fn parse(raw: &[u8]) -> Result<Response> {
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| Error::Unexpected("the reply has no header end".into()))?;
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let body = &raw[split + 4..];
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| Error::Unexpected(format!("no status line in the reply: {head}")))?;
    let mut chunked = false;
    let mut content_length: Option<usize> = None;
    let mut retry_after = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let (name, value) = (name.trim().to_ascii_lowercase(), value.trim());
        if name == "transfer-encoding" && value.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        } else if name == "content-length" {
            let parsed = value.parse::<usize>().map_err(|_| {
                Error::Unexpected(format!("invalid Content-Length header: {value}"))
            })?;
            if content_length.is_some_and(|prev| prev != parsed) {
                return Err(Error::Unexpected(
                    "conflicting Content-Length headers in reply".into(),
                ));
            }
            content_length = Some(parsed);
        } else if name == "retry-after" {
            retry_after = value.parse::<u64>().ok();
        }
    }
    let body = if chunked {
        decode_chunked(body)?
    } else if let Some(expected) = content_length {
        if body.len() != expected {
            return Err(Error::Unexpected(format!(
                "reply body length {} differs from Content-Length {expected}",
                body.len()
            )));
        }
        body.to_vec()
    } else {
        body.to_vec()
    };
    Ok(Response {
        status,
        retry_after,
        body,
    })
}

fn decode_chunked(mut rest: &[u8]) -> Result<Vec<u8>> {
    let bad = |what: &str| Error::Unexpected(format!("a chunked reply is {what}"));
    let mut out = Vec::new();
    loop {
        let line_end = rest
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or_else(|| bad("cut off in a chunk header"))?;
        let size_text = String::from_utf8_lossy(&rest[..line_end]).into_owned();
        let size_hex = size_text.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| bad("not valid: a chunk size is not hexadecimal"))?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            return Ok(out);
        }
        let next = size
            .checked_add(2)
            .ok_or_else(|| bad("not valid: chunk size overflow"))?;
        if rest.len() < next {
            return Err(bad("cut off in a chunk"));
        }
        if &rest[size..next] != b"\r\n" {
            return Err(bad("not valid: missing CRLF after chunk"));
        }
        out.extend_from_slice(&rest[..size]);
        rest = &rest[next..];
    }
}
