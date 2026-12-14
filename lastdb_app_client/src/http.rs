//! The one hand-written part of the client: move the bytes of one HTTP/1.1 request over the
//! node's Unix socket and return the status, the headers and the body. Everything else, from
//! the routes to the retries, is generated from the contract by `build.rs`.
//!
//! The request says `Connection: close`, so the reply ends where the node closes the socket.

use crate::framing;
use std::io::{Error, ErrorKind, Read, Result, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

/// One reply: the HTTP status, the headers and the decoded body.
pub(crate) struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Send one request to the socket at `socket` and read the whole reply. `timeout` bounds each
/// socket read and write.
pub(crate) fn send(
    socket: &Path,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<Response> {
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nConnection: close\r\n"
    );
    for (name, value) in headers {
        if value.bytes().any(|byte| byte == b'\r' || byte == b'\n') {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!("the header {name} holds a line break"),
            ));
        }
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if let Some(body) = body {
        head.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        ));
    }
    head.push_str("\r\n");

    let mut stream = UnixStream::connect(socket)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(head.as_bytes())?;
    if let Some(body) = body {
        stream.write_all(body)?;
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let mut fields = [httparse::EMPTY_HEADER; framing::MAX_HEADERS];
    let reply = framing::parse(&raw, &mut fields)?;
    Ok(Response {
        status: reply.status,
        headers: reply.headers,
        body: reply.body.into_owned(),
    })
}
