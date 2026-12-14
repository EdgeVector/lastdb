//! The CLI and SDK both request Connection: close. Accept exactly one final node
//! response, with a length, plain chunking, or a body delimited by EOF.
use std::borrow::Cow;
use std::io::{Error, ErrorKind, Result};

pub(crate) struct Reply<'a> {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Cow<'a, [u8]>,
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

pub(crate) const MAX_HEADERS: usize = 128;

pub(crate) fn parse<'a>(raw: &'a [u8], fields: &mut [httparse::Header<'a>]) -> Result<Reply<'a>> {
    let mut response = httparse::Response::new(fields);
    let httparse::Status::Complete(end) = response
        .parse(raw)
        .map_err(|_| invalid("invalid HTTP reply headers"))?
    else {
        return Err(invalid("incomplete HTTP reply headers"));
    };
    // httparse also tolerates leading blank lines and LF-only separators.
    if !raw.starts_with(b"HTTP/1.")
        || raw.get(12) != Some(&b' ')
        || raw[..end]
            .windows(2)
            .any(|w| w[1] == b'\n' && w[0] != b'\r')
    {
        return Err(invalid("invalid HTTP status line or line endings"));
    }
    let status = response
        .code
        .filter(|c| (200..600).contains(c))
        .ok_or_else(|| invalid("invalid final HTTP status"))?;
    let mut headers = Vec::with_capacity(response.headers.len());
    let mut length = None;
    let mut chunked = false;
    for field in response.headers.iter() {
        let name = field.name.to_ascii_lowercase();
        let value =
            std::str::from_utf8(field.value).map_err(|_| invalid("non-UTF-8 reply header"))?;
        match name.as_str() {
            "content-length" => {
                if length.is_some() || chunked || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid("invalid or ambiguous Content-Length"));
                }
                length = Some(
                    value
                        .parse::<usize>()
                        .map_err(|_| invalid("invalid Content-Length"))?,
                );
            }
            "transfer-encoding" => {
                if length.is_some()
                    || chunked
                    || response.version != Some(1)
                    || !value.eq_ignore_ascii_case("chunked")
                {
                    return Err(invalid("unsupported or ambiguous Transfer-Encoding"));
                }
                chunked = true;
            }
            _ => {}
        }
        headers.push((name, value.to_owned()));
    }
    let rest = &raw[end..];
    if length.is_some_and(|n| n != rest.len()) {
        return Err(invalid("reply size differs from Content-Length"));
    }
    if matches!(status, 204 | 304) && (!rest.is_empty() || chunked) {
        return Err(invalid("unexpected body on a bodyless reply"));
    }
    let body = if chunked {
        Cow::Owned(decode_chunked(rest)?)
    } else {
        Cow::Borrowed(rest)
    };
    Ok(Reply {
        status,
        headers,
        body,
    })
}

// The node sends no chunk extensions or trailers. Refuse either instead of
// dropping unrecognised metadata after decoding an otherwise valid payload.
fn decode_chunked(mut rest: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let end = rest
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| invalid("incomplete chunk header"))?;
        let digits = &rest[..end];
        if !digits.iter().all(u8::is_ascii_hexdigit) {
            return Err(invalid("invalid chunk size or unsupported extension"));
        }
        let size = std::str::from_utf8(digits)
            .ok()
            .and_then(|s| usize::from_str_radix(s, 16).ok())
            .ok_or_else(|| invalid("invalid chunk size"))?;
        rest = &rest[end + 2..];
        let tail = rest
            .get(size..)
            .and_then(|bytes| bytes.strip_prefix(b"\r\n"))
            .ok_or_else(|| invalid("incomplete chunk or unsupported trailer"))?;
        if size == 0 {
            if !tail.is_empty() {
                return Err(invalid("extra bytes after the final chunk"));
            }
            return Ok(out);
        }
        out.extend_from_slice(&rest[..size]);
        rest = tail;
    }
}
