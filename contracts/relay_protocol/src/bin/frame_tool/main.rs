//! `frame-tool`: read, sign and change frames for the proofs, with the contract crates.
//!
//! A proof script holds no definition of a frame, of a label, of the wrapper or of a request
//! signature. It sends one JSON request on stdin and reads one JSON answer on stdout:
//!
//! - `{"view": ["<frame text>", ...]}`: one item for each text, the fields of its frame as
//!   `mutation_log::SignedEntry` reads it (only a frame whose signature verifies), or `null`.
//! - `{"segment": "<bytes of a log segment, base64url>"}`: the views of the frames the segment
//!   holds (`relay_protocol::segment_frames`), or `null` when the bytes are no segment of frames.
//! - `{"sign_data": {...}}`: `{"frame": "<frame text>"}`, a direct data entry at one place of a
//!   stream (`mutation_log::author_data`). The sealed bytes are given (`sealed`), or made here
//!   from `plain`, `read_key` and `nonce` with the wrapper of the protocol
//!   (`unified_crypto::seal`, bound to the place of the entry).
//! - `{"change_signature": "<frame text>"}`: `{"frame": ...}`, the same frame with a
//!   signature that does not verify (`mutation_log::refused_frames`).
//! - `{"sign_request": {...}}`: `{"headers": {...}}`, the headers of a signed relay request
//!   (`relay_protocol::sign_request_headers`).
//! - `{"signer": "<64 hex of an Ed25519 seed>"}`: `{"signer": "<64 hex>"}`, the public key
//!   of that seed, as a frame and the relay name its signer.
//!
//! Ids and keys are 64 hex characters; bytes are base64url without padding. A script gives the
//! random bytes and the time, which this crate may not draw.

#![allow(
    clippy::disallowed_methods,
    reason = "a program reads its input; the library of the crate does not"
)]

use std::collections::BTreeMap;
use std::io::Read;

use app_identity_crypto::SigningKey;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use mutation_log::{
    author_data, refused_frames, AuthorCtx, DataBody, Hex32, NodeKey, SignedEntry, StreamHead,
    StreamKind,
};
use relay_protocol::{request_host, segment_frames, sign_request_headers, SignInput};
use serde::{Deserialize, Serialize};

mod view;

use view::{view_of, View};

/// The one request on stdin.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Asked {
    /// The texts of the frames to read.
    View(Vec<String>),
    /// The bytes of a log segment.
    Segment(String),
    /// One direct data entry to sign.
    SignData(Box<SignData>),
    /// The text of a frame whose signature is to be changed.
    ChangeSignature(String),
    /// One relay request to sign.
    SignRequest(Box<SignRequest>),
    /// The Ed25519 seed whose public key (the signer) is asked.
    Signer(Hex32),
}

/// A direct data entry to sign, and its place on a stream.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignData {
    /// The Ed25519 seed of the signer.
    signing_key: Hex32,
    database: Hex32,
    stream: Hex32,
    seq: u64,
    /// The id of the entry before it; zeros at `seq` 1.
    prev: Hex32,
    time: u64,
    seen: Vec<Hex32>,
    /// The sealed bytes. Without them, `plain`, `read_key` and `nonce` are sealed here.
    sealed: Option<String>,
    /// The content to seal, as text.
    plain: Option<String>,
    read_key: Option<Hex32>,
    /// Twelve fresh random bytes.
    nonce: Option<String>,
    file: Option<Hex32>,
    proposal: Option<Hex32>,
}

/// A relay request to sign. The signer is the node of `signing_key`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignRequest {
    signing_key: Hex32,
    /// The base URL of the relay; the signature covers its host.
    relay_url: String,
    database_id: String,
    path: String,
    /// The exact request body.
    body: String,
    issued_at_secs: u64,
    /// 32 fresh random bytes, in hex.
    nonce: String,
}

#[derive(Serialize)]
struct SignedHeaders {
    headers: BTreeMap<&'static str, String>,
}

#[derive(Serialize)]
struct SignerOf {
    signer: String,
}

#[derive(Serialize)]
struct Signed {
    frame: String,
}

fn bytes_of(text: &str, what: &str) -> Result<Vec<u8>, String> {
    URL_SAFE_NO_PAD
        .decode(text.as_bytes())
        .map_err(|_| format!("`{what}` is not base64url"))
}

/// The sealed bytes of the entry: given, or sealed here to the place of the entry.
fn sealed_of(request: &SignData, signer: &NodeKey) -> Result<Vec<u8>, String> {
    if let Some(sealed) = &request.sealed {
        return bytes_of(sealed, "sealed");
    }
    let (Some(plain), Some(read_key), Some(nonce)) =
        (&request.plain, &request.read_key, &request.nonce)
    else {
        return Err("give `sealed`, or `plain` with `read_key` and `nonce`".to_owned());
    };
    let nonce: [u8; unified_crypto::NONCE_BYTES] = bytes_of(nonce, "nonce")?
        .try_into()
        .map_err(|_| "`nonce` is not 12 bytes".to_owned())?;
    let bound = unified_crypto::log_seal_bound(
        request.database.as_bytes(),
        signer.as_bytes(),
        request.stream.as_bytes(),
        request.seq,
    );
    unified_crypto::seal(read_key.as_bytes(), &bound, plain.as_bytes(), nonce)
        .map_err(|error| error.to_string())
}

/// Sign one direct data entry at the place the request names.
fn sign_data(request: SignData) -> Result<Signed, String> {
    if request.seq == 0 {
        return Err("`seq` is not a sequence number".to_owned());
    }
    let key = SigningKey::from_bytes(request.signing_key.as_bytes());
    let signer = NodeKey::from_bytes(key.verifying_key().to_bytes());
    let payload = sealed_of(&request, &signer)?;
    let ctx = AuthorCtx {
        database_id: request.database,
        signer,
        stream: request.stream,
        // The order value of the entry is `time`: the entry before it and the cited entries
        // are given no order value of their own here.
        stream_head: (request.seq > 1).then_some(StreamHead {
            entry_id: request.prev,
            seq: request.seq - 1,
            time: 0,
        }),
        seen_times: vec![0; request.seen.len()],
        seen: request.seen,
        time: request.time,
    };
    let body = DataBody {
        stream: StreamKind::Direct,
        payload,
        file: request.file,
        incorporated_from: request.proposal,
    };
    let entry = author_data(&ctx, &key, body).map_err(|error| error.to_string())?;
    Ok(Signed {
        frame: entry.to_text(),
    })
}

/// The headers of one signed relay request.
fn sign_request(request: &SignRequest) -> SignedHeaders {
    let key = SigningKey::from_bytes(request.signing_key.as_bytes());
    let signer = NodeKey::from_bytes(key.verifying_key().to_bytes()).to_hex();
    let host = request_host(&request.relay_url).unwrap_or_default();
    let headers = sign_request_headers(
        &key,
        &SignInput {
            signer: &signer,
            host: &host,
            database_id: &request.database_id,
            path: &request.path,
            body: request.body.as_bytes(),
            issued_at_secs: request.issued_at_secs,
            nonce: &request.nonce,
        },
    );
    SignedHeaders {
        headers: headers.into_iter().collect(),
    }
}

/// The views of the frames of a log segment, or `None` for bytes that are no segment of frames.
fn segment(bytes: &[u8]) -> Option<Vec<View>> {
    segment_frames(bytes)?
        .into_iter()
        .map(|frame| {
            SignedEntry::from_frame(frame)
                .ok()
                .map(|entry| view_of(&entry))
        })
        .collect()
}

fn answer(input: &str) -> Result<String, String> {
    let asked: Asked = serde_json::from_str(input).map_err(|error| error.to_string())?;
    match asked {
        Asked::View(texts) => {
            let views: Vec<Option<View>> = texts
                .iter()
                .map(|text| {
                    SignedEntry::from_text(text)
                        .ok()
                        .map(|entry| view_of(&entry))
                })
                .collect();
            serde_json::to_string(&views)
        }
        Asked::Segment(blob) => serde_json::to_string(&segment(&bytes_of(&blob, "segment")?)),
        Asked::SignData(request) => serde_json::to_string(&sign_data(*request)?),
        Asked::ChangeSignature(text) => {
            let changed = refused_frames::with_changed_signature(&bytes_of(&text, "frame")?);
            serde_json::to_string(&Signed {
                frame: URL_SAFE_NO_PAD.encode(changed),
            })
        }
        Asked::SignRequest(request) => serde_json::to_string(&sign_request(&request)),
        Asked::Signer(seed) => {
            let key = SigningKey::from_bytes(seed.as_bytes());
            serde_json::to_string(&SignerOf {
                signer: NodeKey::from_bytes(key.verifying_key().to_bytes()).to_hex(),
            })
        }
    }
    .map_err(|error| error.to_string())
}

fn main() {
    let mut input = String::new();
    let read = std::io::stdin()
        .read_to_string(&mut input)
        .map_err(|error| error.to_string());
    match read.and_then(|_| answer(&input)) {
        Ok(answer) => println!("{answer}"),
        Err(error) => {
            eprintln!("frame-tool: {error}");
            std::process::exit(1);
        }
    }
}
