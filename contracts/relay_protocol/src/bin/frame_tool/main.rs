//! `frame-tool`: sign relay requests for the proofs, with the contract crates.
//!
//! A proof script holds no definition of a request signature. It sends one JSON request on
//! stdin and reads one JSON answer on stdout:
//!
//! - `{"sign_request": {...}}`: `{"headers": {...}}`, the headers of a signed relay request
//!   (`relay_protocol::sign_request_headers`).
//! - `{"signer": "<64 hex of an Ed25519 seed>"}`: `{"signer": "<64 hex>"}`, the public key
//!   of that seed, as the relay names its signer.
//!
//! Ids and keys are 64 hex characters. A script gives the random bytes and the time, which
//! this crate may not draw.

#![allow(
    clippy::disallowed_methods,
    reason = "a program reads its input; the library of the crate does not"
)]

use std::collections::BTreeMap;
use std::io::Read;

use app_identity_crypto::SigningKey;
use mutation_log::{Hex32, NodeKey};
use relay_protocol::{request_host, sign_request_headers, SignInput};
use serde::{Deserialize, Serialize};

/// The one request on stdin.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Asked {
    /// One relay request to sign.
    SignRequest(Box<SignRequest>),
    /// The Ed25519 seed whose public key (the signer) is asked.
    Signer(Hex32),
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

fn answer(input: &str) -> Result<String, String> {
    let asked: Asked = serde_json::from_str(input).map_err(|error| error.to_string())?;
    match asked {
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
