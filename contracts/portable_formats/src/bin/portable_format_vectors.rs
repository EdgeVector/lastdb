//! Check the pairing codes, the pairing bundle, the share link and the recovery phrase against
//! their sample vectors (`vectors/formats.json`). The Contract documents job of `ci-required`
//! runs this with the path of the file. `vectors/write_vectors.py`, a second implementation,
//! wrote the file, so a pass means both agree.
//!
//! - A write sample: this crate encodes its members to its `text`, and reads `text` back to
//!   its members.
//! - A read sample: `expect` is `ok`, `too_new` (with `too_new_version`) or `invalid`.
//! - A recovery sample: phrase → seed → node key → account id → content key, and seed →
//!   phrase.

#![allow(
    clippy::disallowed_methods,
    reason = "a program reads its arguments and its file; the library of the crate does not"
)]

use portable_formats::pairing::{CodeError, JoinRequest, PairOffer};
use portable_formats::pairing_bundle::{BundleError, PairingBundle};
use portable_formats::recovery;
use portable_formats::share_link::{LinkError, ShareLink};
use portable_formats::TooNew;
use serde_json::Value;

fn text<'a>(vector: &'a Value, member: &str) -> &'a str {
    vector[member]
        .as_str()
        .unwrap_or_else(|| panic!("a vector has no text member `{member}`"))
}

fn number(vector: &Value, member: &str) -> u64 {
    vector[member]
        .as_u64()
        .unwrap_or_else(|| panic!("a vector has no number member `{member}`"))
}

fn bytes<const N: usize>(vector: &Value, member: &str) -> [u8; N] {
    let hex = text(vector, member).as_bytes();
    let out: Vec<u8> = hex
        .chunks(2)
        .map(|pair| {
            let digits = std::str::from_utf8(pair).expect("hex is ASCII");
            u8::from_str_radix(digits, 16).unwrap_or_else(|_| panic!("`{member}` is not hex"))
        })
        .collect();
    out.try_into()
        .unwrap_or_else(|_| panic!("`{member}` is not {N} bytes"))
}

fn list<'a>(document: &'a Value, member: &str) -> &'a [Value] {
    document[member]
        .as_array()
        .unwrap_or_else(|| panic!("the vectors have no list `{member}`"))
}

/// Check one read outcome against `expect`.
fn outcome(vector: &Value, result: Result<(), Option<TooNew>>) {
    let name = text(vector, "name");
    match (text(vector, "expect"), result) {
        ("ok", Ok(())) | ("invalid", Err(None)) => {}
        ("too_new", Err(Some(too_new))) => assert_eq!(
            too_new.version,
            number(vector, "too_new_version"),
            "{name}: the too-new version"
        ),
        (expect, got) => panic!("{name}: expected {expect}, got {got:?}"),
    }
}

fn code_result<T>(result: Result<T, CodeError>) -> Result<T, Option<TooNew>> {
    result.map_err(|error| match error {
        CodeError::TooNew(too_new) => Some(too_new),
        CodeError::Invalid => None,
    })
}

fn check_pairing(document: &Value) -> usize {
    let mut checked = 0;
    for vector in list(document, "pairing_offer") {
        let name = text(vector, "name");
        let offer = PairOffer {
            secret: bytes(vector, "secret"),
            address: bytes(vector, "address"),
            expires_at_ms: number(vector, "expires_at_ms"),
            fingerprint: bytes(vector, "fingerprint"),
        };
        assert_eq!(
            offer.encode().as_str(),
            text(vector, "text"),
            "{name}: encode"
        );
        let read = PairOffer::decode(text(vector, "text")).expect("the offer reads");
        assert!(
            read.secret == offer.secret
                && read.address == offer.address
                && read.expires_at_ms == offer.expires_at_ms
                && read.fingerprint == offer.fingerprint,
            "{name}: decode"
        );
        assert_eq!(read.fingerprint_hex(), text(vector, "fingerprint"));
        checked += 1;
    }
    for vector in list(document, "join_request") {
        let name = text(vector, "name");
        let request = JoinRequest {
            public_key: bytes(vector, "public_key"),
            address: bytes(vector, "address"),
            expires_at_ms: number(vector, "expires_at_ms"),
        };
        assert_eq!(request.encode(), text(vector, "text"), "{name}: encode");
        assert_eq!(
            JoinRequest::decode(text(vector, "text")),
            Ok(request),
            "{name}: decode"
        );
        checked += 1;
    }
    for vector in list(document, "pairing_offer_read") {
        outcome(
            vector,
            code_result(PairOffer::decode(text(vector, "text"))).map(drop),
        );
        checked += 1;
    }
    for vector in list(document, "join_request_read") {
        outcome(
            vector,
            code_result(JoinRequest::decode(text(vector, "text"))).map(drop),
        );
        checked += 1;
    }
    checked
}

fn check_bundle(document: &Value) -> usize {
    let mut checked = 0;
    for vector in list(document, "pairing_bundle") {
        let read = PairingBundle::from_json(text(vector, "json").as_bytes());
        if let Ok(bundle) = &read {
            assert_eq!(
                bundle.databases.len() as u64,
                number(vector, "databases"),
                "{}: rows",
                text(vector, "name")
            );
        }
        outcome(
            vector,
            read.map(drop).map_err(|error| match error {
                BundleError::TooNew(too_new) => Some(too_new),
                BundleError::Invalid => None,
            }),
        );
        checked += 1;
    }
    checked
}

fn check_share_link(document: &Value) -> usize {
    let mut checked = 0;
    for vector in list(document, "share_link") {
        let name = text(vector, "name");
        let link = ShareLink {
            relay: text(vector, "relay").to_owned(),
            database: text(vector, "database").to_owned(),
            owner: text(vector, "owner").to_owned(),
            owner_locator: vector
                .get("owner_locator")
                .and_then(Value::as_str)
                .map(str::to_owned),
            stream: text(vector, "stream").to_owned(),
            key_epoch: number(vector, "key_epoch"),
            content_key: bytes(vector, "content_key"),
        };
        let written = link.encode().expect("the link encodes");
        assert_eq!(written.as_str(), text(vector, "text"), "{name}: encode");
        let read = ShareLink::decode(text(vector, "text")).expect("the link reads");
        assert!(read == link, "{name}: decode");
        checked += 1;
    }
    for vector in list(document, "share_link_read") {
        let read = ShareLink::decode(text(vector, "text"));
        outcome(
            vector,
            read.map(drop).map_err(|error| match error {
                LinkError::TooNew(too_new) => Some(too_new),
                LinkError::Invalid => None,
            }),
        );
        checked += 1;
    }
    checked
}

fn check_recovery(document: &Value) -> usize {
    let mut checked = 0;
    for vector in list(document, "recovery") {
        let name = text(vector, "name");
        let seed = recovery::seed(text(vector, "phrase")).expect("the phrase reads");
        assert_eq!(*seed, bytes::<32>(vector, "seed"), "{name}: seed");
        assert_eq!(
            recovery::phrase(&seed).as_str(),
            text(vector, "phrase"),
            "{name}: phrase"
        );
        let node_key = recovery::node_key(&seed);
        assert_eq!(
            node_key,
            bytes::<32>(vector, "node_key"),
            "{name}: node key"
        );
        assert_eq!(
            recovery::account_id(&node_key),
            text(vector, "account_id"),
            "{name}: account id"
        );
        let content_key = unified_crypto::read_key(&seed, &bytes(vector, "database"));
        assert_eq!(
            *content_key,
            bytes::<32>(vector, "content_key"),
            "{name}: content key"
        );
        checked += 1;
    }
    for vector in list(document, "recovery_read") {
        let read = recovery::seed(text(vector, "phrase"));
        if let Ok(seed) = &read {
            assert_eq!(
                **seed,
                bytes::<32>(vector, "seed"),
                "{}",
                text(vector, "name")
            );
        }
        outcome(vector, read.map(drop).map_err(|_| None));
        checked += 1;
    }
    checked
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: portable-format-vectors <vectors/formats.json>");
    let file = std::fs::read_to_string(&path).expect("the vectors file reads");
    let document: Value = serde_json::from_str(&file).expect("the vectors file is JSON");
    let checked = check_pairing(&document)
        + check_bundle(&document)
        + check_share_link(&document)
        + check_recovery(&document);
    println!("portable format vectors passed: {checked} samples");
}
