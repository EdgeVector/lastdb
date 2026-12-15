//! Check the Unified key rule and the Unified encryption wrapper against their byte vectors
//! (`contracts/mutation_log/vectors/keys.json`). The Contract documents job of `ci-required`
//! runs this with the path of the file. The file is the lock on the rule: a pass means the one
//! definition of the rule, this crate, still gives the committed bytes.
//!
//! Checked: every derivation gives its output; the bound data of a log seal has its bytes;
//! every sealed value opens to its plaintext, starts with the wrapper byte and does not open
//! with other bound data; every seal to a key opens with the recipient's key and derives its
//! key from the recorded X25519 secret; and a fresh seal and a fresh seal to a key open again.

#![allow(
    clippy::disallowed_methods,
    reason = "a program reads its arguments and its file; the library of the crate does not"
)]

use app_identity_crypto::SigningKey;
use serde_json::Value;
use unified_crypto::{
    derive, log_seal_bound, open, open_to_key, read_key, seal, seal_to_key, DB_SALT, KEY_READ,
    SEAL_TO_KEY, WRAPPER,
};

/// Fresh random bytes from the system, for the nonce and the one-time secret of the seals this
/// program makes itself. The library of the crate draws no randomness; this program gives it.
#[allow(
    clippy::disallowed_types,
    reason = "a program reads the system's random bytes; the library of the crate does not"
)]
fn random<const N: usize>() -> [u8; N] {
    use std::io::Read as _;
    let mut bytes = Vec::with_capacity(N);
    std::fs::File::open("/dev/urandom")
        .and_then(|source| source.take(N as u64).read_to_end(&mut bytes))
        .expect("the system gives random bytes");
    bytes
        .try_into()
        .unwrap_or_else(|_| panic!("the system gave fewer than {N} random bytes"))
}

fn text<'a>(vector: &'a Value, member: &str) -> &'a str {
    vector[member]
        .as_str()
        .unwrap_or_else(|| panic!("a vector has no text member `{member}`"))
}

fn bytes(vector: &Value, member: &str) -> Vec<u8> {
    let hex = text(vector, member).as_bytes();
    assert!(hex.len().is_multiple_of(2), "`{member}` is not hex");
    hex.chunks(2)
        .map(|pair| {
            let digits = std::str::from_utf8(pair).expect("hex is ASCII");
            u8::from_str_radix(digits, 16).unwrap_or_else(|_| panic!("`{member}` is not hex"))
        })
        .collect()
}

fn key32(vector: &Value, member: &str) -> [u8; 32] {
    bytes(vector, member)
        .try_into()
        .unwrap_or_else(|_| panic!("`{member}` is not 32 bytes"))
}

fn list<'a>(document: &'a Value, member: &str) -> &'a [Value] {
    document[member]
        .as_array()
        .unwrap_or_else(|| panic!("the vectors have no list `{member}`"))
}

fn check_derive(document: &Value) -> usize {
    let vectors = list(document, "derive");
    let mut labels = Vec::new();
    for vector in vectors {
        let label = text(vector, "label");
        let output = derive(&bytes(vector, "key"), label, &bytes(vector, "context"));
        assert!(
            output.as_slice() == bytes(vector, "output"),
            "derive: {}",
            text(vector, "name")
        );
        labels.push(label);
    }
    for known in [KEY_READ, DB_SALT, SEAL_TO_KEY] {
        assert!(labels.contains(&known), "no derive vector for `{known}`");
    }
    let first = &vectors[0];
    assert!(
        read_key(&key32(first, "key"), &key32(first, "context")).as_slice()
            == bytes(first, "output"),
        "read_key is not derive with key.read"
    );
    vectors.len()
}

fn check_bound(document: &Value) {
    let vector = &document["log_seal_bound"];
    let seq = vector["seq"].as_u64().expect("seq is a number");
    let bound = log_seal_bound(
        &key32(vector, "database"),
        &key32(vector, "signer"),
        &key32(vector, "stream"),
        seq,
    );
    assert!(bound == bytes(vector, "bound"), "log_seal_bound");
}

fn check_sealed(document: &Value) -> usize {
    let vectors = list(document, "sealed");
    for vector in vectors {
        let name = text(vector, "name");
        let key = key32(vector, "key");
        let (bound, plain, sealed) = (
            bytes(vector, "bound"),
            bytes(vector, "plain"),
            bytes(vector, "sealed"),
        );
        assert!(sealed.first() == Some(&WRAPPER), "wrapper byte: {name}");
        assert!(sealed.len() == 1 + 12 + plain.len() + 16, "length: {name}");
        let opened = open(&key, &bound, &sealed).expect("a sealed vector opens");
        assert!(opened == plain, "open: {name}");
        assert!(
            open(&key, b"other bound data", &sealed).is_err(),
            "bound: {name}"
        );
        let fresh = seal(&key, &bound, &plain, random()).expect("seal");
        assert!(fresh.len() == sealed.len(), "fresh length: {name}");
        assert!(
            open(&key, &bound, &fresh).expect("a fresh seal opens") == plain,
            "fresh: {name}"
        );
    }
    vectors.len()
}

fn check_to_a_key(document: &Value) -> usize {
    let vectors = list(document, "to_a_key");
    for vector in vectors {
        let name = text(vector, "name");
        let recipient = SigningKey::from_bytes(&key32(vector, "recipient_signing_seed"));
        let public = recipient.verifying_key().to_bytes();
        assert!(public == key32(vector, "recipient"), "recipient: {name}");
        let (bound, plain, object) = (
            bytes(vector, "bound"),
            bytes(vector, "plain"),
            bytes(vector, "object"),
        );
        assert!(
            object.starts_with(&key32(vector, "one_time_public")),
            "one-time public key: {name}"
        );
        let opened = open_to_key(&recipient, &bound, &object).expect("a seal to a key opens");
        assert!(opened == plain, "open: {name}");
        let mut context = key32(vector, "one_time_public").to_vec();
        context.extend_from_slice(&public);
        context.extend_from_slice(&bound);
        let key = derive(&bytes(vector, "shared_secret"), SEAL_TO_KEY, &context);
        let sealed = object.get(32..).expect("an object holds its sealed part");
        assert!(
            open(&key, &bound, sealed).expect("the recorded secret gives the key") == plain,
            "key: {name}"
        );
        let fresh =
            seal_to_key(&public, &bound, &plain, random(), random()).expect("seal to a key");
        assert!(
            open_to_key(&recipient, &bound, &fresh).expect("a fresh seal to a key opens") == plain,
            "fresh: {name}"
        );
        let other = SigningKey::from_bytes(&[0x5a; 32]);
        assert!(
            open_to_key(&other, &bound, &fresh).is_err(),
            "another key: {name}"
        );
    }
    vectors.len()
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: unified-crypto-vectors <path to keys.json>");
    let file = std::fs::read(&path).expect("the vectors file reads");
    let document: Value = serde_json::from_slice(&file).expect("the vectors file is JSON");
    let derived = check_derive(&document);
    check_bound(&document);
    let sealed = check_sealed(&document);
    let to_a_key = check_to_a_key(&document);
    println!(
        "unified crypto vectors: ok ({derived} derivations, {sealed} sealed values, {to_a_key} seals to a key)"
    );
}
