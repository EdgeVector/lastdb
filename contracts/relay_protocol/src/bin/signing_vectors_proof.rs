//! Prove the committed signing vectors (`contracts/relay_protocol/vectors/signing.json`) against
//! the contract crates. No network and no files: the vectors are compiled in. Invoked from the
//! contracts CI job.
//!
//! For every signed entry of the vectors: it is in its closed form, the bytes its signature
//! covers are the committed bytes, its signature verifies, its entry hash is the committed
//! hash, and signing it again with the committed key gives the committed signature. For every
//! relay request: the signed message, the signature and the request headers are the committed
//! ones, and the contract's verifier admits them. Then the one outcome of an entry kind this
//! build does not know, and the refusals of the closed form.
//!
//! A request vector names its protocol: the signed message of a request holds the path and the
//! protocol, so protocols 1 through 4 have vectors of their own, each checked with the functions
//! of its protocol. A signed entry is the same under all four: the same entry vectors are read
//! with the closed reader of protocols 2 through 4 and the open reader of protocol 1, and both give
//! the same entry, so the same signed bytes and the same hash.

use std::collections::BTreeSet;

use app_identity_crypto::{hex_lower, SigningKey};
use mutation_log::{
    entry_hash, read_closed_entry, sign_entry, signed_bytes, v1::read_entry, verify_birth,
    verify_entry_signature, DatabaseId, EntryKind, EntryReadError, SignedEntry,
};
use relay_protocol::{
    decode_hex32, headers, newer_kind_in_read, newer_kind_in_segment, v1, v2, v3, Refusal,
    RequestHeaders, Route, SignInput, VerifiedCaller,
};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

const VECTORS: &str = include_str!("../../vectors/signing.json");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Vectors {
    about: String,
    keys: Keys,
    entries: Vec<EntryVector>,
    requests: Vec<RequestVector>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Keys {
    node_seed: String,
    node_key: String,
    member_seed: String,
    member_key: String,
    database_seed: String,
    database_id: String,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Signer {
    Node,
    Member,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryVector {
    name: String,
    signer: Signer,
    entry: Value,
    signed_bytes: String,
    entry_hash: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestVector {
    name: String,
    protocol: String,
    path: String,
    node_key: String,
    database_id: String,
    device_id: String,
    body: String,
    issued_at: u64,
    nonce: String,
    message: String,
    signature: String,
}

fn key_of(seed_hex: &str, public_hex: &str) -> SigningKey {
    let seed = decode_hex32(seed_hex).expect("a seed is 64 lowercase hex characters");
    let key = SigningKey::from_bytes(&seed);
    assert_eq!(
        hex_lower(key.verifying_key().as_bytes()),
        public_hex,
        "a committed public key is not the key of its seed"
    );
    key
}

fn check_entry(
    vector: &EntryVector,
    node: &SigningKey,
    member: &SigningKey,
    db: &DatabaseId,
) -> EntryKind {
    let name = vector.name.as_str();
    let entry = match read_closed_entry(&vector.entry) {
        Ok(entry) => entry,
        Err(error) => panic!("{name}: {error}"),
    };
    assert_eq!(
        read_entry(vector.entry.clone()).as_ref(),
        Ok(&entry),
        "{name}: protocol 1 reads another entry than protocol 2"
    );
    let Ok(bytes) = signed_bytes(&entry) else {
        panic!("{name}: the signed bytes cannot be built");
    };
    assert_eq!(
        hex_lower(&bytes),
        vector.signed_bytes,
        "{name}: the bytes the signature covers changed"
    );
    assert!(
        verify_entry_signature(&entry).is_ok(),
        "{name}: the committed signature does not verify"
    );
    let Ok(hash) = entry_hash(&entry) else {
        panic!("{name}: the entry hash cannot be computed");
    };
    assert_eq!(
        hash.to_hex(),
        vector.entry_hash,
        "{name}: the entry hash changed"
    );
    let key = match vector.signer {
        Signer::Node => node,
        Signer::Member => member,
    };
    let mut again = entry.clone();
    again.header_mut().signature = String::new();
    assert!(sign_entry(&mut again, key).is_ok(), "{name}: cannot sign");
    assert_eq!(again, entry, "{name}: signing again gave another signature");
    if matches!(entry, SignedEntry::Birth { .. }) {
        assert!(
            verify_birth(db, &entry).is_ok(),
            "{name}: the birth does not verify"
        );
    }
    entry.kind()
}

/// The functions of one protocol.
struct Protocol {
    name: &'static str,
    route: fn(&str) -> Option<Route>,
    message: fn(&str, &str, &str, &str, &str, &str) -> String,
    sign: fn(&SigningKey, &SignInput<'_>) -> [(&'static str, String); 8],
    verify: fn(&RequestHeaders<'_>, &str, &[u8], u64) -> Result<VerifiedCaller, Refusal>,
}

const PROTOCOLS: [Protocol; 4] = [
    Protocol {
        name: relay_protocol::PROTOCOL,
        route: Route::from_path,
        message: relay_protocol::signed_message,
        sign: relay_protocol::sign_request_headers,
        verify: relay_protocol::verify_request,
    },
    Protocol {
        name: v3::PROTOCOL,
        route: v3::route_from_path,
        message: v3::signed_message,
        sign: v3::sign_request_headers,
        verify: v3::verify_request,
    },
    Protocol {
        name: v2::PROTOCOL,
        route: v2::route_from_path,
        message: v2::signed_message,
        sign: v2::sign_request_headers,
        verify: v2::verify_request,
    },
    Protocol {
        name: v1::PROTOCOL,
        route: v1::route_from_path,
        message: v1::signed_message,
        sign: v1::sign_request_headers,
        verify: v1::verify_request,
    },
];

fn check_request(vector: &RequestVector, node: &SigningKey) {
    let name = vector.name.as_str();
    let Some(protocol) = PROTOCOLS
        .iter()
        .find(|protocol| protocol.name == vector.protocol)
    else {
        panic!("{name}: no such protocol");
    };
    assert!(
        (protocol.route)(&vector.path).is_some(),
        "{name}: not a route"
    );
    let body = vector.body.as_bytes();
    let issued_at = vector.issued_at.to_string();
    let message = (protocol.message)(
        &vector.path,
        &vector.node_key,
        &vector.database_id,
        &hex_lower(&Sha256::digest(body)),
        &issued_at,
        &vector.nonce,
    );
    assert_eq!(
        message, vector.message,
        "{name}: the signed message changed"
    );
    let signed = (protocol.sign)(
        node,
        &SignInput {
            node_key: &vector.node_key,
            device_id: &vector.device_id,
            database_id: &vector.database_id,
            path: &vector.path,
            body,
            issued_at_secs: vector.issued_at,
            nonce: &vector.nonce,
        },
    );
    let header = |wanted: &str| {
        signed
            .iter()
            .find(|(header, _)| *header == wanted)
            .map(|(_, value)| value.as_str())
    };
    assert_eq!(
        header(headers::SIGNATURE),
        Some(vector.signature.as_str()),
        "{name}: the request signature changed"
    );
    let sent = RequestHeaders {
        protocol: header(headers::PROTOCOL),
        node_key: header(headers::NODE_KEY),
        database_id: header(headers::DATABASE_ID),
        device_id: header(headers::DEVICE_ID),
        issued_at: header(headers::ISSUED_AT),
        nonce: header(headers::NONCE),
        signature: header(headers::SIGNATURE),
    };
    assert_eq!(header(headers::PROTOCOL), Some(protocol.name));
    let Ok(caller) = (protocol.verify)(&sent, &vector.path, body, vector.issued_at) else {
        panic!("{name}: the verifier refused the committed request");
    };
    assert_eq!(
        caller.node_key.to_hex(),
        vector.node_key,
        "{name}: another caller"
    );
    let mut other = body.to_vec();
    other.push(b' ');
    assert!(
        (protocol.verify)(&sent, &vector.path, &other, vector.issued_at).is_err(),
        "{name}: the verifier admitted another body"
    );
    for other in PROTOCOLS.iter().filter(|other| other.name != protocol.name) {
        let refused = (other.verify)(&sent, &vector.path, body, vector.issued_at);
        assert!(
            refused.is_err_and(|refusal| refusal.code.status() == 426),
            "{name}: protocol {} did not answer 426",
            other.name
        );
    }
}

/// `entry` with `field` set to `value`.
fn with(entry: &Value, field: &str, value: Value) -> Value {
    let mut changed = entry.clone();
    if let Some(fields) = changed.as_object_mut() {
        fields.insert(field.to_owned(), value);
    }
    changed
}

fn check_unknown_kind(known: &Value) {
    let newer = with(known, "kind", Value::from("tally"));
    assert_eq!(
        read_entry(newer.clone()),
        Err(EntryReadError::NewerLastDb {
            kind: "tally".to_owned()
        }),
        "an entry of a kind this build does not know has one outcome"
    );
    assert_eq!(
        read_closed_entry(&newer),
        Err(EntryReadError::NewerLastDb {
            kind: "tally".to_owned()
        }),
        "the closed reader has the same outcome"
    );
    assert!(read_entry(known.clone()).is_ok(), "a known kind reads");
    let read = |entries: &[&Value]| {
        let entries: Vec<String> = entries.iter().map(|entry| format!("{entry}")).collect();
        format!("{{\"entries\":[{}]}}", entries.join(","))
    };
    assert_eq!(
        newer_kind_in_read(&read(&[known, &newer])),
        Some("tally".to_owned())
    );
    assert_eq!(newer_kind_in_read(&read(&[known])), None);
    assert_eq!(
        newer_kind_in_segment(format!("{known}\n{newer}\n").as_bytes()),
        Some("tally".to_owned())
    );
    assert_eq!(newer_kind_in_segment(format!("{known}\n").as_bytes()), None);
}

fn not_closed(value: &Value) -> bool {
    matches!(
        read_closed_entry(value),
        Err(EntryReadError::NotClosed { .. })
    )
}

fn check_closed_form(birth: &Value, data: &Value) {
    let extra = with(birth, "extra", Value::from(1));
    assert!(
        serde_json::from_value::<SignedEntry>(extra.clone()).is_err(),
        "protocols 2 through 4 refuse an entry with an unknown field"
    );
    assert_eq!(
        serde_json::from_value::<v1::SignedEntry>(extra)
            .ok()
            .map(|entry| entry.0),
        read_closed_entry(birth).ok(),
        "protocol 1 drops an unknown field"
    );
    assert!(
        not_closed(&with(birth, "extra", Value::from(1))),
        "an unknown field is not the closed form"
    );
    assert!(
        not_closed(&with(birth, "namespace", Value::from("other"))),
        "another namespace than the kind's own is not the closed form"
    );
    assert!(
        not_closed(&with(data, "file", Value::Null)),
        "an absent field written as null is not the closed form"
    );
}

fn main() {
    let vectors: Vectors = serde_json::from_str(VECTORS).expect("the vectors file parses");
    assert!(!vectors.about.is_empty());
    let keys = &vectors.keys;
    let node = key_of(&keys.node_seed, &keys.node_key);
    let member = key_of(&keys.member_seed, &keys.member_key);
    let _database = key_of(&keys.database_seed, &keys.database_id);
    let db = DatabaseId::from_hex(&keys.database_id).expect("the database id is 64 hex");

    let kinds: BTreeSet<&str> = vectors
        .entries
        .iter()
        .map(|vector| check_entry(vector, &node, &member, &db).wire())
        .collect();
    let every: BTreeSet<&str> = EntryKind::ALL.into_iter().map(EntryKind::wire).collect();
    assert_eq!(kinds, every, "every entry kind needs a signing vector");

    for vector in &vectors.requests {
        check_request(vector, &node);
    }
    for protocol in &PROTOCOLS {
        assert!(
            vectors
                .requests
                .iter()
                .any(|vector| vector.protocol == protocol.name),
            "protocol {} has no request vector",
            protocol.name
        );
    }

    let entry_of = |kind: EntryKind| {
        vectors
            .entries
            .iter()
            .map(|vector| &vector.entry)
            .find(|entry| entry.get("kind").and_then(Value::as_str) == Some(kind.wire()))
            .expect("every kind has a vector")
    };
    check_unknown_kind(entry_of(EntryKind::Data));
    check_closed_form(entry_of(EntryKind::Birth), entry_of(EntryKind::Data));

    println!(
        "relay signing vectors proof: {} signed entries of {} kinds (the same bytes under protocols 1 through 4) and {} relay requests of protocols 1 through 4 match the committed bytes",
        vectors.entries.len(),
        kinds.len(),
        vectors.requests.len()
    );
}
