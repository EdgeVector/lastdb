//! Prove typed statement serialization keeps publisher-signed JCS bytes.
//!
//! Builds [`EntrySignedFields`] and [`AppRevocationStatement`] the same way the old
//! `json!` helpers did, and checks RFC 8785 bytes against pinned digests. No network.
//! Invoked from the contracts CI job.

use app_identity_crypto::{
    canonicalize, revocation_statement, AppRevocationTarget, AppRevocationTargetType,
};
use lastdb_cloud_api::registry::{
    Dependencies, EntrySignedFields, InterfaceAccess, InterfaceSchemaSet, PublisherDelegation,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn jcs_of<T: serde::Serialize>(value: &T) -> Vec<u8> {
    let as_value = serde_json::to_value(value).expect("serialize");
    canonicalize(&as_value).expect("jcs")
}

fn main() {
    let entry = EntrySignedFields {
        app_id: "notes-demo".into(),
        channel: "next".into(),
        app_version: "1.2.3".into(),
        source: "https://github.com/EdgeVector/notes-demo.git".into(),
        sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        api_version: 62,
        lastdb_build: "0.23.100".into(),
        audience: Some("public".into()),
        access: Some(InterfaceAccess {
            read: InterfaceSchemaSet::Named(BTreeMap::from([(
                "notes/Note".into(),
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            )])),
            write: InterfaceSchemaSet::All("*".into()),
            extensions: vec!["changes".into()],
        }),
        dependencies: Some(Dependencies::Ranges(BTreeMap::from([(
            "dep-app".into(),
            "^1.0.0".into(),
        )]))),
        indexers: Some(vec!["idx-app".into()]),
        indexer: Some(true),
        publisher_delegation: Some(PublisherDelegation {
            delegate_key: "YYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYYY".into(),
            app_id: Some("notes-demo".into()),
            root_sig: "ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ".into(),
        }),
    };
    // Same object the retired json! helper built: only the signed fields, optionals present.
    let legacy_entry = serde_json::json!({
        "app_id": entry.app_id,
        "channel": entry.channel,
        "app_version": entry.app_version,
        "source": entry.source,
        "sha": entry.sha,
        "api_version": entry.api_version,
        "lastdb_build": entry.lastdb_build,
        "audience": entry.audience,
        "access": entry.access,
        "dependencies": entry.dependencies,
        "indexers": entry.indexers,
        "indexer": entry.indexer,
        "publisher_delegation": entry.publisher_delegation,
    });
    let typed = jcs_of(&entry);
    let legacy = canonicalize(&legacy_entry).expect("legacy jcs");
    assert_eq!(
        typed, legacy,
        "EntrySignedFields JCS must match the retired json! shape"
    );
    assert_eq!(
        sha256_hex(&typed),
        "7d186c08c3398127e1d1ba3ad616137ca0d8da2a2ef489e72bf629b1705170e2",
        "update pinned digest only when the signed field set intentionally changes"
    );

    let target = AppRevocationTarget {
        target_type: AppRevocationTargetType::Version,
        value: "1.2.3".into(),
    };
    let stmt = revocation_statement(
        "notes-demo",
        "next",
        62,
        &target,
        Some("broken release"),
        "2026-01-01T00:00:00Z",
    );
    let legacy_stmt = serde_json::json!({
        "kind": "lastdb:app-revocation:v1",
        "app_id": "notes-demo",
        "channel": "next",
        "api_version": 62,
        "target": { "type": "version", "value": "1.2.3" },
        "reason": "broken release",
        "revoked_at": "2026-01-01T00:00:00Z",
    });
    let typed_stmt = jcs_of(&stmt);
    let legacy_stmt_bytes = canonicalize(&legacy_stmt).expect("legacy rev jcs");
    assert_eq!(
        typed_stmt, legacy_stmt_bytes,
        "AppRevocationStatement JCS must match the retired json! shape"
    );
    assert_eq!(
        sha256_hex(&typed_stmt),
        "55bea60d790773be30aea52cc75a162b908c4be901941db5668069ab8e922364",
        "update pinned digest only when the revocation statement intentionally changes"
    );

    println!("signed statement proof: EntrySignedFields and AppRevocationStatement JCS match legacy json! vectors");
}
