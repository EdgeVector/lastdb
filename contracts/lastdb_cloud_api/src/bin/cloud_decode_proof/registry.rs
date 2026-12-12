//! Registry and node-list JSON success replies named by ROUTES.

use std::collections::{BTreeMap, BTreeSet};

use lastdb_cloud_api::node_release::NodeList;
use lastdb_cloud_api::registry::{
    IndexSignatureEnvelope, InterfaceListDoc, OwnerAppMetadata, OwnerAppResponse,
    PublishAppResponse, RankDocumentDto, RegistryHealthResponse, RevokeAppResponse,
    RotateAppKeyResponse, SignedInterfaceListEnvelope, UploadTarballResponse,
    VersionedInterfaceListDoc, WithdrawAppResponse,
};

use crate::cover::cover;

pub fn cover_registry(covered: &mut BTreeSet<String>) {
    cover(
        covered,
        "PublishAppResponse",
        &PublishAppResponse {
            status: "published".into(),
        },
    );
    cover(
        covered,
        "OwnerAppResponse",
        &OwnerAppResponse {
            metadata: OwnerAppMetadata {
                account: "acct".into(),
                status: "active".into(),
                audience: None,
                publisher_key: "pk".into(),
                source: None,
                private_prefix: None,
            },
            interfaces: vec![],
            tarballs: vec![],
            key_rotations: vec![],
            revocations: vec![],
        },
    );
    cover(
        covered,
        "WithdrawAppResponse",
        &WithdrawAppResponse {
            status: "withdrawn".into(),
        },
    );
    cover(
        covered,
        "RevokeAppResponse",
        &RevokeAppResponse {
            status: "revoked".into(),
        },
    );
    cover(
        covered,
        "UploadTarballResponse",
        &UploadTarballResponse {
            app_id: "app".into(),
            sha: "f".repeat(40),
            tarball_sha256: "a".repeat(64),
            size: 1,
            status: "stored".into(),
        },
    );
    cover(
        covered,
        "RotateAppKeyResponse",
        &RotateAppKeyResponse {
            app_id: "app".into(),
            key_id: "kid".into(),
            rotated_at: None,
        },
    );
    cover(
        covered,
        "RegistryHealthResponse",
        &RegistryHealthResponse {
            environment: "dev".into(),
            revision: "a".repeat(40),
        },
    );
    cover_lists(covered);
}

fn cover_lists(covered: &mut BTreeSet<String>) {
    cover(
        covered,
        "InterfaceListDoc",
        &InterfaceListDoc {
            list_version: 1,
            channel: "stable".into(),
            api_version: 1,
            generated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            environment: None,
            seq: 1,
            apps: vec![],
            releases: vec![],
            tarballs: BTreeMap::new(),
            revocations: vec![],
            key_rotations: vec![],
        },
    );
    let sig = IndexSignatureEnvelope {
        alg: "ed25519".into(),
        key_id: "a".repeat(64),
        payload_sha256: "b".repeat(64),
        sig: "c".repeat(88),
    };
    cover(covered, "IndexSignatureEnvelope", &sig);
    cover(
        covered,
        "VersionedInterfaceListDoc",
        &VersionedInterfaceListDoc {
            list_version: 2,
            channel: "stable".into(),
            api_version: 1,
            generated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            environment: None,
            seq: 1,
            apps: vec![],
            releases: vec![],
            tarballs: BTreeMap::new(),
            revocations: vec![],
            key_rotations: vec![],
        },
    );
    cover(
        covered,
        "SignedInterfaceListEnvelope",
        &SignedInterfaceListEnvelope {
            payload: "e30=".into(),
            signature: sig,
        },
    );
    cover(
        covered,
        "RankDocumentDto",
        &RankDocumentDto {
            rank_version: 1,
            channel: "stable".into(),
            api_version: 1,
            generated_at: "2026-01-01T00:00:00Z".into(),
            seq: 1,
            apps: vec![],
            schemas: vec![],
        },
    );
    cover(
        covered,
        "NodeList",
        &NodeList {
            list_version: 1,
            kind: "node".into(),
            channel: "nightly".into(),
            target: "aarch64-apple-darwin".into(),
            generated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            environment: None,
            seq: 1,
            releases: vec![],
        },
    );
}
