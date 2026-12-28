//! Evidence for one registration or one completed snapshot. The service
//! orders these facts and publishes the discovery objects.

use app_identity_crypto::{hex_lower, SigningKey, VerifyingKey};
use cloud_log_storage::{seal_object, sign_metadata, LatestSnapshot, ObjectKey, RegisteredStream};
use relay_protocol::{is_hex64, MANIFEST_LIMIT};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WriterProof {
    pub creation_id: String,
    pub generation: String,
    pub writer: RegisteredStream,
}

impl WriterProof {
    /// Require the proof to name the verifying key that authenticated its signature.
    pub(super) fn validate(&self, signer: &VerifyingKey) -> Result<(), String> {
        if !is_hex64(&self.creation_id)
            || !is_hex64(&self.generation)
            || !is_hex64(&self.writer.stream)
            || !is_hex64(&self.writer.signer)
            || self.writer.signer != hex_lower(&signer.to_bytes())
            || self.writer.first_mutation_seq == 0
        {
            return Err("invalid direct R2 writer proof".into());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SnapshotProof {
    pub database_id: String,
    pub latest: LatestSnapshot,
}

impl SnapshotProof {
    pub(super) fn validate(&self, path: &ObjectKey) -> Result<(), String> {
        self.latest.validate()?;
        let valid_path = path
            .as_str()
            .ends_with(&format!("/d/{}/latest", self.database_id))
            || path
                .as_str()
                .ends_with(&format!("/p/{}/latest", self.latest.generation));
        if !is_hex64(&self.database_id)
            || !valid_path
            || self.latest.manifest_bytes > MANIFEST_LIMIT
        {
            return Err("invalid direct R2 snapshot proof".into());
        }
        Ok(())
    }
}

fn seal(
    path: &ObjectKey,
    signer: &SigningKey,
    key: &[u8; 32],
    proof: &impl Serialize,
) -> Result<Vec<u8>, String> {
    let signed =
        sign_metadata(path, signer, proof).map_err(|_| "cannot sign direct R2 owner evidence")?;
    seal_object(path, key, &signed, rand::random())
        .map_err(|_| "cannot seal direct R2 owner evidence".into())
}

pub(in crate::log_sync) fn seal_registration(
    signer: &SigningKey,
    key: &[u8; 32],
    locator: &str,
    database: &str,
    creation: &str,
    generation: &str,
    writer: &RegisteredStream,
) -> Result<Vec<u8>, String> {
    seal_registration_at(
        signer, key, locator, database, None, creation, generation, writer,
    )
}

#[allow(clippy::too_many_arguments)]
pub(in crate::log_sync) fn seal_registration_at(
    signer: &SigningKey,
    key: &[u8; 32],
    locator: &str,
    database: &str,
    prefix: Option<&str>,
    creation: &str,
    generation: &str,
    writer: &RegisteredStream,
) -> Result<Vec<u8>, String> {
    let path = super::paths::streams_key(locator, database, prefix)?;
    let proof = WriterProof {
        creation_id: creation.to_owned(),
        generation: generation.to_owned(),
        writer: writer.clone(),
    };
    proof.validate(&signer.verifying_key())?;
    seal(&path, signer, key, &proof)
}

pub(in crate::log_sync) fn seal_snapshot(
    signer: &SigningKey,
    key: &[u8; 32],
    locator: &str,
    database: &str,
    latest: &LatestSnapshot,
) -> Result<Vec<u8>, String> {
    seal_snapshot_at(signer, key, locator, database, None, latest)
}

pub(in crate::log_sync) fn seal_snapshot_at(
    signer: &SigningKey,
    key: &[u8; 32],
    locator: &str,
    database: &str,
    prefix: Option<&str>,
    latest: &LatestSnapshot,
) -> Result<Vec<u8>, String> {
    let path = super::paths::latest_key(locator, database, prefix)?;
    let proof = SnapshotProof {
        database_id: database.to_owned(),
        latest: latest.clone(),
    };
    proof.validate(&path)?;
    seal(&path, signer, key, &proof)
}
