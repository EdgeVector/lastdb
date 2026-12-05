//! Domain-separated canonical signing for new statements. Original log envelopes are unchanged.

use app_identity_crypto::{SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{ContractError, Hex32, MAX_CONTROL_BYTES, PROTOCOL, REVISION};

/// A validated statement type. Each accepted payload has a distinct fixed signing domain.
pub trait StatementBody: Serialize {
    /// UTF-8 domain, with no NUL; signing appends one NUL before canonical JSON.
    const DOMAIN: &'static str;
    /// Validate structural bounds and all self-contained bindings before signing or trusting it.
    fn check(&self) -> Result<(), ContractError>;
}

/// Strict Ed25519 proof over the whole unsigned envelope, including version and issuer key id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Signed<T> {
    /// Independent gossip protocol major.
    pub protocol: u16,
    /// Exact signed contract revision.
    pub revision: u16,
    /// SHA-256 of the configured issuer verification key; never establishes trust on its own.
    pub key_id: Hex32,
    /// A typed statement whose new counters use lossless decimal strings.
    pub body: T,
    /// Ed25519 signature, canonical base64url without padding, 86 characters.
    pub signature: String,
}

#[derive(Serialize)]
struct Unsigned<'a, T> {
    protocol: u16,
    revision: u16,
    key_id: Hex32,
    body: &'a T,
}

impl<T: StatementBody> Signed<T> {
    /// Construct a validated proof with a caller-supplied issuer key. No randomness or I/O.
    pub fn sign(body: T, key: &SigningKey) -> Result<Self, ContractError> {
        let mut statement = Self {
            protocol: PROTOCOL,
            revision: REVISION,
            key_id: key_id(&key.verifying_key()),
            body,
            signature: String::new(),
        };
        let bytes = statement.signing_bytes()?;
        statement.signature =
            mutation_log::encode_signature_b64url(&app_identity_crypto::sign(key, &bytes));
        statement.canonical_bytes()?;
        Ok(statement)
    }

    /// Verify against an already authenticated key, not a key supplied by the peer's proof.
    pub fn verify(&self, trust: &VerifyingKey) -> Result<(), ContractError> {
        if self.key_id != key_id(trust) || trust.is_weak() {
            return Err(ContractError::Signature);
        }
        let signature = mutation_log::decode_signature_b64url(&self.signature)
            .map_err(|_| ContractError::Signature)?;
        if mutation_log::encode_signature_b64url(&signature) != self.signature {
            return Err(ContractError::Signature);
        }
        app_identity_crypto::verify(trust, &signature, &self.signing_bytes()?)
            .map_err(|_| ContractError::Signature)
    }

    /// Exact signing input: payload-kind domain, NUL, then RFC 8785 unsigned-envelope JSON.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, ContractError> {
        if self.protocol != PROTOCOL || self.revision != REVISION {
            return Err(ContractError::Version);
        }
        self.body.check()?;
        let unsigned = Unsigned {
            protocol: self.protocol,
            revision: self.revision,
            key_id: self.key_id,
            body: &self.body,
        };
        let value = serde_json::to_value(unsigned).map_err(|_| ContractError::Encoding)?;
        let canonical =
            app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
        if canonical.len() > MAX_CONTROL_BYTES || T::DOMAIN.as_bytes().contains(&0) {
            return Err(ContractError::Invalid("statement.bytes"));
        }
        let mut bytes = T::DOMAIN.as_bytes().to_vec();
        bytes.push(0);
        bytes.extend_from_slice(&canonical);
        Ok(bytes)
    }

    /// Content identity of the complete proof, including raw signature, after framing validation.
    /// Signature verification with a configured trust key is a separate required operation.
    pub fn digest(&self) -> Result<Hex32, ContractError> {
        let mut bytes = self.signing_bytes()?;
        let signature = mutation_log::decode_signature_b64url(&self.signature)
            .map_err(|_| ContractError::Signature)?;
        bytes.extend_from_slice(&signature);
        Ok(Hex32::from_bytes(Sha256::digest(bytes).into()))
    }

    /// Canonical stored envelope bytes. Object SHA-256/length bind these bytes, not `digest()`.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ContractError> {
        self.signing_bytes()?;
        let signature = mutation_log::decode_signature_b64url(&self.signature)
            .map_err(|_| ContractError::Signature)?;
        if mutation_log::encode_signature_b64url(&signature) != self.signature {
            return Err(ContractError::Signature);
        }
        let value = serde_json::to_value(self).map_err(|_| ContractError::Encoding)?;
        let bytes =
            app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
        if bytes.len() > MAX_CONTROL_BYTES {
            return Err(ContractError::Invalid("statement.bytes"));
        }
        Ok(bytes)
    }
}

fn key_id(key: &VerifyingKey) -> Hex32 {
    Hex32::from_bytes(Sha256::digest(key.to_bytes()).into())
}
