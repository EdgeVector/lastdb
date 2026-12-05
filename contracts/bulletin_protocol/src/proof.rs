//! Protocol-specific Ed25519 proofs over bounded canonical JSON.

use crate::{
    canonical, decode_b64, hash_bytes, ContractError, Id, SigningKey, VerifyingKey, PROTOCOL,
    REVISION,
};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};

/// Exact validated body and its independent signing domain and full-envelope cap.
pub trait StatementBody: Serialize {
    /// Domain without NUL; signing appends NUL before canonical JSON.
    const DOMAIN: &'static str;
    /// Maximum bytes of the complete signed canonical envelope.
    const MAX_BYTES: usize;
    /// Validate shape and self-contained bindings; external state/trust remains separate.
    fn check(&self) -> Result<(), ContractError>;
}

/// Strict versioned proof; key_id never establishes its own trust root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Signed<T> {
    /// Independent bulletin protocol major.
    pub protocol: u16,
    /// Exact bulletin contract revision.
    pub revision: u16,
    /// SHA-256 of the configured raw issuer verification key.
    pub key_id: Id,
    /// Exact typed statement body.
    pub body: T,
    /// Canonical unpadded base64url Ed25519 signature.
    pub signature: String,
}

#[derive(Serialize)]
struct Unsigned<'a, T> {
    protocol: u16,
    revision: u16,
    key_id: Id,
    body: &'a T,
}

impl<T: StatementBody> Signed<T> {
    /// Sign an explicitly supplied key and body, without randomness, clock or I/O.
    pub fn sign(body: T, key: &SigningKey) -> Result<Self, ContractError> {
        let mut value = Self {
            protocol: PROTOCOL,
            revision: REVISION,
            key_id: hash_bytes(&key.verifying_key().to_bytes()),
            body,
            signature: String::new(),
        };
        let bytes = value.signing_bytes()?;
        value.signature = URL_SAFE_NO_PAD.encode(app_identity_crypto::sign(key, &bytes));
        value.canonical_bytes()?;
        Ok(value)
    }

    /// Verify with an authenticated key provided by the caller, not the statement.
    pub fn verify(&self, trust: &VerifyingKey) -> Result<(), ContractError> {
        if trust.is_weak() || self.key_id != hash_bytes(&trust.to_bytes()) {
            return Err(ContractError::Signature);
        }
        self.canonical_bytes()?;
        let signature: [u8; 64] = decode_b64(&self.signature, 64)?
            .try_into()
            .map_err(|_| ContractError::Signature)?;
        app_identity_crypto::verify(trust, &signature, &self.signing_bytes()?)
            .map_err(|_| ContractError::Signature)
    }

    /// Domain, NUL, then RFC8785 unsigned envelope including version and key id.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, ContractError> {
        if self.protocol != PROTOCOL || self.revision != REVISION {
            return Err(ContractError::Version);
        }
        self.body.check()?;
        if T::DOMAIN.as_bytes().contains(&0) {
            return Err(ContractError::Invalid("domain"));
        }
        let value = canonical(&Unsigned {
            protocol: self.protocol,
            revision: self.revision,
            key_id: self.key_id,
            body: &self.body,
        })?;
        if value.len() > T::MAX_BYTES {
            return Err(ContractError::Invalid("statement.bytes"));
        }
        let mut bytes = T::DOMAIN.as_bytes().to_vec();
        bytes.push(0);
        bytes.extend_from_slice(&value);
        Ok(bytes)
    }

    /// Hash of the signing input and raw signature; verification is a separate operation.
    pub fn digest(&self) -> Result<Id, ContractError> {
        self.canonical_bytes()?;
        let mut bytes = self.signing_bytes()?;
        bytes.extend_from_slice(&decode_b64(&self.signature, 64)?);
        Ok(hash_bytes(&bytes))
    }

    /// Complete canonical envelope, including signature; validates its exact encoded cap.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ContractError> {
        self.signing_bytes()?;
        if decode_b64(&self.signature, 64)?.len() != 64 {
            return Err(ContractError::Signature);
        }
        let bytes = canonical(self)?;
        if bytes.len() > T::MAX_BYTES {
            return Err(ContractError::Invalid("statement.bytes"));
        }
        Ok(bytes)
    }
}
