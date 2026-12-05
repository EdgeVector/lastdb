//! Domain-separated Ed25519 signatures over canonical JSON.

use app_identity_crypto::{SigningKey, VerifyingKey};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{ContractError, Hex32, NodeKey, MAX_DELIVER_OBJECT_BYTES};

/// Version byte of every [`Signed`] statement.
pub const SIGNED_VERSION: u16 = 1;

/// A validated statement. Each payload has its own fixed signing domain.
pub trait StatementBody: Serialize {
    /// UTF-8 domain with no NUL. Signing appends one NUL, then canonical JSON.
    const DOMAIN: &'static str;
    /// Structural checks that do not need the signer.
    fn check(&self) -> Result<(), ContractError>;
    /// Bind the statement to the key that signs it.
    fn check_signer(&self, _signer: NodeKey) -> Result<(), ContractError> {
        Ok(())
    }
}

/// Ed25519 signature over the whole unsigned statement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Signed<T> {
    /// Statement version. Must be [`SIGNED_VERSION`].
    pub version: u16,
    /// Sender node key. The signature is verified against this key.
    pub signer: NodeKey,
    /// Typed statement.
    pub body: T,
    /// Ed25519 signature, canonical base64url without padding, 86 characters.
    pub signature: String,
}

#[derive(Serialize)]
struct Unsigned<'a, T> {
    version: u16,
    signer: NodeKey,
    body: &'a T,
}

impl<T: StatementBody> Signed<T> {
    /// Sign `body` with `key`. The body's signer binding must name this key.
    pub fn sign(body: T, key: &SigningKey) -> Result<Self, ContractError> {
        let signer = NodeKey::from_bytes(key.verifying_key().to_bytes());
        require_node_key(signer)?;
        let mut statement = Self {
            version: SIGNED_VERSION,
            signer,
            body,
            signature: String::new(),
        };
        let bytes = statement.signing_bytes()?;
        let raw = app_identity_crypto::sign(key, &bytes);
        statement.signature = mutation_log::encode_signature_b64url(&raw);
        statement.canonical_bytes()?;
        Ok(statement)
    }

    /// Verify the embedded signer. A claimed contact is checked separately.
    pub fn verify(&self) -> Result<(), ContractError> {
        let trust = verifying_key(self.signer)?;
        let signature = self.raw_signature()?;
        app_identity_crypto::verify(&trust, &signature, &self.signing_bytes()?)
            .map_err(|_| ContractError::Signature)
    }

    /// SHA-256 of the raw signer, used as the key fingerprint shown for an unclaimed note.
    #[must_use]
    pub fn fingerprint(&self) -> Hex32 {
        node_fingerprint(&self.signer)
    }

    /// Domain, NUL, then RFC 8785 JSON of the statement without the signature.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, ContractError> {
        if self.version != SIGNED_VERSION || self.domain_bad() {
            return Err(ContractError::Invalid("signed.version"));
        }
        self.body.check()?;
        self.body.check_signer(self.signer)?;
        let unsigned = Unsigned {
            version: self.version,
            signer: self.signer,
            body: &self.body,
        };
        let canonical = canonical_value(&unsigned)?;
        self.domain_prefixed(&canonical)
    }

    /// Canonical JSON of the complete statement. This is the seal plaintext.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ContractError> {
        self.signing_bytes()?;
        self.raw_signature()?;
        let canonical = canonical_value(self)?;
        if canonical.len() > MAX_DELIVER_OBJECT_BYTES {
            return Err(ContractError::Invalid("signed.bytes"));
        }
        Ok(canonical)
    }

    fn raw_signature(&self) -> Result<[u8; 64], ContractError> {
        let signature = mutation_log::decode_signature_b64url(&self.signature)
            .map_err(|_| ContractError::Signature)?;
        if mutation_log::encode_signature_b64url(&signature) != self.signature {
            return Err(ContractError::Signature);
        }
        Ok(signature)
    }

    fn domain_bad(&self) -> bool {
        T::DOMAIN.is_empty() || T::DOMAIN.as_bytes().contains(&0)
    }

    fn domain_prefixed(&self, canonical: &[u8]) -> Result<Vec<u8>, ContractError> {
        if canonical.len() > MAX_DELIVER_OBJECT_BYTES {
            return Err(ContractError::Invalid("signed.bytes"));
        }
        let mut bytes = Vec::with_capacity(T::DOMAIN.len() + 1 + canonical.len());
        bytes.extend_from_slice(T::DOMAIN.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(canonical);
        Ok(bytes)
    }
}

fn canonical_value<T: Serialize>(value: &T) -> Result<Vec<u8>, ContractError> {
    let json = serde_json::to_value(value).map_err(|_| ContractError::Encoding)?;
    app_identity_crypto::canonicalize(&json).map_err(|_| ContractError::Encoding)
}

/// SHA-256 fingerprint of a node key.
#[must_use]
pub fn node_fingerprint(key: &NodeKey) -> Hex32 {
    Hex32::from_bytes(Sha256::digest(key.as_bytes()).into())
}

pub(crate) fn verifying_key(key: NodeKey) -> Result<VerifyingKey, ContractError> {
    let encoded = STANDARD.encode(key.as_bytes());
    app_identity_crypto::verifying_key_from_base64(&encoded).map_err(|_| ContractError::Signature)
}

pub(crate) fn require_node_key(key: NodeKey) -> Result<(), ContractError> {
    verifying_key(key)
        .map(|_| ())
        .map_err(|_| ContractError::Invalid("node_key"))
}
