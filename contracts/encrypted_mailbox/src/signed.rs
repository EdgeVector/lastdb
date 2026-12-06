//! Domain-separated Ed25519 signatures over canonical JSON.
//!
//! Standalone statements ([`StandaloneBody`]) sign:
//! `UTF8(T::DOMAIN) ‖ 0x00 ‖ JCS({body, signer, version})`.
//!
//! Sealed object payloads ([`ObjectBody`]) bind their full canonical [`ObjectHeader`]:
//! `UTF8(T::DOMAIN) ‖ 0x00 ‖ JCS(header) ‖ 0x00 ‖ JCS({body, signer, version})`.

use app_identity_crypto::{SigningKey, VerifyingKey};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    associated_data, ContractError, Hex32, NodeKey, ObjectHeader, ObjectKind,
    MAX_DELIVER_OBJECT_BYTES,
};

/// Version of every [`Signed`] statement.
pub const SIGNED_VERSION: u16 = 1;

const UNSIGNED_PREFIX: &[u8] = b"{\"body\":";
const UNSIGNED_MID_SIGNER: &[u8] = b",\"signer\":\"";
const SIGNED_MID_SIG: &[u8] = b",\"signature\":\"";
const SIGNED_MID_SIGNER: &[u8] = b"\",\"signer\":\"";
const SIGNED_MID_VER: &[u8] = b"\",\"version\":";

/// A validated statement body. Each payload has its own fixed signing domain.
pub trait StatementBody: Serialize + Sized {
    /// UTF-8 domain with no NUL.
    const DOMAIN: &'static str;
    /// Structural checks that do not need the signer.
    fn check(&self) -> Result<(), ContractError>;
    /// Bind the statement to the key that signs it.
    fn check_signer(&self, _signer: NodeKey) -> Result<(), ContractError> {
        Ok(())
    }
    /// RFC 8785 canonical JSON bytes of this body.
    fn canonical_json(&self) -> Result<Vec<u8>, ContractError> {
        canonical_value(self)
    }
}

/// Marker for standalone statements signed without an [`ObjectHeader`].
pub trait StandaloneBody: StatementBody {}

/// Marker for sealed-object statements whose signature binds the full [`ObjectHeader`].
pub trait ObjectBody: StatementBody {
    /// Required [`ObjectHeader::kind`] for this body.
    const KIND: ObjectKind;
}

/// Ed25519 signature over the whole unsigned statement (and [`ObjectHeader`] for [`ObjectBody`]).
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

impl<T> Signed<T> {
    /// SHA-256 of the raw signer, used as the key fingerprint shown with the display name.
    #[must_use]
    pub fn fingerprint(&self) -> Hex32 {
        node_fingerprint(&self.signer)
    }
}

impl<T: StatementBody> Signed<T> {
    fn check_common(&self) -> Result<(), ContractError> {
        if self.version != SIGNED_VERSION
            || T::DOMAIN.is_empty()
            || T::DOMAIN.as_bytes().contains(&0)
        {
            return Err(ContractError::Invalid("signed.version"));
        }
        self.body.check()?;
        self.body.check_signer(self.signer)
    }

    fn raw_signature(&self) -> Result<[u8; 64], ContractError> {
        let signature = mutation_log::decode_signature_b64url(&self.signature)
            .map_err(|_| ContractError::Signature)?;
        if mutation_log::encode_signature_b64url(&signature) != self.signature {
            return Err(ContractError::Signature);
        }
        Ok(signature)
    }

    fn sign_inner(
        body: T,
        key: &SigningKey,
        header_jcs: Option<&[u8]>,
        max_bytes: usize,
    ) -> Result<Self, ContractError> {
        let signer = NodeKey::from_bytes(key.verifying_key().to_bytes());
        require_node_key(signer)?;
        let mut statement = Self {
            version: SIGNED_VERSION,
            signer,
            body,
            signature: String::new(),
        };
        statement.check_common()?;
        let body_jcs = statement.body.canonical_json()?;
        let bytes = statement.signing_bytes_with_body(header_jcs, &body_jcs, max_bytes)?;
        let raw = app_identity_crypto::sign(key, &bytes);
        statement.signature = mutation_log::encode_signature_b64url(&raw);
        let version = statement.version.to_string();
        let total =
            signed_canonical_len(body_jcs.len(), statement.signature.len(), 64, version.len())?;
        if total > max_bytes {
            return Err(ContractError::Invalid("signed.bytes"));
        }
        Ok(statement)
    }

    fn verify_inner(
        &self,
        header_jcs: Option<&[u8]>,
        opened: Option<(&[u8], &'static str)>,
        max_bytes: usize,
    ) -> Result<(), ContractError> {
        self.check_common()?;
        let trust = verifying_key(self.signer)?;
        let signature = self.raw_signature()?;
        let body_jcs = self.body.canonical_json()?;
        if let Some((raw, field)) = opened {
            if raw.len() > max_bytes || !self.matches_canonical_opened(raw, &body_jcs) {
                return Err(ContractError::Invalid(field));
            }
        } else {
            let version = self.version.to_string();
            let total =
                signed_canonical_len(body_jcs.len(), self.signature.len(), 64, version.len())?;
            if total > max_bytes {
                return Err(ContractError::Invalid("signed.bytes"));
            }
        }
        let bytes = self.signing_bytes_with_body(header_jcs, &body_jcs, max_bytes)?;
        app_identity_crypto::verify(&trust, &signature, &bytes)
            .map_err(|_| ContractError::Signature)
    }

    fn signing_bytes_inner(
        &self,
        header_jcs: Option<&[u8]>,
        max_bytes: usize,
    ) -> Result<Vec<u8>, ContractError> {
        self.check_common()?;
        let body_jcs = self.body.canonical_json()?;
        self.signing_bytes_with_body(header_jcs, &body_jcs, max_bytes)
    }

    fn canonical_bytes_inner(&self, max_bytes: usize) -> Result<Vec<u8>, ContractError> {
        self.check_common()?;
        self.raw_signature()?;
        let body_jcs = self.body.canonical_json()?;
        let signer_hex = self.signer.to_hex();
        let version = self.version.to_string();
        let total = signed_canonical_len(
            body_jcs.len(),
            self.signature.len(),
            signer_hex.len(),
            version.len(),
        )?;
        if total > max_bytes {
            return Err(ContractError::Invalid("signed.bytes"));
        }
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(UNSIGNED_PREFIX);
        out.extend_from_slice(&body_jcs);
        out.extend_from_slice(SIGNED_MID_SIG);
        out.extend_from_slice(self.signature.as_bytes());
        out.extend_from_slice(SIGNED_MID_SIGNER);
        out.extend_from_slice(signer_hex.as_bytes());
        out.extend_from_slice(SIGNED_MID_VER);
        out.extend_from_slice(version.as_bytes());
        out.push(b'}');
        Ok(out)
    }

    fn signing_bytes_with_body(
        &self,
        header_jcs: Option<&[u8]>,
        body_jcs: &[u8],
        max_bytes: usize,
    ) -> Result<Vec<u8>, ContractError> {
        let signer_hex = self.signer.to_hex();
        let version = self.version.to_string();
        let unsigned_len = UNSIGNED_PREFIX
            .len()
            .checked_add(body_jcs.len())
            .and_then(|n| n.checked_add(UNSIGNED_MID_SIGNER.len()))
            .and_then(|n| n.checked_add(signer_hex.len()))
            .and_then(|n| n.checked_add(SIGNED_MID_VER.len()))
            .and_then(|n| n.checked_add(version.len()))
            .and_then(|n| n.checked_add(1))
            .ok_or(ContractError::Invalid("signed.bytes"))?;
        if unsigned_len > max_bytes {
            return Err(ContractError::Invalid("signed.bytes"));
        }
        let header_part = header_jcs.map_or(0, |header| header.len() + 1);
        let mut bytes = Vec::with_capacity(T::DOMAIN.len() + 1 + header_part + unsigned_len);
        bytes.extend_from_slice(T::DOMAIN.as_bytes());
        bytes.push(0);
        if let Some(header) = header_jcs {
            bytes.extend_from_slice(header);
            bytes.push(0);
        }
        bytes.extend_from_slice(UNSIGNED_PREFIX);
        bytes.extend_from_slice(body_jcs);
        bytes.extend_from_slice(UNSIGNED_MID_SIGNER);
        bytes.extend_from_slice(signer_hex.as_bytes());
        bytes.extend_from_slice(SIGNED_MID_VER);
        bytes.extend_from_slice(version.as_bytes());
        bytes.push(b'}');
        Ok(bytes)
    }

    fn matches_canonical_opened(&self, opened: &[u8], body_jcs: &[u8]) -> bool {
        let suffix = format!(
            ",\"signature\":\"{}\",\"signer\":\"{}\",\"version\":{}}}",
            self.signature,
            self.signer.to_hex(),
            self.version
        );
        let Some(rest) = opened.strip_prefix(UNSIGNED_PREFIX) else {
            return false;
        };
        let Some(middle) = rest.strip_suffix(suffix.as_bytes()) else {
            return false;
        };
        middle == body_jcs
    }
}

impl<T: StandaloneBody> Signed<T> {
    /// Sign `body` with `key`. The body's signer binding must name this key.
    pub fn sign(body: T, key: &SigningKey) -> Result<Self, ContractError> {
        Self::sign_inner(body, key, None, MAX_DELIVER_OBJECT_BYTES)
    }

    /// Verify the embedded signer.
    pub fn verify(&self) -> Result<(), ContractError> {
        self.verify_inner(None, None, MAX_DELIVER_OBJECT_BYTES)
    }

    /// Domain, NUL, then RFC 8785 JSON of the statement without the signature.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, ContractError> {
        self.signing_bytes_inner(None, MAX_DELIVER_OBJECT_BYTES)
    }

    /// Canonical JSON of the complete standalone statement.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ContractError> {
        self.canonical_bytes_inner(MAX_DELIVER_OBJECT_BYTES)
    }

    pub(crate) fn verify_opened(
        &self,
        opened: &[u8],
        non_canonical_field: &'static str,
    ) -> Result<(), ContractError> {
        self.verify_inner(
            None,
            Some((opened, non_canonical_field)),
            MAX_DELIVER_OBJECT_BYTES,
        )
    }
}

impl<T: ObjectBody> Signed<T> {
    /// Sign `body` bound to `header` (`DOMAIN ‖ 0x00 ‖ JCS(header) ‖ 0x00 ‖ JCS(unsigned)`).
    pub fn sign_for_header(
        header: &ObjectHeader,
        body: T,
        key: &SigningKey,
    ) -> Result<Self, ContractError> {
        let (header_jcs, max_plaintext) = header_for_body::<T>(header)?;
        Self::sign_inner(body, key, Some(&header_jcs), max_plaintext)
    }

    /// Verify the embedded signer against `header`.
    pub fn verify_for_header(&self, header: &ObjectHeader) -> Result<(), ContractError> {
        let (header_jcs, max_plaintext) = header_for_body::<T>(header)?;
        self.verify_inner(Some(&header_jcs), None, max_plaintext)
    }

    /// `DOMAIN ‖ 0x00 ‖ JCS(header) ‖ 0x00 ‖ JCS(unsigned)` for this object statement.
    pub fn signing_bytes_for_header(
        &self,
        header: &ObjectHeader,
    ) -> Result<Vec<u8>, ContractError> {
        let (header_jcs, max_plaintext) = header_for_body::<T>(header)?;
        self.signing_bytes_inner(Some(&header_jcs), max_plaintext)
    }

    /// Canonical JSON of the complete object statement (the seal plaintext).
    pub fn canonical_bytes_for_header(
        &self,
        header: &ObjectHeader,
    ) -> Result<Vec<u8>, ContractError> {
        let (_, max_plaintext) = header_for_body::<T>(header)?;
        self.canonical_bytes_inner(max_plaintext)
    }

    pub(crate) fn verify_opened_for_header(
        &self,
        header_jcs: &[u8],
        opened: &[u8],
        max_plaintext: usize,
    ) -> Result<(), ContractError> {
        self.verify_inner(
            Some(header_jcs),
            Some((opened, "object.plaintext")),
            max_plaintext,
        )
    }
}

fn header_for_body<T: ObjectBody>(
    header: &ObjectHeader,
) -> Result<(Vec<u8>, usize), ContractError> {
    header.check()?;
    if header.kind != T::KIND {
        return Err(ContractError::Invalid("object.header"));
    }
    let header_jcs = associated_data(header)?;
    let max_plaintext = max_plaintext_bytes(T::KIND, header_jcs.len());
    Ok((header_jcs, max_plaintext))
}

pub(crate) fn max_plaintext_bytes(kind: ObjectKind, header_len: usize) -> usize {
    kind.max_bytes()
        .saturating_sub(header_len)
        .saturating_sub(kind.min_ciphertext_bytes())
}

fn signed_canonical_len(
    body_len: usize,
    sig_len: usize,
    signer_len: usize,
    ver_len: usize,
) -> Result<usize, ContractError> {
    UNSIGNED_PREFIX
        .len()
        .checked_add(body_len)
        .and_then(|n| n.checked_add(SIGNED_MID_SIG.len()))
        .and_then(|n| n.checked_add(sig_len))
        .and_then(|n| n.checked_add(SIGNED_MID_SIGNER.len()))
        .and_then(|n| n.checked_add(signer_len))
        .and_then(|n| n.checked_add(SIGNED_MID_VER.len()))
        .and_then(|n| n.checked_add(ver_len))
        .and_then(|n| n.checked_add(1))
        .ok_or(ContractError::Invalid("signed.bytes"))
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
