//! Bounded opaque encrypted cards. Encryption and key custody belong to adapters.

use serde::{Deserialize, Serialize};

use crate::{
    canonical, decode_b64, fixed_b64, hash_bytes, Actor, ContractError, Id, Scope, Slot,
    StatementBody, MAX_CARD_BYTES, MAX_PAYLOAD_BYTES, MAX_RECIPIENTS, U64,
};

/// Exact 32-byte all-zero HKDF-SHA256 salt for the v1 key-wrapping profile.
pub const KEY_WRAP_SALT: [u8; 32] = [0; 32];

/// The only cipher suite admitted by bulletin protocol version 1.
///
/// For each wrapping, compute X25519 with the sender's fresh ephemeral private
/// key and the recipient's public key, and reject an all-zero shared secret.
/// Use that 32-byte secret as HKDF-SHA256 IKM, [`KEY_WRAP_SALT`] as salt,
/// [`Item::key_wrap_info`] as info, and L=32. The result is the AES-256-GCM
/// wrapping key. Runtime encryption generates a fresh wrapping nonce; these
/// pure helpers neither generate secrets nor perform DH or encryption.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CipherSuite {
    /// Ephemeral X25519, HKDF-SHA256, and AES-256-GCM with separate payload/key AAD.
    #[serde(rename = "x25519_hkdf_sha256_aes256gcm_v1")]
    X25519HkdfSha256Aes256GcmV1,
}

/// Public identity, sequencing and expiry bound to the encrypted payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Header {
    /// Exact service, paid-account and board incarnation.
    pub scope: Scope,
    /// App identity signing the complete item.
    pub writer: Actor,
    /// Preprovisioned slot and its immutable generation.
    pub slot: Slot,
    /// Positive slot revision; the permanent authority advances it once per write.
    pub revision: U64,
    /// Exclusive item expiry, in milliseconds since the Unix epoch.
    pub expires_at_ms: U64,
}

impl Header {
    /// Check the structural bindings, without deciding current authorization or time.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.writer.check()?;
        self.slot.check()?;
        if self.revision.get() == 0 || self.expires_at_ms.get() == 0 {
            return Err(ContractError::Invalid("item.header"));
        }
        Ok(())
    }
}

/// One recipient-specific wrapping of the item's random 32-byte payload key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WrappedKey {
    /// Intended app identity; it must possess the independently bound encryption key.
    pub recipient: Actor,
    /// Recipient's X25519 public key; identity-to-key binding is external.
    pub recipient_key: Id,
    /// Sender's fresh X25519 public key for this wrapping.
    pub ephemeral_key: Id,
    /// Canonical base64url without padding of the 12-byte AES-GCM nonce.
    pub nonce: String,
    /// Canonical base64url without padding of the 32-byte encrypted payload key.
    pub ciphertext: String,
    /// Canonical base64url without padding of the 16-byte AES-GCM tag.
    pub tag: String,
}

impl WrappedKey {
    /// Check representation and size; this does not validate a DH operation or decrypt.
    pub fn check(&self) -> Result<(), ContractError> {
        self.recipient.check()?;
        self.recipient_key.check()?;
        self.ephemeral_key.check()?;
        fixed_b64(&self.nonce, 12)?;
        fixed_b64(&self.ciphertext, 32)?;
        fixed_b64(&self.tag, 16)
    }
}

/// An app-signed, service-opaque bulletin item for a bounded set of recipients.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Item {
    /// Public exact slot identity, revision and exclusive expiry.
    pub header: Header,
    /// Explicit encryption and derivation suite, with no algorithm negotiation.
    pub suite: CipherSuite,
    /// Canonical base64url without padding of the 12-byte payload nonce.
    pub payload_nonce: String,
    /// Canonical base64url without padding of at most 16 KiB of ciphertext.
    pub ciphertext: String,
    /// Canonical base64url without padding of the 16-byte payload tag.
    pub payload_tag: String,
    /// One to sixteen keys, sorted uniquely by (recipient, recipient encryption key).
    pub keys: Vec<WrappedKey>,
}

impl StatementBody for Item {
    const DOMAIN: &'static str = "exemem-bulletin-item-v1";
    const MAX_BYTES: usize = MAX_CARD_BYTES;

    fn check(&self) -> Result<(), ContractError> {
        self.header.check()?;
        fixed_b64(&self.payload_nonce, 12)?;
        decode_b64(&self.ciphertext, MAX_PAYLOAD_BYTES)?;
        fixed_b64(&self.payload_tag, 16)?;
        if self.keys.is_empty() || self.keys.len() > MAX_RECIPIENTS {
            return Err(ContractError::Invalid("item.keys"));
        }
        for key in &self.keys {
            key.check()?;
        }
        if self.keys.windows(2).any(|pair| {
            (pair[0].recipient, pair[0].recipient_key) >= (pair[1].recipient, pair[1].recipient_key)
        }) {
            return Err(ContractError::Invalid("item.key_order"));
        }
        if canonical(self)?.len() > Self::MAX_BYTES {
            return Err(ContractError::Invalid("item.bytes"));
        }
        Ok(())
    }
}

impl Item {
    /// Payload AAD: the domain, NUL, then JCS of the exact header and cipher suite.
    ///
    /// This can be called before ciphertext and key wrappings exist.
    pub fn payload_aad(&self) -> Result<Vec<u8>, ContractError> {
        self.header.check()?;
        let mut bytes = b"exemem-bulletin-payload-v1\0".to_vec();
        bytes.extend(canonical(&PayloadAad {
            header: &self.header,
            suite: self.suite,
        })?);
        Ok(bytes)
    }

    /// Key-wrap AAD binds the exact recipient and encrypted payload, without a cycle.
    ///
    /// The payload digest covers JCS of its canonical nonce, ciphertext and tag.
    /// Wrapping fields are excluded, so all payload fields exist before wrapping
    /// begins. [`Self::key_wrap_info`] separately binds the DH public keys.
    pub fn key_aad(&self, key: &WrappedKey) -> Result<Vec<u8>, ContractError> {
        self.header.check()?;
        key.recipient.check()?;
        key.recipient_key.check()?;
        fixed_b64(&self.payload_nonce, 12)?;
        decode_b64(&self.ciphertext, MAX_PAYLOAD_BYTES)?;
        fixed_b64(&self.payload_tag, 16)?;
        let payload = canonical(&PayloadDescriptor {
            payload_nonce: &self.payload_nonce,
            ciphertext: &self.ciphertext,
            payload_tag: &self.payload_tag,
        })?;
        let mut bytes = b"exemem-bulletin-keywrap-v1\0".to_vec();
        bytes.extend(canonical(&KeyAad {
            header: &self.header,
            suite: self.suite,
            recipient: key.recipient,
            recipient_key: key.recipient_key,
            payload_sha256: hash_bytes(&payload),
        })?);
        Ok(bytes)
    }

    /// Exact HKDF info: domain, NUL, then JCS of DH keys and key-wrap AAD digest.
    ///
    /// Both public keys must be nonzero. The runtime must additionally reject
    /// all-zero X25519 output and use the exact salt and L=32 profile documented
    /// by [`CipherSuite`], without using the Ed25519 signing key as a DH secret.
    pub fn key_wrap_info(&self, key: &WrappedKey) -> Result<Vec<u8>, ContractError> {
        key.ephemeral_key.check()?;
        key.recipient_key.check()?;
        let key_aad_sha256 = hash_bytes(&self.key_aad(key)?);
        let mut bytes = b"exemem-bulletin-kdf-v1\0".to_vec();
        bytes.extend(canonical(&KeyWrapInfo {
            ephemeral_key: key.ephemeral_key,
            recipient_key: key.recipient_key,
            key_aad_sha256,
        })?);
        Ok(bytes)
    }

    /// DynamoDB TTL seconds rounded up from the exclusive millisecond expiry.
    ///
    /// Readers still enforce millisecond expiry; asynchronous TTL deletion is not
    /// permission or a substitute for the permanent slot authority.
    pub fn ttl_seconds(&self) -> Result<U64, ContractError> {
        self.header.check()?;
        let ms = self.header.expires_at_ms.get();
        Ok(U64::from(ms / 1000 + u64::from(!ms.is_multiple_of(1000))))
    }
}

#[derive(Serialize)]
struct PayloadAad<'a> {
    header: &'a Header,
    suite: CipherSuite,
}

#[derive(Serialize)]
struct KeyAad<'a> {
    header: &'a Header,
    suite: CipherSuite,
    recipient: Actor,
    recipient_key: Id,
    payload_sha256: Id,
}

#[derive(Serialize)]
struct PayloadDescriptor<'a> {
    payload_nonce: &'a str,
    ciphertext: &'a str,
    payload_tag: &'a str,
}

#[derive(Serialize)]
struct KeyWrapInfo {
    ephemeral_key: Id,
    recipient_key: Id,
    key_aad_sha256: Id,
}
