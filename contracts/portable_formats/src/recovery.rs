//! The recovery phrase and what it gives.
//!
//! **Phrase version 0 is the node seed.** A version-0 phrase is the 24-word English BIP-39
//! encoding of the 32-byte node seed: the seed is the phrase's entropy, with its 8-bit
//! checksum. The phrase carries no version word; a later version would be a phrase this
//! version does not parse (another word count), so a version-0 reader refuses it rather than
//! misreading it.
//!
//! From the seed, every key follows:
//!
//! - node key: the Ed25519 public key of the seed ([`node_key`]);
//! - account id: the LastDB Cloud account of the node ([`account_id`]);
//! - content key of a database: `derive(seed, "key.read", database id)`
//!   ([`unified_crypto::read_key`]).
//!
//! `vectors/formats.json` (`recovery`) holds phrase → seed → node key → account id → content
//! key for fixed seeds.

use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

/// The phrase version this build writes and reads.
pub const PHRASE_VERSION: u32 = 0;
/// Words in a version-0 phrase.
pub const PHRASE_WORDS: usize = 24;

/// The rule of the account id: the first 16 bytes of SHA-256 of the node key, as 32 lower-case
/// hex digits. LastDB Cloud computes the same value from the node key it verifies.
pub const ACCOUNT_ID_RULE: &str = "hex(SHA-256(node key)[..16])";

/// A phrase that is not a version-0 phrase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the recovery phrase is not valid")]
pub struct PhraseError;

/// The phrase of a node seed.
#[must_use]
pub fn phrase(seed: &[u8; 32]) -> Zeroizing<String> {
    // 32 bytes of entropy is a valid BIP-39 length, so this cannot fail.
    Zeroizing::new(
        bip39::Mnemonic::from_entropy(seed)
            .map(|mnemonic| mnemonic.to_string())
            .unwrap_or_default(),
    )
}

/// The node seed of a version-0 phrase. Words are separated by white space; case is ignored.
///
/// # Errors
///
/// The phrase has another word count, a word outside the English list, or a wrong checksum.
pub fn seed(phrase: &str) -> Result<Zeroizing<[u8; 32]>, PhraseError> {
    let words = Zeroizing::new(
        phrase
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase(),
    );
    let mnemonic = bip39::Mnemonic::parse_in_normalized(bip39::Language::English, &words)
        .map_err(|_| PhraseError)?;
    if mnemonic.word_count() != PHRASE_WORDS {
        return Err(PhraseError);
    }
    let (entropy, length) = mnemonic.to_entropy_array();
    let entropy = Zeroizing::new(entropy);
    let mut seed = Zeroizing::new([0u8; 32]);
    if length != 32 {
        return Err(PhraseError);
    }
    seed.copy_from_slice(&entropy[..32]);
    Ok(seed)
}

/// The node key of a seed: its Ed25519 public key.
#[must_use]
pub fn node_key(seed: &[u8; 32]) -> [u8; 32] {
    app_identity_crypto::SigningKey::from_bytes(seed)
        .verifying_key()
        .to_bytes()
}

/// The account id of a node key ([`ACCOUNT_ID_RULE`]).
#[must_use]
pub fn account_id(node_key: &[u8; 32]) -> String {
    app_identity_crypto::hex_lower(&Sha256::digest(node_key)[..16])
}
