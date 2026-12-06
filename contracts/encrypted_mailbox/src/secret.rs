//! 32-byte secrets and keys. Debug output does not print the bytes, and values
//! are zeroized on drop.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use subtle::ConstantTimeEq as _;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::ContractError;

const ZERO_BYTES: [u8; 32] = [0u8; 32];

fn parse_nonzero_hex32(text: &str, field: &'static str) -> Result<[u8; 32], ContractError> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(ContractError::Invalid(field));
    }
    let mut out = [0u8; 32];
    for (dst, chunk) in out.iter_mut().zip(text.as_bytes().chunks_exact(2)) {
        *dst = (nibble(chunk[0]) << 4) | nibble(chunk[1]);
    }
    if bool::from(out.as_slice().ct_eq(ZERO_BYTES.as_slice())) {
        out.zeroize();
        return Err(ContractError::Invalid(field));
    }
    Ok(out)
}

const fn nibble(byte: u8) -> u8 {
    match byte {
        b'0'..=b'9' => byte - b'0',
        b'a'..=b'f' => byte - b'a' + 10,
        _ => 0,
    }
}

macro_rules! redacted_key {
    ($(#[$doc:meta])* $name:ident, $invalid:literal) => {
        $(#[$doc])*
        #[derive(Clone, Zeroize, ZeroizeOnDrop)]
        pub struct $name([u8; 32]);

        impl $name {
            /// Wrap 32 raw bytes. All zeros are rejected.
            pub fn from_bytes(mut bytes: [u8; 32]) -> Result<Self, ContractError> {
                if bool::from(bytes.as_slice().ct_eq(ZERO_BYTES.as_slice())) {
                    bytes.zeroize();
                    return Err(ContractError::Invalid($invalid));
                }
                let secret = Self(bytes);
                bytes.zeroize();
                Ok(secret)
            }

            /// Borrow the raw bytes.
            #[must_use]
            pub const fn as_bytes(&self) -> &[u8; 32] {
                &self.0
            }

            /// Reject all zeros.
            pub fn check(&self) -> Result<(), ContractError> {
                if bool::from(self.0.as_slice().ct_eq(ZERO_BYTES.as_slice())) {
                    Err(ContractError::Invalid($invalid))
                } else {
                    Ok(())
                }
            }

            /// Lowercase hex, 64 characters.
            #[must_use]
            pub fn to_hex(&self) -> String {
                app_identity_crypto::hex_lower(&self.0)
            }

            /// Parse lowercase hex. All zeros are rejected.
            pub fn from_hex(text: &str) -> Result<Self, ContractError> {
                let mut bytes = parse_nonzero_hex32(text, $invalid)?;
                let secret = Self(bytes);
                bytes.zeroize();
                Ok(secret)
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                bool::from(self.0.as_slice().ct_eq(other.0.as_slice()))
            }
        }

        impl Eq for $name {}

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut hex = self.to_hex();
                let encoded = serializer.serialize_str(&hex);
                hex.zeroize();
                encoded
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let mut text = String::deserialize(deserializer)?;
                let parsed = Self::from_hex(&text);
                text.zeroize();
                parsed.map_err(serde::de::Error::custom)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(stringify!($name))
            }
        }
    };
}

redacted_key!(
    /// Invite, contact-link, or deliver secret. 32 raw bytes, lowercase hex on the wire.
    Secret,
    "secret"
);
redacted_key!(
    /// AES-256-GCM key for a deliver link. 32 raw bytes, lowercase hex on the wire.
    LinkKey,
    "link_key"
);
redacted_key!(
    /// Database content read key carried in invitation join material.
    ReadKey,
    "read_key"
);
redacted_key!(
    /// One-time invite upload voucher. 32 raw bytes. ExeMem stores only its hash.
    Voucher,
    "voucher"
);
