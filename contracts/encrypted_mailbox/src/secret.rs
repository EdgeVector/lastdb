//! 32-byte secrets and keys. Debug output does not print the bytes.

use serde::{Deserialize, Serialize};

use crate::{ContractError, Hex32};

macro_rules! redacted_key {
    ($(#[$doc:meta])* $name:ident, $invalid:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Hex32);

        impl $name {
            /// Wrap 32 raw bytes. All zeros are rejected.
            pub fn from_bytes(bytes: [u8; 32]) -> Result<Self, ContractError> {
                if bytes == [0u8; 32] {
                    return Err(ContractError::Invalid($invalid));
                }
                Ok(Self(Hex32::from_bytes(bytes)))
            }

            /// Borrow the raw bytes.
            #[must_use]
            pub const fn as_bytes(&self) -> &[u8; 32] {
                self.0.as_bytes()
            }

            /// Reject all zeros, including a value that arrived through JSON.
            pub fn check(self) -> Result<(), ContractError> {
                if self.0 == Hex32::ZERO {
                    Err(ContractError::Invalid($invalid))
                } else {
                    Ok(())
                }
            }

            /// Lowercase hex, 64 characters.
            #[must_use]
            pub fn to_hex(self) -> String {
                self.0.to_hex()
            }

            /// Parse lowercase hex. All zeros are rejected.
            pub fn from_hex(text: &str) -> Result<Self, ContractError> {
                let key =
                    Self(Hex32::from_hex(text).map_err(|_| ContractError::Invalid($invalid))?);
                key.check()?;
                Ok(key)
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
    /// Mailbox or deliver secret. 32 raw bytes, lowercase hex on the wire.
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
