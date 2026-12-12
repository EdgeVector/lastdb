//! A non-secret object under the reserved namespace, sealed to this node's key.
//!
//! The Linux proof asks the app API to open it. Decryption succeeds and the
//! reserved-namespace refusal still drops the plaintext.

use std::path::Path;

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use encrypted_mailbox::{Millis, ObjectHeader, ObjectKind, OBJECT_VERSION};

use super::code::{now_ms, random_address};
use super::{require_enabled, NAMESPACE};

pub const CANARY_TEXT: &str = "pairing-canary-not-the-seed";

pub fn seal_canary(home: &Path) -> Result<String, String> {
    require_enabled()?;
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or_else(|| "home has no identity.key".to_string())?;
    let signing = SigningKey::from_bytes(&seed);
    let recipient = signing.verifying_key().to_montgomery().to_bytes();
    let header = ObjectHeader {
        version: OBJECT_VERSION,
        kind: ObjectKind::Mailbox,
        address: random_address()?,
        issued_at_ms: Millis::from_u64(now_ms()?),
    };
    let wrapped = serde_json::to_vec(&encrypted_mailbox::AppEnvelope {
        app: NAMESPACE.to_owned(),
        plaintext: STANDARD.encode(CANARY_TEXT.as_bytes()),
    })
    .map_err(|error| format!("pairing canary: {error}"))?;
    let object =
        crate::mailbox::seal_mailbox(&header, &wrapped, &recipient).map_err(super::map_mailbox)?;
    Ok(STANDARD.encode(object))
}
