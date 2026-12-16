//! The plaintext a mailbox object seals: the app it belongs to and the app's bytes.

use serde::{Deserialize, Serialize};
use zeroize::Zeroize;

/// The sealed content of a mailbox object: `{"app", "plaintext"}`. An object opens only for
/// the app it names. `plaintext` is the app's bytes as standard base64. Once the object is
/// authenticated, a reader ignores additional metadata. Both named fields remain required.
///
/// The field order is the order of the bytes a node has always sealed (`app`, then
/// `plaintext`); do not reorder the fields.
#[derive(Serialize, Deserialize)]
pub struct AppEnvelope {
    /// The app id, or a reserved namespace such as the pairing namespace.
    pub app: String,
    /// The app's bytes, standard base64.
    pub plaintext: String,
}

impl Drop for AppEnvelope {
    fn drop(&mut self) {
        self.plaintext.zeroize();
    }
}
