//! The two signatures a browser page asks of its node. The seed stays in the core, and
//! neither call signs bytes the node itself would read as its own protocol.

use app_identity_crypto::hex_lower;
use relay_protocol::{NamedMemberRequest, Route, REQUEST_LABEL};
use sha2::{Digest, Sha256};

use super::Node;

const MAX_PUBLICATION_BYTES: usize = 8000;
const PUBLICATION_SUFFIX: &str = "-publish-v1";

/// A signed `database.named` request for one database. A live room sends it to the
/// relay to learn whether the signer is a named member.
pub struct RelayQuestion {
    pub signer: String,
    /// The path the signature covers.
    pub path: &'static str,
    /// The exact request body the signature covers.
    pub body: String,
    pub signature: String,
}

impl Node {
    /// Ed25519 signature, in hex, of an app's publication statement. The first line of the
    /// statement is `<app>-publish-v1`, which no node protocol message starts with.
    ///
    /// # Errors
    ///
    /// The statement is not a publication, is too large, or the node is closed.
    pub fn sign_publication(&self, statement: &[u8]) -> Result<String, String> {
        let first = statement
            .split(|byte| *byte == b'\n')
            .next()
            .unwrap_or_default();
        let app = first.strip_suffix(PUBLICATION_SUFFIX.as_bytes());
        let named = app.is_some_and(|app| {
            (1..=64).contains(&app.len())
                && app
                    .iter()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        });
        if !named || first.len() == statement.len() || statement.len() > MAX_PUBLICATION_BYTES {
            return Err("that message is not an app publication".into());
        }
        self.with_host(|host| Ok(hex_lower(&host.keypair.sign(statement).to_bytes())))
    }

    /// Sign one `database.named` question for this node's relay. The route and the signer
    /// are fixed here, so the signature asks only whether this key is a named member.
    ///
    /// # Errors
    ///
    /// The database or nonce is not 64 hex characters, the node has no relay, or it is closed.
    pub fn sign_stream_question(
        &self,
        database: &str,
        nonce: &str,
        issued_at_secs: u64,
    ) -> Result<RelayQuestion, String> {
        if !relay_protocol::is_hex64(database) || !relay_protocol::is_hex64(nonce) {
            return Err("not a database id and a nonce".into());
        }
        let host = self
            .relay_url()
            .and_then(relay_protocol::request_host)
            .ok_or("this node has no relay")?;
        let signer = self.node_key()?;
        let body = serde_json::to_string(&NamedMemberRequest {
            database_id: database.to_owned(),
        })
        .map_err(|error| error.to_string())?;
        let message = relay_protocol::signed_message(
            &host,
            Route::DatabaseNamed.path(),
            &signer,
            database,
            &hex_lower(&Sha256::digest(body.as_bytes())),
            &issued_at_secs.to_string(),
            nonce,
        );
        let signed = [REQUEST_LABEL.as_bytes(), &[0], message.as_bytes()].concat();
        let signature =
            self.with_host(|host| Ok(hex_lower(&host.keypair.sign(&signed).to_bytes())))?;
        Ok(RelayQuestion {
            signer,
            path: Route::DatabaseNamed.path(),
            body,
            signature,
        })
    }
}
