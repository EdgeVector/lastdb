//! Calls only a browser page makes. A native app does not get them.

use crate::{FfiError, Node};

impl Node {
    /// Sign an app's publication statement. See the node's `sign_publication`.
    ///
    /// # Errors
    ///
    /// The statement is not a publication, or the node is closed.
    pub fn sign_publication(&self, statement: &[u8]) -> Result<String, FfiError> {
        self.inner
            .sign_publication(statement)
            .map_err(FfiError::node)
    }

    /// Sign one question to the relay about whether this node is a named member of `database`.
    ///
    /// # Errors
    ///
    /// The database or nonce is invalid, the node has no relay, or it is closed.
    pub fn sign_stream_question(
        &self,
        database: &str,
        nonce: &str,
        issued_at_secs: u64,
    ) -> Result<lastdb_node::embedded::RelayQuestion, FfiError> {
        self.inner
            .sign_stream_question(database, nonce, issued_at_secs)
            .map_err(FfiError::node)
    }
}
