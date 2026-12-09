//! Recovery phrase for a node this process just created.
//!
//! The seed stays in the core. These calls return the words for display, and
//! only until the person confirms them. They do not read `identity.key` and
//! they do not log the words.

use super::Node;

impl Node {
    /// Words for a new node, until [`Self::confirm_recovery_phrase`].
    ///
    /// Reading again before confirmation returns the same words, so a screen
    /// can redraw. The words are not logged.
    ///
    /// # Errors
    ///
    /// This node was not created in this process, or the phrase was confirmed.
    pub fn recovery_phrase(&self) -> Result<String, String> {
        self.with_host(|host| host.unconfirmed_recovery_phrase())
    }

    /// Drop the phrase. The seed stays in the core.
    ///
    /// # Errors
    ///
    /// The phrase was already confirmed, or this node was not new.
    pub fn confirm_recovery_phrase(&self) -> Result<(), String> {
        self.with_host(|host| host.confirm_recovery_phrase())
    }
}
