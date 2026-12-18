//! Which entries this build applies, and what the others need.

use crate::entry::SignedEntry;
use crate::versions::{reads, FeatureLevel};

#[cfg(feature = "proof-future-label")]
fn applied_extra_label(label: &str) -> bool {
    label == crate::labels::label::LOG_PROOF_FUTURE
}

/// True when `label`, which is not one of the six log labels, is one this build still applies.
/// A build without the proof feature has none.
#[cfg(not(feature = "proof-future-label"))]
const fn applied_extra_label(_label: &str) -> bool {
    false
}

impl SignedEntry {
    /// Each label names an operation. Even with a supported `needs`, an unknown
    /// operation may affect records or grants, so its stream waits. Writers place
    /// optional metadata in non-critical members of a known sealed body. Readers
    /// can apply that operation while retaining the original frame bytes.
    #[must_use]
    pub fn understood(&self) -> bool {
        match self {
            Self::NotUnderstood { header, label } => {
                reads(header.needs) && applied_extra_label(label)
            }
            _ => true,
        }
    }

    /// The label of a frame this build does not apply. `None` for an entry it applies.
    #[must_use]
    pub fn not_understood_label(&self) -> Option<&str> {
        match self {
            Self::NotUnderstood { label, .. } if !self.understood() => Some(label),
            _ => None,
        }
    }

    /// The feature level the entry needs, when that is above this build's: the level to name
    /// when the holder says "upgrade LastDB". `None` for an entry this build is new enough for.
    #[must_use]
    pub fn needs_newer(&self) -> Option<FeatureLevel> {
        let needs = self.header().needs;
        (!reads(needs)).then_some(needs)
    }
}
