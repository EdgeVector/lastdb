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
    /// True when this build applies the entry: it is of one of the six log labels and needs
    /// no higher feature level than this build's. `false` for a frame of a label this build does not
    /// know and for one that needs a newer LastDB. A holder keeps such a frame and applies
    /// nothing at or after it on its stream until a build that understands it reads it.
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
