//! The feature level every signed change carries, and the one table of what each feature needs.
//!
//! ```text
//! header = … ‖ time_ms(8) ‖ needs(2) ‖ n(2) ‖ …      needs: u16, big-endian
//! ```
//!
//! `needs` is a protocol feature level, not a LastDB release. Level 1 is the protocol as it
//! first ships. Each later addition to the protocol (a new label, a new flag bit or a new member
//! of a body, a new sealed wrapper or content kind that a frame carries) is one [`Feature`] with
//! the next level, written once in [`FEATURES`]. A frame needs the highest level among the
//! features it uses ([`crate::FrameBody::features`]), so a frame that does not use the new flag
//! or member still needs only the level it needed before: "needs X when Y is used".
//!
//! `needs` is never chosen where a change is signed: the author functions read it from the table
//! ([`needs_of`]). A build understands every level up to [`THIS_LEVEL`], the highest level in its
//! table. A frame that needs a higher level reads exactly as a frame of a label the build does
//! not know ([`crate::FrameBody::NotUnderstood`]): the signature and the chain link are checked,
//! the bytes are kept, nothing of it is applied and its stream waits until a build that knows
//! the level reads it.
//!
//! u16 is the width: one level for each addition, 65535 additions. A level is never reused and
//! a line of the table never changes once released.
//!
//! The release that signed a frame is not in the frame: the same content signed by two builds is
//! the same bytes and has the same entry id.

use std::fmt;

use crate::labels::LogLabel;

/// A protocol feature level: the `needs` of a frame. Big-endian u16 in a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FeatureLevel(pub u16);

impl FeatureLevel {
    /// The length of a level in a frame.
    pub const BYTES: usize = 2;

    /// The bytes of the level in a frame, big-endian.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; Self::BYTES] {
        self.0.to_be_bytes()
    }

    /// The level that `bytes` are in a frame.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; Self::BYTES]) -> Self {
        Self(u16::from_be_bytes(bytes))
    }

    const fn max(self, other: Self) -> Self {
        if other.0 > self.0 {
            other
        } else {
            self
        }
    }
}

impl fmt::Display for FeatureLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The level of the protocol as it first ships. Every feature of the first table has it.
pub const FIRST_LEVEL: FeatureLevel = FeatureLevel(1);

/// One feature of the protocol that a frame can use: a label, or a later addition to what a
/// label may carry. Each has one line in [`FEATURES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Feature {
    /// A `log.create` frame.
    LogCreate,
    /// A `log.grant` frame.
    LogGrant,
    /// A `log.data` frame, with the flags of level 1 (file, accepted proposal).
    LogData,
    /// A `log.proposal` frame.
    LogProposal,
    /// A `log.heads` frame.
    LogHeads,
    /// A `log.snapshot` frame.
    LogSnapshot,
    /// Proof builds only: what a newer LastDB adds. A data frame signed with
    /// `author_data_as_newer` and a frame of `log.proof-future` use it.
    #[cfg(feature = "proof-future-label")]
    ProofFuture,
}

/// What each feature needs. This is the one place a `needs` value is written. A line never
/// changes once released; an addition gets a new [`Feature`] and the next level.
pub const FEATURES: &[(Feature, FeatureLevel)] = &[
    (Feature::LogCreate, FIRST_LEVEL),
    (Feature::LogGrant, FIRST_LEVEL),
    (Feature::LogData, FIRST_LEVEL),
    (Feature::LogProposal, FIRST_LEVEL),
    (Feature::LogHeads, FIRST_LEVEL),
    (Feature::LogSnapshot, FIRST_LEVEL),
    #[cfg(feature = "proof-future-label")]
    (Feature::ProofFuture, FeatureLevel(2)),
];

/// The highest level this build understands: the highest level in [`FEATURES`].
pub const THIS_LEVEL: FeatureLevel = {
    let mut at = 0;
    let mut level = FIRST_LEVEL;
    while at < FEATURES.len() {
        level = level.max(FEATURES[at].1);
        at += 1;
    }
    level
};

/// The level `feature` needs.
#[must_use]
pub fn level_of(feature: Feature) -> FeatureLevel {
    FEATURES
        .iter()
        .find(|(known, _)| *known == feature)
        .map_or(THIS_LEVEL, |(_, level)| *level)
}

/// The feature of a frame of `label`.
#[must_use]
pub const fn label_feature(label: LogLabel) -> Feature {
    match label {
        LogLabel::Create => Feature::LogCreate,
        LogLabel::Grant => Feature::LogGrant,
        LogLabel::Data => Feature::LogData,
        LogLabel::Proposal => Feature::LogProposal,
        LogLabel::Heads => Feature::LogHeads,
        LogLabel::Snapshot => Feature::LogSnapshot,
    }
}

/// The `needs` of a frame that uses `features`: the highest of their levels. A frame that names
/// no feature of the table (a label only this build knows) needs this build's level.
#[must_use]
pub fn needs_of(features: &[Feature]) -> FeatureLevel {
    if features.is_empty() {
        return THIS_LEVEL;
    }
    features
        .iter()
        .fold(FIRST_LEVEL, |level, feature| level.max(level_of(*feature)))
}

/// True when this build reads a frame that says it needs `needs`.
#[must_use]
pub fn reads(needs: FeatureLevel) -> bool {
    needs <= THIS_LEVEL
}
