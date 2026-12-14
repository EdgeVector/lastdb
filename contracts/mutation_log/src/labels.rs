//! The label table of the unified protocol.
//!
//! A label names what a signed thing, an id or a derived key is. It is `area.name`: 3 to 32
//! bytes of `a-z`, `0-9` and `-` with one dot, no product word and no version. A label has the
//! same layout for ever: a new need is a new label, never a changed one.

/// The labels this build knows.
pub mod label {
    /// The creation of a database: signed once by its owner. Body: `salt(32)`.
    pub const LOG_CREATE: &str = "log.create";
    /// A grant of a role until a time, signed by the owner.
    pub const LOG_GRANT: &str = "log.grant";
    /// A sealed data change, signed by the owner or a member with a write grant.
    pub const LOG_DATA: &str = "log.data";
    /// A change a member proposes, sealed to the owner.
    pub const LOG_PROPOSAL: &str = "log.proposal";
    /// The owner's stream heads. It cites the proposals it does not accept.
    pub const LOG_HEADS: &str = "log.heads";
    /// The owner's name of a snapshot and the stream positions it covers.
    pub const LOG_SNAPSHOT: &str = "log.snapshot";
    /// The label inside a database id: `SHA-256("id.database" ‖ 0x00 ‖ owner(32) ‖ salt(32))`.
    pub const ID_DATABASE: &str = "id.database";
    /// A label that only a proof build knows, for the proof that a build without it pauses and
    /// a build with it resumes. Its body is opaque bytes and applying it changes no record. No
    /// release is built with the `proof-future-label` feature, so no release knows it.
    #[cfg(feature = "proof-future-label")]
    pub const LOG_PROOF_FUTURE: &str = "log.proof-future";
}

/// The shortest label, in bytes.
pub const LABEL_MIN: usize = 3;
/// The longest label, in bytes.
pub const LABEL_MAX: usize = 32;

/// True when `bytes` is a label: 3 to 32 bytes of `a-z`, `0-9` and `-`, with one dot that is
/// neither the first nor the last byte.
#[must_use]
pub fn is_label(bytes: &[u8]) -> bool {
    (LABEL_MIN..=LABEL_MAX).contains(&bytes.len())
        && bytes.iter().filter(|byte| **byte == b'.').count() == 1
        && bytes.first() != Some(&b'.')
        && bytes.last() != Some(&b'.')
        && bytes
            .iter()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.'))
}

/// The six kinds of signed change in a log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LogLabel {
    /// [`label::LOG_CREATE`].
    Create,
    /// [`label::LOG_GRANT`].
    Grant,
    /// [`label::LOG_DATA`].
    Data,
    /// [`label::LOG_PROPOSAL`].
    Proposal,
    /// [`label::LOG_HEADS`].
    Heads,
    /// [`label::LOG_SNAPSHOT`].
    Snapshot,
}

impl LogLabel {
    /// Every log label this build knows, in the order of the design.
    pub const ALL: [Self; 6] = [
        Self::Create,
        Self::Grant,
        Self::Data,
        Self::Proposal,
        Self::Heads,
        Self::Snapshot,
    ];

    /// The label bytes.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => label::LOG_CREATE,
            Self::Grant => label::LOG_GRANT,
            Self::Data => label::LOG_DATA,
            Self::Proposal => label::LOG_PROPOSAL,
            Self::Heads => label::LOG_HEADS,
            Self::Snapshot => label::LOG_SNAPSHOT,
        }
    }

    /// The log label that `name` is. `None` for a label this build does not know.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == name)
    }
}
