//! The two JSON documents of a member proposal.
//!
//! A node that may only propose submits a [`ProposalDocument`]: one mutation of one record,
//! without a file. The node checks it against its replica and seals a [`ProposalIntent`] into
//! the signed proposal entry; the owner reads that intent when it decides the proposal.
//!
//! Both are stored bytes: the document's SHA-256 identifies a retried submission, and the
//! intent is sealed and signed. serde_json writes struct fields in declaration order, so the
//! declaration order here is the byte order. Do not reorder fields.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

/// The `type` of a proposal document. Only `mutation` exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProposalKind {
    /// One mutation of one record.
    Mutation,
}

/// The primary key of the record a proposal changes. `range` is written as `null` when the
/// schema has none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposalKey {
    /// The hash part of the key.
    pub hash: String,
    /// The range part of the key, or `null`.
    #[serde(deserialize_with = "required_nullable")]
    pub range: Option<String>,
}

/// What a create expects of the record: that none holds the key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExpectAbsent {
    /// No record holds the key.
    Absent,
}

/// What a replace or a delete expects of the record: the revision the member read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExpectRevision {
    /// The record is at this revision.
    Revision {
        /// The revision of the record.
        revision: String,
    },
}

/// The change a proposal document asks for, tagged by `mutation_type`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mutation_type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProposalChange {
    /// Create a record at a key no record holds.
    Create {
        /// Always absent.
        expected: ExpectAbsent,
        /// The record's field values.
        record: Map<String, Value>,
    },
    /// Replace the record at the revision the member read.
    Replace {
        /// The revision the member read.
        expected: ExpectRevision,
        /// The record's field values.
        record: Map<String, Value>,
    },
    /// Delete the record at the revision the member read.
    Delete {
        /// The revision the member read.
        expected: ExpectRevision,
    },
}

impl ProposalChange {
    /// The wire name of the mutation type.
    #[must_use]
    pub const fn mutation_type(&self) -> IntentMutation {
        match self {
            Self::Create { .. } => IntentMutation::Create,
            Self::Replace { .. } => IntentMutation::Replace,
            Self::Delete { .. } => IntentMutation::Delete,
        }
    }

    /// The revision a replace or a delete expects.
    #[must_use]
    pub fn revision(&self) -> Option<&str> {
        match self {
            Self::Create { .. } => None,
            Self::Replace { expected, .. } | Self::Delete { expected } => {
                let ExpectRevision::Revision { revision } = expected;
                Some(revision)
            }
        }
    }

    /// The field values of a create or a replace.
    #[must_use]
    pub const fn record(&self) -> Option<&Map<String, Value>> {
        match self {
            Self::Create { record, .. } | Self::Replace { record, .. } => Some(record),
            Self::Delete { .. } => None,
        }
    }
}

/// The document a node that may only propose submits: `type`, `schema`, `key_value`, then the
/// change (`mutation_type`, `expected`, and `record` for a create or a replace). A proposal
/// carries no file, so `file` and `inline_file` are unknown fields and are refused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProposalDocument {
    /// Always `mutation`.
    #[serde(rename = "type")]
    pub kind: ProposalKind,
    /// The schema of the record.
    pub schema: String,
    /// The record's primary key.
    pub key_value: ProposalKey,
    /// The change. Its fields follow the fields above in the document.
    #[serde(flatten)]
    pub change: ProposalChange,
}

/// The mutation type of a proposal intent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentMutation {
    /// A create.
    Create,
    /// A replace.
    Replace,
    /// A delete.
    Delete,
}

/// The stamp of the write that won a record, in the order used by the signed intent.
/// Additional metadata does not participate in comparing the four stamp fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentStamp {
    /// The order of the write, in milliseconds.
    pub time_ms: u64,
    /// The stream of the writer.
    pub stream: String,
    /// The node key of the writer.
    pub signer: String,
    /// The writer's sequence number.
    pub seq: u64,
}

/// The `type` tag of [`IntentExpected::Absent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbsentTag {
    /// `absent`.
    Absent,
}

/// The `type` tag of [`IntentExpected::Stamp`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StampTag {
    /// `stamp`.
    Stamp,
}

/// The record state an intent expects. `{"type":"absent"}`, or `{"stamp":…,"type":"stamp"}`
/// where a null stamp names no write and never matches. A change to the meaning of a
/// precondition requires a higher frame feature level. Readers ignore extra metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum IntentExpected {
    /// No record holds the key.
    Absent {
        /// Always `absent`.
        #[serde(rename = "type")]
        kind: AbsentTag,
    },
    /// The record is at the write with this stamp.
    Stamp {
        /// The stamp of the write that won the record, or `null`.
        stamp: Option<IntentStamp>,
        /// Always `stamp`.
        #[serde(rename = "type")]
        kind: StampTag,
    },
}

impl<'de> Deserialize<'de> for IntentExpected {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Tag {
            Absent(AbsentTag),
            Stamp(StampTag),
        }

        #[derive(Deserialize)]
        struct Expected {
            #[serde(rename = "type")]
            kind: Tag,
            // Missing is valid only for `absent`. An explicit null belongs only to `stamp`.
            #[serde(default, deserialize_with = "present_stamp")]
            stamp: Option<Option<IntentStamp>>,
        }

        let expected = Expected::deserialize(deserializer)?;
        match (expected.kind, expected.stamp) {
            (Tag::Absent(kind), None) => Ok(Self::Absent { kind }),
            (Tag::Stamp(kind), Some(stamp)) => Ok(Self::Stamp { stamp, kind }),
            (Tag::Absent(_), Some(_)) => Err(serde::de::Error::custom("absent cannot carry stamp")),
            (Tag::Stamp(_), None) => Err(serde::de::Error::missing_field("stamp")),
        }
    }
}

fn present_stamp<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<IntentStamp>>, D::Error> {
    Option::<IntentStamp>::deserialize(deserializer).map(Some)
}

/// The owner decision envelope sealed into a signed proposal: `expected`,
/// `mutation_type`, and `record` for a create or a replace. The form is open: a member this
/// build does not know is read past, and it stays in the signed frame.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProposalIntent {
    /// The record state the proposal expects.
    pub expected: IntentExpected,
    /// The mutation type.
    pub mutation_type: IntentMutation,
    /// The field values of a create or a replace; omitted for a delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record: Option<Map<String, Value>>,
}

/// A field that must be present and may be `null`.
fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}
