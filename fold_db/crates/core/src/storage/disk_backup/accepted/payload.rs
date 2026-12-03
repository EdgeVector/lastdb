//! One payload definition for encoding captured changes and decoding them on another node.
//! Capture borrows the store mutation. Deserialization owns the decoded values.

pub use disk_format::dto_store::{
    AcceptedBodyRow as AcceptedBody, AcceptedFileSectionRow as FileSection,
    AcceptedInlineSectionRow as InlineSection,
};
