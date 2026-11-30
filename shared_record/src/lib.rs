//! Shared record values and keys against the store.
//!
//! A member's proposal and the owner's incorporation name a record of a shared database by its
//! schema name and one joined record key (a hash key, or the hash and range joined by
//! `mutation_log::RANGE_SEPARATOR` for a hash-range schema), and carry its value as a UTF-8 JSON
//! object of the record's fields. This crate maps that key onto the store's key, decodes that
//! value, reads the live record a proposal is checked against, and holds the size bound every
//! shared write obeys. The node calls it from `lastdb_node/src/log_sync` (`proposal`,
//! `incorporate`).

mod attachments;
mod key;
mod read;
mod validate;
mod value;

pub use attachments::FileSection;
pub use key::{canonical_record_key, canonical_record_key_from_joined, key_value};
pub use read::{read_alternates, read_revision, read_revision_and_creator};
pub use validate::check_shared_record_size;
pub use value::{decode_record_value, resolve_alternates, Alternates, DecodedRecord};
