//! Constructors for the contract's read and write items with every optional field left out.
//!
//! Each function returns the contract struct, so an option is set with struct update syntax:
//!
//! ```ignore
//! let read = ReadItem::ByRange(ReadByRange {
//!     via: Some("state".into()),
//!     ..items::by_range("my/Note", Range::All(RangeAll { hash: "open".into() }))
//! });
//! ```

use lastdb_api::write::{OpCreate, OpDelete, OpReplace};
use lastdb_api::{
    FieldValues, FilePatch, KeyInput, OnlyTrue, Range, ReadByKey, ReadByRange, ReadKeyList,
    SchemaName, WriteCreate, WriteDelete, WriteReplace,
};

/// A key with a hash and no range.
#[must_use]
pub fn key(hash: &str) -> KeyInput {
    KeyInput {
        hash: hash.to_owned(),
        range: None,
    }
}

/// A key with a hash and a range.
#[must_use]
pub fn key_range(hash: &str, range: &str) -> KeyInput {
    KeyInput {
        hash: hash.to_owned(),
        range: Some(range.to_owned()),
    }
}

/// The record at one key of `schema`, in the default database.
#[must_use]
pub fn by_key(schema: &str, key: KeyInput) -> ReadByKey {
    ReadByKey {
        database: None,
        schema: SchemaName(schema.to_owned()),
        key,
        via: None,
        limit: None,
        cursor: None,
        keys_only: None,
        file: None,
        file_dir: None,
    }
}

/// The records of `schema` in one range, in the default database.
#[must_use]
pub fn by_range(schema: &str, range: Range) -> ReadByRange {
    ReadByRange {
        database: None,
        schema: SchemaName(schema.to_owned()),
        range,
        via: None,
        limit: None,
        cursor: None,
        keys_only: None,
        file: None,
        file_dir: None,
    }
}

/// The primary keys of the whole schema, a page at a time (`cursor` to continue).
#[must_use]
pub fn key_list(schema: &str) -> ReadKeyList {
    ReadKeyList {
        database: None,
        schema: SchemaName(schema.to_owned()),
        keys_only: OnlyTrue,
        limit: None,
        cursor: None,
    }
}

/// Create a record. A record at that key is a conflict with reason `exists`.
#[must_use]
pub fn create(schema: &str, key: KeyInput, record: FieldValues) -> WriteCreate {
    WriteCreate {
        database: None,
        schema: SchemaName(schema.to_owned()),
        op: OpCreate,
        key,
        record,
        file: None,
        inline_file: None,
    }
}

/// Replace the record whose revision is `revision`. Another revision is a conflict with reason
/// `revision`; no record, reason `absent`. The file and the inline file are kept.
#[must_use]
pub fn replace(schema: &str, key: KeyInput, record: FieldValues, revision: &str) -> WriteReplace {
    WriteReplace {
        database: None,
        schema: SchemaName(schema.to_owned()),
        op: OpReplace,
        key,
        record,
        revision: revision.to_owned(),
        file: FilePatch::Absent,
        inline_file: FilePatch::Absent,
    }
}

/// Delete the record whose revision is `revision`.
#[must_use]
pub fn delete(schema: &str, key: KeyInput, revision: &str) -> WriteDelete {
    WriteDelete {
        database: None,
        schema: SchemaName(schema.to_owned()),
        op: OpDelete,
        key,
        revision: revision.to_owned(),
    }
}
