//! The serde form of a signed entry, with no check that it is closed.
//!
//! serde cannot refuse unknown fields on a type that flattens its header and body, so
//! [`SignedEntry`] does not derive `Deserialize`. Its reader ([`crate::read_closed_entry`])
//! decodes this form and then requires the JSON to be exactly what the entry type writes.

use serde::Deserialize;
use serde_json::Value;

use crate::entry::{
    BirthBody, BlobDeleteBody, BundleBody, DataBody, EntryHeader, GrantBody, HeadsBody, RelaysBody,
    SchemaBody, SignedEntry, SnapshotBody,
};

#[derive(Deserialize)]
#[serde(remote = "SignedEntry", tag = "kind", rename_all = "snake_case")]
enum OpenForm {
    Birth {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: BirthBody,
    },
    Data {
        #[serde(flatten)]
        header: EntryHeader,
        #[serde(flatten)]
        body: DataBody,
    },
    Bundle {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: BundleBody,
    },
    Grant {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: GrantBody,
    },
    Schema {
        #[serde(flatten)]
        header: EntryHeader,
        #[serde(flatten)]
        body: SchemaBody,
    },
    #[serde(rename = "blob_delete")]
    BlobDelete {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: BlobDeleteBody,
    },
    Heads {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: HeadsBody,
    },
    Relays {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: RelaysBody,
    },
    Snapshot {
        #[serde(flatten)]
        header: EntryHeader,
        namespace: String,
        #[serde(flatten)]
        body: SnapshotBody,
    },
}

/// Decode `value` as an entry of a known kind, dropping any field its kind does not have.
pub(crate) fn decode(value: Value) -> Result<SignedEntry, serde_json::Error> {
    OpenForm::deserialize(value)
}
