//! What a frame is, as the proofs read it.

use mutation_log::{Grantee, Hex32, SignedEntry, StreamKind};
use serde::Serialize;

#[derive(Serialize)]
struct FileName {
    blob_id: String,
}

#[derive(Serialize)]
struct Head {
    stream: String,
    seq: u64,
    entry_id: String,
}

#[derive(Serialize)]
struct Position {
    signer: String,
    stream: String,
    seq: u64,
    entry_id: String,
    time: u64,
    /// True for a stream of the signer of the snapshot entry.
    own: bool,
}

/// The fields of the body of an entry, by kind.
#[derive(Serialize)]
#[serde(untagged)]
enum KindFields {
    Creation {
        db_salt: String,
    },
    Grant {
        grantee: String,
        role: &'static str,
        until_ms: u64,
        renew_until_ms: Option<u64>,
    },
    Data {
        /// `direct` or `proposal`. Not `stream`, which names the stream of the frame.
        data_stream: &'static str,
        file: Option<FileName>,
        incorporated_from: Option<String>,
        sealed_bytes: usize,
    },
    Heads {
        heads: Vec<Head>,
    },
    Snapshot {
        manifest_blob_id: String,
        manifest_bytes: u64,
        through: Vec<Position>,
    },
    NotUnderstood {
        label: String,
        /// True for one of the log labels this build knows: the entry is not understood only
        /// because its header says it needs a newer LastDB than this build.
        known_label: bool,
    },
}

/// What one frame is.
#[derive(Serialize)]
pub struct View {
    kind: &'static str,
    /// False for an entry this build keeps and does not apply: one of a label it does not
    /// know, or one that needs a newer LastDB.
    understood: bool,
    signer: String,
    database_id: String,
    stream: String,
    seq: u64,
    prev: String,
    time: u64,
    needs: String,
    written_by: String,
    seen: Vec<String>,
    frame: String,
    frame_bytes: usize,
    id: String,
    #[serde(flatten)]
    body: KindFields,
}

/// What the scripts call the kind of an entry.
const fn kind_name(entry: &SignedEntry) -> &'static str {
    match entry {
        SignedEntry::Creation { .. } => "creation",
        SignedEntry::Data { .. } => "data",
        SignedEntry::Grant { .. } => "grant",
        SignedEntry::Heads { .. } => "heads",
        SignedEntry::Snapshot { .. } => "snapshot",
        SignedEntry::NotUnderstood { .. } => "not_understood",
    }
}

/// The fields of the body of `entry`.
fn body_of(entry: &SignedEntry) -> KindFields {
    match entry {
        SignedEntry::Creation { body, .. } => KindFields::Creation {
            db_salt: body.db_salt.to_hex(),
        },
        SignedEntry::Grant { body, .. } => KindFields::Grant {
            grantee: match &body.grantee {
                Grantee::Any => "any".to_owned(),
                Grantee::Member(key) => key.to_hex(),
            },
            role: body.role.wire(),
            until_ms: body.until_ms,
            renew_until_ms: body.renew_until_ms,
        },
        SignedEntry::Data { body, .. } => {
            let proposal = body.stream == StreamKind::Proposal;
            // The payload of a proposal starts with its one-time public key.
            let key_bytes = if proposal { 32 } else { 0 };
            KindFields::Data {
                data_stream: if proposal { "proposal" } else { "direct" },
                file: body.file.as_ref().map(|file| FileName {
                    blob_id: file.to_hex(),
                }),
                incorporated_from: body.incorporated_from.as_ref().map(Hex32::to_hex),
                sealed_bytes: body.payload.len().saturating_sub(key_bytes),
            }
        }
        SignedEntry::Heads { body, .. } => KindFields::Heads {
            heads: body
                .heads
                .iter()
                .map(|head| Head {
                    stream: head.stream.to_hex(),
                    seq: head.seq,
                    entry_id: head.entry_id.to_hex(),
                })
                .collect(),
        },
        SignedEntry::Snapshot { header, body } => KindFields::Snapshot {
            manifest_blob_id: body.manifest_blob_id.to_hex(),
            manifest_bytes: body.manifest_bytes,
            through: body
                .through
                .iter()
                .map(|position| {
                    let stream = position.stream_id(header.signer);
                    Position {
                        signer: stream.signer.to_hex(),
                        stream: stream.stream.to_hex(),
                        seq: position.seq,
                        entry_id: position.entry_id.to_hex(),
                        time: position.time,
                        own: stream.signer == header.signer,
                    }
                })
                .collect(),
        },
        SignedEntry::NotUnderstood { label, .. } => KindFields::NotUnderstood {
            label: label.clone(),
            known_label: mutation_log::LogLabel::parse(label).is_some(),
        },
    }
}

/// What `entry` is.
pub fn view_of(entry: &SignedEntry) -> View {
    let header = entry.header();
    View {
        kind: kind_name(entry),
        understood: entry.understood(),
        signer: header.signer.to_hex(),
        database_id: header.database_id.to_hex(),
        stream: header.stream.to_hex(),
        seq: header.seq,
        prev: header.prev.to_hex(),
        time: header.time,
        needs: header.needs.to_string(),
        written_by: header.written_by.to_string(),
        seen: header.seen.iter().map(Hex32::to_hex).collect(),
        frame: entry.to_text(),
        frame_bytes: entry.frame().len(),
        id: entry.id().to_hex(),
        body: body_of(entry),
    }
}
