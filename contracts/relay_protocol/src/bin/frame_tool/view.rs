//! What a frame is, as the proofs read it.

use mutation_log::{Grantee, Hex32, SignedEntry, StreamKind};
use serde::Serialize;

#[derive(Serialize)]
struct FileName {
    sha256: String,
}

#[derive(Serialize)]
struct Head {
    device_id: String,
    writer_seq: u64,
    entry_hash: String,
}

#[derive(Serialize)]
struct Position {
    node_key: String,
    device_id: String,
    writer_seq: u64,
    entry_hash: String,
    order: u64,
    /// True for a stream of the signer of the snapshot entry.
    own: bool,
}

/// The fields of the body of an entry, by kind.
#[derive(Serialize)]
#[serde(untagged)]
enum KindFields {
    Birth {
        db_salt: String,
    },
    Grant {
        grantee: String,
        role: &'static str,
        until_ms: u64,
        renew_until_ms: Option<u64>,
    },
    Data {
        stream: &'static str,
        file: Option<FileName>,
        incorporated_from: Option<String>,
        sealed_bytes: usize,
    },
    Heads {
        heads: Vec<Head>,
    },
    Snapshot {
        manifest_sha256: String,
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
    node_key: String,
    database_id: String,
    device_id: String,
    writer_seq: u64,
    prev_hash: String,
    time: u64,
    lamport: u64,
    needs: String,
    written_by: String,
    seen_heads: Vec<String>,
    frame: String,
    frame_bytes: usize,
    id: String,
    #[serde(flatten)]
    body: KindFields,
}

/// What the scripts call the kind of an entry.
const fn kind_name(entry: &SignedEntry) -> &'static str {
    match entry {
        SignedEntry::Birth { .. } => "birth",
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
        SignedEntry::Birth { body, .. } => KindFields::Birth {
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
                stream: if proposal { "proposal" } else { "direct" },
                file: body.file.as_ref().map(|file| FileName {
                    sha256: file.to_hex(),
                }),
                incorporated_from: body.incorporated_from.as_ref().map(Hex32::to_hex),
                sealed_bytes: body.payload.len().saturating_sub(key_bytes),
            }
        }
        SignedEntry::Heads { body, .. } => KindFields::Heads {
            heads: body
                .publisher_heads
                .iter()
                .map(|head| Head {
                    device_id: head.device_id.to_hex(),
                    writer_seq: head.writer_seq,
                    entry_hash: head.entry_hash.to_hex(),
                })
                .collect(),
        },
        SignedEntry::Snapshot { header, body } => KindFields::Snapshot {
            manifest_sha256: body.manifest_sha256.to_hex(),
            manifest_bytes: body.manifest_bytes,
            through: body
                .through
                .iter()
                .map(|position| {
                    let stream = position.stream_id(header.node_key);
                    Position {
                        node_key: stream.node_key.to_hex(),
                        device_id: stream.device_id.to_hex(),
                        writer_seq: position.writer_seq,
                        entry_hash: position.entry_hash.to_hex(),
                        order: position.order,
                        own: stream.node_key == header.node_key,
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
        node_key: header.node_key.to_hex(),
        database_id: header.database_id.to_hex(),
        device_id: header.device_id.to_hex(),
        writer_seq: header.writer_seq,
        prev_hash: header.prev_hash.to_hex(),
        time: header.time,
        lamport: header.time,
        needs: header.needs.to_string(),
        written_by: header.written_by.to_string(),
        seen_heads: header.seen_heads.iter().map(Hex32::to_hex).collect(),
        frame: entry.to_text(),
        frame_bytes: entry.frame().len(),
        id: entry.id().to_hex(),
        body: body_of(entry),
    }
}
