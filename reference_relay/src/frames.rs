//! `reference_relay frames`: read and sign frames for the proofs, with the product's own code.
//!
//! A proof script holds no definition of a frame. It sends frames to this program and gets
//! back what each one is, read by `mutation_log::SignedEntry` (the reader the relay and the
//! node use, which takes only a frame whose signature verifies), or it asks for one signed data
//! frame, written by `mutation_log::author_data`. One JSON request on stdin, one JSON answer on
//! stdout:
//!
//! - `{"view": ["<frame text>", ...]}` answers a list with one item for each frame: its fields,
//!   or `null` for text that is no frame.
//! - `{"sign_data": {"signing_key", "database", "stream", "seq", "prev", "time", "seen",
//!   "sealed", "file", "proposal"}}` answers `{"frame": "<frame text>"}`: a direct data entry
//!   at that place of a stream. The ids and the key are hex, `sealed` is base64url without
//!   padding. `needs` and `written_by` are the product's: the script passes neither.

use std::io::Read;

use app_identity_crypto::SigningKey;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use mutation_log::{
    author_data, AuthorCtx, DataBody, Grantee, Hex32, NodeKey, SignedEntry, StreamHead, StreamKind,
};
use serde::{Deserialize, Serialize};

/// The one request on stdin.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Asked {
    /// The texts of the frames to read.
    View(Vec<String>),
    /// One direct data entry to sign.
    SignData(Box<SignData>),
}

/// A direct data entry to sign, and its place on a stream.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignData {
    /// The Ed25519 seed of the signer.
    signing_key: Hex32,
    database: Hex32,
    stream: Hex32,
    seq: u64,
    /// The id of the entry before it; zeros at `seq` 1.
    prev: Hex32,
    time: u64,
    seen: Vec<Hex32>,
    /// The sealed bytes, in base64url without padding.
    sealed: String,
    file: Option<Hex32>,
    proposal: Option<Hex32>,
}

#[derive(Serialize)]
struct Signed {
    frame: String,
}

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
    },
}

/// What one frame is.
#[derive(Serialize)]
struct View<'a> {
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
    frame: &'a str,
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
        },
    }
}

/// What the frame in `text` is, or `None` when it is no frame that verifies.
fn view(text: &str) -> Option<View<'_>> {
    let entry = SignedEntry::from_text(text).ok()?;
    let header = entry.header();
    Some(View {
        kind: kind_name(&entry),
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
        frame: text,
        frame_bytes: entry.frame().len(),
        id: entry.id().to_hex(),
        body: body_of(&entry),
    })
}

/// Sign one direct data entry at the place the request names.
fn sign_data(request: SignData) -> Result<Signed, String> {
    if request.seq == 0 {
        return Err("`seq` is not a sequence number".to_owned());
    }
    let key = SigningKey::from_bytes(request.signing_key.as_bytes());
    let sealed = URL_SAFE_NO_PAD
        .decode(request.sealed.as_bytes())
        .map_err(|_| "`sealed` is not base64url".to_owned())?;
    let ctx = AuthorCtx {
        database_id: request.database,
        node_key: NodeKey::from_bytes(key.verifying_key().to_bytes()),
        device_id: request.stream,
        // The order value of the entry is `time`: the entry before it and the cited entries
        // are given no order value of their own here.
        stream_head: (request.seq > 1).then_some(StreamHead {
            entry_hash: request.prev,
            writer_seq: request.seq - 1,
            lamport: 0,
        }),
        seen_lamports: vec![0; request.seen.len()],
        seen_heads: request.seen,
        authored_at_ms: request.time,
    };
    let body = DataBody {
        stream: StreamKind::Direct,
        payload: sealed,
        file: request.file,
        incorporated_from: request.proposal,
    };
    let entry = author_data(&ctx, &key, body).map_err(|error| error.to_string())?;
    Ok(Signed {
        frame: entry.to_text(),
    })
}

/// Answer the one request on stdin.
///
/// # Errors
///
/// A request that is not JSON, names neither `view` nor `sign_data`, or asks for a frame that
/// cannot be signed.
pub fn frame_tool() -> Result<String, String> {
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .map_err(|error| error.to_string())?;
    let asked: Asked = serde_json::from_str(&input).map_err(|error| error.to_string())?;
    match asked {
        Asked::View(texts) => {
            let views: Vec<Option<View<'_>>> = texts.iter().map(|text| view(text)).collect();
            serde_json::to_string(&views)
        }
        Asked::SignData(request) => serde_json::to_string(&sign_data(*request)?),
    }
    .map_err(|error| error.to_string())
}
