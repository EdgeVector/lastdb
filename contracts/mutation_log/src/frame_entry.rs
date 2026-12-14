//! The typed entry the node reads, filled from a frame.
//!
//! Until step 3 of the unified protocol the node, the relay segment and the reference relay
//! read [`SignedEntry`] and store its JSON form. [`Frame::entry`] fills that type from a frame
//! so those readers keep their code when the frame becomes what is stored and sent.
//!
//! What the typed entry of today cannot hold, and how it is filled until step 3 changes it:
//!
//! - **The two clocks.** A frame carries one `time`. Both `authored_at_ms` and `lamport` are
//!   filled with it; [`EntryHeader::time`] is the accessor to read.
//! - **The creation proof.** `log.create` has none. `birth_signature` is filled empty, and the
//!   owner is the signer of the frame.
//! - **The accepted proposal.** `log.data` names it by entry id, and the typed body names it by
//!   signer, stream, `seq` and a signature digest. `incorporated_from` is filled `None`;
//!   read the id with [`Frame::accepted_proposal`].
//! - **The file name.** The typed file reference carries a name that was always `"file"`. It
//!   is filled with that.
//! - **The entry id.** The id of a filled entry is [`Frame::id`]. `entry_hash` and
//!   `verify_entry_signature` are of the JSON form and do not apply to it.

use crate::entry::{BirthBody, DataBody, EntryHeader, HeadsBody, MutationFileRef, SignedEntry};
use crate::frame::Frame;
use crate::frame_body::FrameBody;
use crate::ids::EntryHash;
use crate::kinds::{EntryKind, StreamKind};
use crate::sealed::SEALED_NAMESPACE;
use crate::wire::encode_signature_b64url;

/// The name every file reference of a typed data entry carries.
const FILE_HANDLE: &str = "file";

impl Frame {
    /// The typed entry of this frame, or `None` for a label this build does not know.
    #[must_use]
    pub fn entry(&self) -> Option<SignedEntry> {
        let header = EntryHeader {
            database_id: self.header.database,
            node_key: self.header.signer,
            device_id: self.header.stream,
            writer_seq: self.header.seq,
            prev_hash: self.header.prev,
            authored_at_ms: self.header.time,
            lamport: self.header.time,
            seen_heads: self.header.seen.clone(),
            signature: encode_signature_b64url(&self.signature),
        };
        let fixed = |kind: EntryKind| kind.wire().to_owned();
        Some(match &self.body {
            FrameBody::Create { salt } => SignedEntry::Birth {
                namespace: fixed(EntryKind::Birth),
                body: BirthBody {
                    owner: header.node_key,
                    db_salt: *salt,
                    birth_signature: String::new(),
                },
                header,
            },
            FrameBody::Grant(body) => SignedEntry::Grant {
                header,
                namespace: fixed(EntryKind::Grant),
                body: body.clone(),
            },
            FrameBody::Data { file, sealed, .. } => SignedEntry::Data {
                header,
                body: sealed_data(StreamKind::Direct, sealed.clone(), *file),
            },
            FrameBody::Proposal {
                one_time_public,
                sealed,
            } => {
                let mut payload = Vec::with_capacity(32 + sealed.len());
                payload.extend_from_slice(one_time_public.as_bytes());
                payload.extend_from_slice(sealed);
                SignedEntry::Data {
                    header,
                    body: sealed_data(StreamKind::Proposal, payload, None),
                }
            }
            FrameBody::Heads(heads) => SignedEntry::Heads {
                header,
                namespace: fixed(EntryKind::Heads),
                body: HeadsBody {
                    publisher_heads: heads.clone(),
                },
            },
            FrameBody::Snapshot(body) => SignedEntry::Snapshot {
                header,
                namespace: fixed(EntryKind::Snapshot),
                body: body.clone(),
            },
            FrameBody::NotUnderstood { .. } => return None,
        })
    }

    /// The entry id of the proposal that this owner write accepts, if it accepts one.
    #[must_use]
    pub fn accepted_proposal(&self) -> Option<EntryHash> {
        match &self.body {
            FrameBody::Data { proposal, .. } => *proposal,
            _ => None,
        }
    }
}

fn sealed_data(stream: StreamKind, payload: Vec<u8>, file: Option<EntryHash>) -> DataBody {
    DataBody {
        stream,
        namespace: SEALED_NAMESPACE.to_owned(),
        payload,
        file: file.map(|sha256| MutationFileRef {
            file_handle: FILE_HANDLE.to_owned(),
            sha256,
        }),
        incorporated_from: None,
        grant_at_device: None,
        grant_at_seq: None,
    }
}
