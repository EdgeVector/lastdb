//! Print the byte vectors of the unified protocol
//! (`contracts/mutation_log/vectors/protocol.json`): one frame for each of the six log labels
//! (two for `log.grant`), one frame of a label this build does not know, one frame of a known
//! label that needs a feature level above every build, the database id and the fixed stream
//! names; and, in the Wycheproof style, the frames every reader must refuse, each with the reason
//! (`refused`). Every valid frame carries `needs` from the table of this crate. The keys are fixed
//! and Ed25519 signing is deterministic, so the output never changes.
//!
//! The Contract documents job of `ci-required` runs this and compares the output with the
//! committed file byte for byte. Before it prints, the program reads every frame back with
//! `read_frame`: the signature verifies over the bytes, the entry id is `SHA-256(frame)`, the
//! header and the body are the ones that were signed, the typed entry fills for every known
//! label, a frame that needs a higher level reads as not understood, a frame with one changed
//! byte does not verify, and every refused frame is refused for its stated reason.

use app_identity_crypto::{hex_lower, SigningKey};
use mutation_log::{
    author_creation, author_frame, check_creation, database_id, entry_id, grant_renewing,
    grant_until, label, needs_of, read_frame, reads, refused_frames, verify_labelled, DatabaseId,
    DeviceHead, EntryId, FeatureLevel, FrameBody, FrameError, FrameHeader, Grantee, Hex32,
    LogLabel, NodeKey, Role, SignerStream, SnapshotBody, SnapshotThrough, StreamId,
    CREATION_STREAM, FIRST_LEVEL, FRAME_FORMAT, MAX_SEEN, SNAPSHOT_STREAM,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

mod refused;
mod vectors;

use refused::refused;
use vectors::Vectors;

const OWNER_SEED: [u8; 32] = [0x11; 32];
const MEMBER_SEED: [u8; 32] = [0x22; 32];
/// The text whose SHA-256 is the creation salt of the vector database.
const SALT_TEXT: &[u8] = b"unified protocol vectors: creation salt";
const OWNER_STREAM: StreamId = Hex32::from_bytes([0x44; 32]);
const MEMBER_STREAM: StreamId = Hex32::from_bytes([0x55; 32]);
const ONE_TIME_PUBLIC: Hex32 = Hex32::from_bytes([0x66; 32]);
const MANIFEST: Hex32 = Hex32::from_bytes([0x77; 32]);
const FILE_BLOB: Hex32 = Hex32::from_bytes([0x88; 32]);
/// 2027-01-15T08:00:00Z in milliseconds.
const TIME: u64 = 1_800_000_000_000;
const UNTIL: u64 = 1_900_000_000_000;
const RENEW_UNTIL: u64 = 2_000_000_000_000;
/// The length of the header before the cited ids.
const HEADER_FIXED: usize = 32 + 32 + 8 + 32 + 8 + FeatureLevel::BYTES + 2;
/// A `needs` one level above the first: what a later LastDB would write.
const LATER: FeatureLevel = FeatureLevel(FIRST_LEVEL.0 + 1);
/// A `needs` that no build reaches, so the vector reads the same on every build.
const NEVER: FeatureLevel = FeatureLevel(u16::MAX);

struct Signer {
    key: SigningKey,
    public: NodeKey,
}

impl Signer {
    fn new(seed: &[u8; 32]) -> Self {
        let key = SigningKey::from_bytes(seed);
        let public = NodeKey::from_bytes(key.verifying_key().to_bytes());
        Self { key, public }
    }

    fn json(&self, seed: &[u8; 32]) -> Value {
        json!({ "public": self.public.to_hex(), "signing_seed": hex_lower(seed) })
    }
}

/// One change to sign.
struct Change<'a> {
    name: &'a str,
    signer: &'a Signer,
    stream: StreamId,
    seq: u64,
    prev: EntryId,
    time: u64,
    /// `None`: the table value of the features of the body.
    needs: Option<FeatureLevel>,
    seen: Vec<EntryId>,
    body: FrameBody,
}

/// A sealed body for the vectors: the wrapper byte, a nonce, and bytes that stand for the
/// ciphertext and tag. The frame codec does not open it.
fn sealed(fill: u8) -> Vec<u8> {
    let mut out = vec![0x01];
    out.extend_from_slice(&[fill; 12]);
    out.extend_from_slice(&[fill ^ 0xff; 24]);
    out
}

/// The creation, two grants and a proposal. Returns the ids of the second grant and of the
/// proposal.
fn grants_and_proposal(
    vectors: &mut Vectors,
    owner: &Signer,
    member: &Signer,
) -> (EntryId, EntryId) {
    let create = vectors.sign(Change {
        name: "the creation of the database, on the creation stream at time 1",
        signer: owner,
        stream: CREATION_STREAM,
        seq: 1,
        prev: Hex32::ZERO,
        time: 1,
        needs: None,
        seen: Vec::new(),
        body: FrameBody::Create {
            salt: vectors.creation,
        },
    });
    let grant = vectors.sign(Change {
        name: "a write grant to a member, with a renew time",
        signer: owner,
        stream: OWNER_STREAM,
        seq: 1,
        prev: Hex32::ZERO,
        time: TIME,
        needs: None,
        seen: vec![create],
        body: FrameBody::Grant(grant_renewing(
            Grantee::Member(member.public),
            Role::Write,
            UNTIL,
            RENEW_UNTIL,
        )),
    });
    let public = vectors.sign(Change {
        name: "a read grant to anyone, with no renew time",
        signer: owner,
        stream: OWNER_STREAM,
        seq: 2,
        prev: grant,
        time: TIME + 1,
        needs: None,
        seen: Vec::new(),
        body: FrameBody::Grant(grant_until(Grantee::Any, Role::Read, UNTIL)),
    });
    let proposal = vectors.sign(Change {
        name: "a proposal of a member, sealed to the owner, citing its grant",
        signer: member,
        stream: MEMBER_STREAM,
        seq: 1,
        prev: Hex32::ZERO,
        time: TIME + 2,
        needs: None,
        seen: vec![grant],
        body: FrameBody::Proposal {
            one_time_public: ONE_TIME_PUBLIC,
            sealed: sealed(0xa1),
        },
    });
    (public, proposal)
}

/// An owner write, the owner's heads, a snapshot, a label this build does not know and a known
/// label that needs a newer LastDB.
fn owner_changes(
    vectors: &mut Vectors,
    owner: &Signer,
    member: &Signer,
    public: EntryId,
    proposal: EntryId,
) {
    let data = vectors.sign(Change {
        name: "an owner write that names a file blob and accepts the proposal",
        signer: owner,
        stream: OWNER_STREAM,
        seq: 3,
        prev: public,
        time: TIME + 3,
        needs: None,
        seen: vec![proposal],
        body: FrameBody::Data {
            file: Some(FILE_BLOB),
            proposal: Some(proposal),
            sealed: sealed(0xb2),
        },
    });
    let heads = vectors.sign(Change {
        name: "the owner's heads, citing a proposal it does not accept",
        signer: owner,
        stream: OWNER_STREAM,
        seq: 4,
        prev: data,
        time: TIME + 4,
        needs: None,
        seen: vec![proposal],
        body: FrameBody::Heads(vec![DeviceHead {
            stream: OWNER_STREAM,
            seq: 3,
            entry_id: data,
        }]),
    });
    let mut through = vec![
        SnapshotThrough::new(
            owner.public,
            stream(owner, OWNER_STREAM),
            4,
            heads,
            TIME + 4,
        ),
        SnapshotThrough::new(
            owner.public,
            stream(member, MEMBER_STREAM),
            1,
            proposal,
            TIME + 2,
        ),
    ];
    through.sort_by_key(|position| position.stream_id(owner.public));
    vectors.sign(Change {
        name: "a snapshot of two streams, on the snapshot stream",
        signer: owner,
        stream: SNAPSHOT_STREAM,
        seq: 1,
        prev: Hex32::ZERO,
        time: TIME + 5,
        needs: None,
        seen: Vec::new(),
        body: FrameBody::Snapshot(SnapshotBody {
            manifest_blob_id: MANIFEST,
            manifest_bytes: 4096,
            through,
        }),
    });
    let future = vectors.sign(Change {
        name: "a label this build does not know, with the needs of a later LastDB: it verifies, reads its header and has an id",
        signer: owner,
        stream: OWNER_STREAM,
        seq: 5,
        prev: heads,
        time: TIME + 6,
        needs: Some(LATER),
        seen: Vec::new(),
        body: FrameBody::NotUnderstood {
            label: "log.future".to_owned(),
            body: b"not understood yet".to_vec(),
        },
    });
    vectors.sign(Change {
        name: "a grant that needs a feature level above every build: a known label that reads as not understood",
        signer: owner,
        stream: OWNER_STREAM,
        seq: 6,
        prev: future,
        time: TIME + 7,
        needs: Some(NEVER),
        seen: Vec::new(),
        body: FrameBody::Grant(grant_until(
            Grantee::Member(member.public),
            Role::Read,
            UNTIL,
        )),
    });
}

/// The creation function gives the first vector frame, and that frame is the creation of the
/// vector database by the owner.
fn check_creation_frame(owner: &Signer, salt: Hex32, database: DatabaseId, vector: &Value) {
    let (id, frame) = author_creation(&owner.key, salt).expect("a creation is signed");
    assert!(id == database, "creation: database id");
    assert!(
        vector["frame"].as_str() == Some(hex_lower(&frame).as_str()),
        "creation: frame"
    );
    let read = read_frame(&frame).expect("a creation frame reads");
    assert!(check_creation(&read) == Ok(owner.public), "creation: owner");
}

fn main() {
    let owner = Signer::new(&OWNER_SEED);
    let member = Signer::new(&MEMBER_SEED);
    let creation = Hex32::from_bytes(Sha256::digest(SALT_TEXT).into());
    let database = database_id(&owner.public, &creation);
    let mut vectors = Vectors {
        database,
        creation,
        frames: Vec::new(),
        signed: Vec::new(),
        refused: Vec::new(),
    };
    let (public, proposal) = grants_and_proposal(&mut vectors, &owner, &member);
    owner_changes(&mut vectors, &owner, &member, public, proposal);
    check_creation_frame(&owner, creation, database, &vectors.frames[0]);
    let first_grant = vectors.signed[1].clone();
    refused(&mut vectors, &owner, &first_grant);
    let mut labels: Vec<&str> = LogLabel::ALL.into_iter().map(LogLabel::as_str).collect();
    labels.push(label::ID_DATABASE);
    let document = json!({
        "about": "Byte vectors of the unified LastDB protocol. Written by `cargo run -p mutation_log --bin protocol-vectors`; CI compares the output with this file.",
        "database": {
            "id": database.to_hex(),
            "owner": owner.public.to_hex(),
            "salt": creation.to_hex(),
            "salt_is": "SHA-256 of the text `unified protocol vectors: creation salt`",
        },
        "frames": vectors.frames,
        "keys": { "member": member.json(&MEMBER_SEED), "owner": owner.json(&OWNER_SEED) },
        "labels": labels,
        "refused": vectors.refused,
        "rules": {
            "database_id": "SHA-256(\"id.database\" || 0x00 || owner(32) || salt(32))",
            "entry_id": "SHA-256(frame)",
            "fixed_streams": "the creation stream holds only log.create and the snapshot stream only log.snapshot; any other label there is refused",
            "format": "the first byte of every frame; 0x01 is Ed25519 + SHA-256 + this layout; any other value is not understood and applied nowhere",
            "frame": "format(1) || signer(32) || signature(64) || label || 0x00 || database(32) || stream(32) || seq(8) || prev(32) || time_ms(8) || needs(2) || n(2) || n x seen(32) || body",
            "heads": "1 to 256 heads, ascending by stream and distinct",
            "max_frame_bytes": mutation_log::MAX_FRAME_BYTES,
            "max_seen": MAX_SEEN,
            "needs": "the protocol feature level the change needs, u16 big-endian, the highest level of the features it uses in the one table of the contract; a reader below it keeps the frame and reads it as a label it does not know",
            "seen": "ascending and distinct entry ids",
            "signature": "strict Ed25519 by signer over format || every byte of the frame after the signature",
        },
        "streams": {
            "creation": CREATION_STREAM.to_hex(),
            "snapshot": SNAPSHOT_STREAM.to_hex(),
        },
    });
    let text = serde_json::to_string_pretty(&document).expect("a JSON value encodes");
    println!("{text}");
}

fn stream(signer: &Signer, stream: StreamId) -> SignerStream {
    SignerStream {
        signer: signer.public,
        stream,
    }
}
