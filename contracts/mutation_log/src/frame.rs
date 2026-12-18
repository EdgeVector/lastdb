//! A signed change of the unified protocol: one frame of exact bytes.
//!
//! ```text
//! frame = format(1) ‖ signer(32) ‖ signature(64) ‖ label ‖ 0x00 ‖
//!         database(32) ‖ stream(32) ‖ seq(8) ‖ prev(32) ‖ time_ms(8) ‖
//!         needs(2) ‖ n(2) ‖ n × seen(32) ‖ body
//! ```
//!
//! Integers are big-endian. `format` is [`crate::FRAME_FORMAT`] (`0x01`: Ed25519, SHA-256 and
//! this layout). `stream` is the device stream of the signer; the creation stream is
//! [`CREATION_STREAM`] and the shared snapshot stream is [`SNAPSHOT_STREAM`]. `prev` is the
//! entry id of `seq − 1` and zero at `seq` 1. `time_ms` is the order value in milliseconds.
//! `needs` is the protocol feature level the change needs ([`crate::FeatureLevel`], from the one
//! table [`crate::FEATURES`]). `seen` holds the cited entry ids, ascending and distinct, at most
//! [`MAX_SEEN`]. The signer is not repeated in the signed fields because the frame carries it.
//! Writers sign at most [`crate::MAX_AUTHORED_FRAME_BYTES`]. Readers accept historical
//! frames through [`crate::MAX_FRAME_BYTES`].
//!
//! The two fixed streams are closed: the creation stream holds only `log.create` and the
//! snapshot stream only `log.snapshot` ([`FIXED_STREAMS`]), and only the owner signs on them. A
//! frame of any other label on a fixed stream, known or not, is refused, so a later label can
//! never be added there.
//!
//! [`read_frame`] verifies the signature over the bytes as received and never rebuilds them
//! from parsed fields. The entry id is `SHA-256(frame)`. A label this build does not know reads
//! as [`FrameBody::NotUnderstood`]: the signer, the verified signature, the database, the
//! stream, `seq`, `prev`, `time_ms`, `needs`, the cited ids and the entry id are all known, so a
//! node can check the chain link, keep the bytes and pause. A frame whose `needs` is above this
//! build's level reads the same way, whatever its label: its body is not read.
//!
//! The node, the relay segment and the reference relay store and send frames. The typed entry
//! they work with is [`crate::SignedEntry`], which keeps the bytes of its frame.

use app_identity_crypto::SigningKey;

use crate::frame_body::FrameBody;
use crate::ids::{DatabaseId, EntryId, Hex32, NodeKey, StreamId};
use crate::labels::label;
use crate::unified::{entry_id, sign_labelled, verify_labelled, FrameError};
use crate::versions::{needs_of, reads, FeatureLevel};

/// The stream that holds only the creation of a database: 32 zero bytes.
pub const CREATION_STREAM: StreamId = Hex32::ZERO;

/// The stream that holds the snapshot entries of a database: 31 zero bytes and `0x01`.
pub const SNAPSHOT_STREAM: StreamId = Hex32::from_bytes([
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
]);

/// The most entry ids one frame cites, read and written.
pub const MAX_SEEN: usize = 64;

/// The fixed streams and the one label each holds. A frame of another label on one of them is
/// refused, read or written.
pub const FIXED_STREAMS: [(StreamId, &str); 2] = [
    (CREATION_STREAM, label::LOG_CREATE),
    (SNAPSHOT_STREAM, label::LOG_SNAPSHOT),
];

/// True when a frame of `label` may stand on `stream`: any label on a device stream, and on a
/// fixed stream only its one label.
#[must_use]
pub fn label_allowed_on(stream: &StreamId, label: &str) -> bool {
    FIXED_STREAMS
        .iter()
        .find(|(fixed, _)| fixed == stream)
        .is_none_or(|(_, only)| *only == label)
}

/// The header every signed change carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    /// The Ed25519 public key that signed the frame.
    pub signer: NodeKey,
    /// The database the change belongs to.
    pub database: DatabaseId,
    /// The stream of the signer that the change is on.
    pub stream: StreamId,
    /// The gapless sequence number within the stream, from 1.
    pub seq: u64,
    /// The entry id of `seq − 1` in the stream, zero at `seq` 1.
    pub prev: EntryId,
    /// The order value: a time in milliseconds.
    pub time_ms: u64,
    /// The protocol feature level the change needs.
    pub needs: FeatureLevel,
    /// The cited entry ids. Ascending and distinct in a frame, at most [`MAX_SEEN`].
    pub seen: Vec<EntryId>,
}

/// A frame that verified, read into its parts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    /// The entry id: `SHA-256(frame)`.
    pub id: EntryId,
    /// The header.
    pub header: FrameHeader,
    /// The raw signature, as received.
    pub signature: [u8; 64],
    /// The body of the label, or the bytes of a label this build does not know.
    pub body: FrameBody,
}

/// Reads fixed-size fields from the front of a byte slice.
pub(crate) struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) const fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    pub(crate) fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.rest.split_first_chunk::<N>()?;
        self.rest = rest;
        Some(*head)
    }

    pub(crate) fn hex32(&mut self) -> Option<Hex32> {
        self.take::<32>().map(Hex32::from_bytes)
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        self.take::<8>().map(u64::from_be_bytes)
    }

    pub(crate) fn u16(&mut self) -> Option<u16> {
        self.take::<2>().map(u16::from_be_bytes)
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|byte| byte[0])
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    pub(crate) fn rest(self) -> &'a [u8] {
        self.rest
    }
}

fn read_header(signer: NodeKey, reader: &mut Reader<'_>) -> Option<FrameHeader> {
    let database = reader.hex32()?;
    let stream = reader.hex32()?;
    let seq = reader.u64()?;
    let prev = reader.hex32()?;
    let time_ms = reader.u64()?;
    let needs = reader.take().map(FeatureLevel::from_bytes)?;
    let count = reader.u16()?;
    if usize::from(count) > MAX_SEEN {
        return None;
    }
    let mut seen = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        seen.push(reader.hex32()?);
    }
    Some(FrameHeader {
        signer,
        database,
        stream,
        seq,
        prev,
        time_ms,
        needs,
        seen,
    })
}

fn ascending(ids: &[EntryId]) -> bool {
    ids.windows(2).all(|pair| pair[0] < pair[1])
}

/// Verify a frame over its bytes as received and read it.
///
/// A label this build does not know is not an error: the frame reads as
/// [`FrameBody::NotUnderstood`] with its header and its entry id. So does a frame of any label
/// whose `needs` is above this build's level ([`crate::THIS_LEVEL`]): its body is kept and not
/// read.
///
/// # Errors
///
/// [`FrameError::UnknownFormat`] for a frame of another format. A [`FrameError`] when the
/// signature does not verify, the header is not complete or cites more than [`MAX_SEEN`] ids,
/// the cited ids are not ascending and distinct, the label may not stand on a fixed stream, or
/// the body of a known label does not have its layout.
pub fn read_frame(bytes: &[u8]) -> Result<Frame, FrameError> {
    let labelled = verify_labelled(bytes)?;
    let malformed = |what: &'static str| FrameError::Malformed {
        label: labelled.label.to_owned(),
        what,
    };
    let mut reader = Reader::new(labelled.bytes);
    let header = read_header(labelled.signer, &mut reader)
        .ok_or_else(|| malformed("the header is not complete or cites too many entries"))?;
    if !label_allowed_on(&header.stream, labelled.label) {
        return Err(malformed("the label may not stand on this fixed stream"));
    }
    if !ascending(&header.seen) {
        return Err(malformed(
            "the cited entry ids are not ascending and distinct",
        ));
    }
    let body = if reads(header.needs) {
        FrameBody::decode(labelled.label, labelled.signer, reader.rest()).map_err(malformed)?
    } else {
        FrameBody::NotUnderstood {
            label: labelled.label.to_owned(),
            body: reader.rest().to_vec(),
        }
    };
    Ok(Frame {
        id: entry_id(bytes),
        header,
        signature: *labelled.signature,
        body,
    })
}

/// Sign one change and return its frame. The cited ids are written ascending.
///
/// # Errors
///
/// [`FrameError::SignerMismatch`] when `signing_key` is not the signer of `header`,
/// [`FrameError::TooLong`] above [`crate::MAX_AUTHORED_FRAME_BYTES`], and [`FrameError::Malformed`] when
/// the cited ids repeat, there are more than [`MAX_SEEN`] of them, the label may not stand on a
/// fixed stream, `needs` is below what the body uses, or the body cannot be written in the
/// layout of its label.
pub fn author_frame(
    signing_key: &SigningKey,
    header: &FrameHeader,
    body: &FrameBody,
) -> Result<Vec<u8>, FrameError> {
    if *header.signer.as_bytes() != signing_key.verifying_key().to_bytes() {
        return Err(FrameError::SignerMismatch);
    }
    let label = body.label();
    let malformed = |what: &'static str| FrameError::Malformed {
        label: label.to_owned(),
        what,
    };
    if !label_allowed_on(&header.stream, label) {
        return Err(malformed("the label may not stand on this fixed stream"));
    }
    if header.needs < needs_of(&body.features()) {
        return Err(malformed(
            "needs is below the level of a feature the body uses",
        ));
    }
    let mut seen = header.seen.clone();
    seen.sort();
    if !ascending(&seen) {
        return Err(malformed("a cited entry id repeats"));
    }
    if seen.len() > MAX_SEEN {
        return Err(malformed("too many cited entry ids"));
    }
    let count = u16::try_from(seen.len()).map_err(|_| malformed("too many cited entry ids"))?;
    let mut bytes = Vec::with_capacity(116 + seen.len() * 32 + 64);
    bytes.extend_from_slice(header.database.as_bytes());
    bytes.extend_from_slice(header.stream.as_bytes());
    bytes.extend_from_slice(&header.seq.to_be_bytes());
    bytes.extend_from_slice(header.prev.as_bytes());
    bytes.extend_from_slice(&header.time_ms.to_be_bytes());
    bytes.extend_from_slice(&header.needs.to_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    for id in &seen {
        bytes.extend_from_slice(id.as_bytes());
    }
    body.encode(header.signer, &mut bytes).map_err(malformed)?;
    sign_labelled(signing_key, label, &bytes)
}
