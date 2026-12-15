//! The frames every reader refuses, in the Wycheproof style.

use super::*;

/// The header bytes of a frame, written by hand so a refused frame can break a rule no author
/// function breaks.
struct RawHeader<'a> {
    database: DatabaseId,
    stream: StreamId,
    seq: u64,
    prev: EntryId,
    time: u64,
    needs: FeatureLevel,
    seen: &'a [EntryId],
}

impl RawHeader<'_> {
    fn bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(self.database.as_bytes());
        out.extend_from_slice(self.stream.as_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(self.prev.as_bytes());
        out.extend_from_slice(&self.time.to_be_bytes());
        out.extend_from_slice(&self.needs.to_bytes());
        out.extend_from_slice(
            &u16::try_from(self.seen.len())
                .expect("few ids")
                .to_be_bytes(),
        );
        for id in self.seen {
            out.extend_from_slice(id.as_bytes());
        }
        out
    }
}

/// The frames every reader refuses: each breaks one rule of the layout, the signature or a
/// closed table.
pub(crate) fn refused(vectors: &mut Vectors, owner: &Signer, first_grant: &[u8]) {
    refused_signature(vectors, first_grant);
    let make = Refusals::new(vectors.database, owner);
    refused_header(vectors, &make);
    refused_body(vectors, &make);
}

/// What the refusal vectors build their frames from.
struct Refusals<'a> {
    database: DatabaseId,
    owner: &'a Signer,
    grant_body: Vec<u8>,
}

impl<'a> Refusals<'a> {
    fn new(database: DatabaseId, owner: &'a Signer) -> Self {
        let mut grant_body = owner.public.as_bytes().to_vec();
        grant_body.push(0);
        grant_body.extend_from_slice(&UNTIL.to_be_bytes());
        grant_body.extend_from_slice(&0u64.to_be_bytes());
        Self {
            database,
            owner,
            grant_body,
        }
    }

    /// The header bytes of a first entry on `stream` that cites `seen`.
    fn raw(&self, stream: StreamId, seen: &[EntryId]) -> Vec<u8> {
        RawHeader {
            database: self.database,
            stream,
            seq: 1,
            prev: Hex32::ZERO,
            time: TIME,
            needs: FIRST_LEVEL,
            seen,
        }
        .bytes()
    }

    /// The frame of `label` over the header of a first entry on `stream` and `body`.
    fn frame(&self, label: &str, stream: StreamId, seen: &[EntryId], body: &[u8]) -> Vec<u8> {
        let mut bytes = self.raw(stream, seen);
        bytes.extend_from_slice(body);
        self.signed(label, &bytes)
    }

    /// The frame of `label` over `bytes`, signed by hand: `sign_labelled` refuses a label that
    /// is not one, and a refused vector needs that frame too.
    fn signed(&self, label: &str, bytes: &[u8]) -> Vec<u8> {
        let mut message = vec![FRAME_FORMAT];
        message.extend_from_slice(label.as_bytes());
        message.push(0);
        message.extend_from_slice(bytes);
        let signature = app_identity_crypto::sign(&self.owner.key, &message);
        let mut frame = vec![FRAME_FORMAT];
        frame.extend_from_slice(&self.owner.key.verifying_key().to_bytes());
        frame.extend_from_slice(&signature);
        frame.extend_from_slice(&message[1..]);
        frame
    }
}

/// Refusals of the format byte, the signature and the signer.
fn refused_signature(vectors: &mut Vectors, first_grant: &[u8]) {
    vectors.refuse(
        "a frame of format 0x02: not understood, applied nowhere",
        "unknown_format",
        &refused_frames::with_format(first_grant, 0x02),
    );
    vectors.refuse(
        "a frame of format 0x00",
        "unknown_format",
        &refused_frames::with_format(first_grant, 0x00),
    );
    vectors.refuse(
        "one bit of the signature changed",
        "bad_signature",
        &refused_frames::with_changed_signature(first_grant),
    );
    vectors.refuse(
        "a signature nobody made",
        "bad_signature",
        &refused_frames::with_made_up_signature(first_grant, 0x5a),
    );
    let mut cut = first_grant.to_vec();
    cut.truncate(1 + 32 + 64 + 2);
    vectors.refuse(
        "a frame cut inside its label: the signature no longer verifies",
        "bad_signature",
        &cut,
    );
    vectors.refuse("the format byte only", "short", &[FRAME_FORMAT]);
    let mut zero_signer = first_grant.to_vec();
    if let Some(signer) = zero_signer.get_mut(1..33) {
        signer.fill(0);
    }
    vectors.refuse(
        "a signer of 32 zero bytes, a small-order point",
        "weak_signer",
        &zero_signer,
    );
}

/// Refusals of the label, the header and the closed table of the fixed streams.
fn refused_header(vectors: &mut Vectors, make: &Refusals<'_>) {
    let grant = make.grant_body.as_slice();
    vectors.refuse(
        "a label with a capital letter",
        "bad_label",
        &make.frame("log.Grant", OWNER_STREAM, &[], grant),
    );
    vectors.refuse(
        "a header that stops inside the cited ids",
        "malformed",
        &make.signed(label::LOG_GRANT, &{
            let two = [Hex32::from_bytes([0x01; 32]), Hex32::from_bytes([0x02; 32])];
            let mut header = make.raw(OWNER_STREAM, &two);
            header.truncate(HEADER_FIXED + 10);
            header
        }),
    );
    let mut seen: Vec<EntryId> = (0..=MAX_SEEN)
        .map(|at| Hex32::from_bytes([u8::try_from(at).expect("few ids"); 32]))
        .collect();
    vectors.refuse(
        "65 cited ids, one more than a frame may cite",
        "malformed",
        &make.frame(label::LOG_GRANT, OWNER_STREAM, &seen, grant),
    );
    seen.truncate(2);
    seen.reverse();
    vectors.refuse(
        "cited ids not ascending",
        "malformed",
        &make.frame(label::LOG_GRANT, OWNER_STREAM, &seen, grant),
    );
    vectors.refuse(
        "a cited id twice",
        "malformed",
        &make.frame(label::LOG_GRANT, OWNER_STREAM, &[seen[0], seen[0]], grant),
    );
    vectors.refuse(
        "a grant on the creation stream, which holds only log.create",
        "malformed",
        &make.frame(label::LOG_GRANT, CREATION_STREAM, &[], grant),
    );
    vectors.refuse(
        "a label this build does not know on the snapshot stream, which holds only log.snapshot",
        "malformed",
        &make.frame("log.future", SNAPSHOT_STREAM, &[], b"later"),
    );
}

/// Refusals of a body of a known label.
fn refused_body(vectors: &mut Vectors, make: &Refusals<'_>) {
    let mut no_role = make.grant_body.clone();
    no_role[32] = 3;
    vectors.refuse(
        "a grant with a role byte that is no role",
        "malformed",
        &make.frame(label::LOG_GRANT, OWNER_STREAM, &[], &no_role),
    );
    let mut trailing = make.grant_body.clone();
    trailing.push(0);
    vectors.refuse(
        "a grant with a byte after its body",
        "malformed",
        &make.frame(label::LOG_GRANT, OWNER_STREAM, &[], &trailing),
    );
    vectors.refuse(
        "a data change with a flag bit that has no meaning",
        "malformed",
        &make.frame(label::LOG_DATA, OWNER_STREAM, &[], &[0x04]),
    );
    let heads = |streams: &[u8]| {
        let mut out = u16::try_from(streams.len())
            .expect("few heads")
            .to_be_bytes()
            .to_vec();
        for stream in streams {
            out.extend_from_slice(&[*stream; 32]);
            out.extend_from_slice(&1u64.to_be_bytes());
            out.extend_from_slice(&[0x99; 32]);
        }
        out
    };
    vectors.refuse(
        "heads not ascending by stream",
        "malformed",
        &make.frame(label::LOG_HEADS, OWNER_STREAM, &[], &heads(&[0x45, 0x44])),
    );
    vectors.refuse(
        "two heads of one stream",
        "malformed",
        &make.frame(label::LOG_HEADS, OWNER_STREAM, &[], &heads(&[0x44, 0x44])),
    );
    vectors.refuse(
        "heads with no head",
        "malformed",
        &make.frame(label::LOG_HEADS, OWNER_STREAM, &[], &heads(&[])),
    );
}
