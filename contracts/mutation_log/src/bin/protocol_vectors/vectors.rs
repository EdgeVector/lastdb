//! The vectors file as the program builds it, and the name of each refusal.

use super::*;

pub(crate) struct Vectors {
    pub(crate) database: DatabaseId,
    pub(crate) creation: Hex32,
    pub(crate) frames: Vec<Value>,
    pub(crate) signed: Vec<Vec<u8>>,
    pub(crate) refused: Vec<Value>,
}

impl Vectors {
    /// Sign `change`, read the frame back, check it, record it, and return its entry id.
    pub(crate) fn sign(&mut self, change: Change<'_>) -> EntryId {
        let mut header = FrameHeader {
            signer: change.signer.public,
            database: self.database,
            stream: change.stream,
            seq: change.seq,
            prev: change.prev,
            time_ms: change.time,
            needs: change
                .needs
                .unwrap_or_else(|| needs_of(&change.body.features())),
            seen: change.seen,
        };
        let frame = author_frame(&change.signer.key, &header, &change.body)
            .expect("a vector frame is signed");
        header.seen.sort();
        let read = read_frame(&frame).expect("a vector frame verifies and reads");
        assert!(read.id == entry_id(&frame), "{}: entry id", change.name);
        assert!(read.header == header, "{}: header", change.name);
        // A frame that needs a higher level than this build's reads as not understood, whatever
        // its label: its body is the bytes after the header.
        let understood = change.body.understood() && reads(header.needs);
        if reads(header.needs) {
            assert!(read.body == change.body, "{}: body", change.name);
        } else {
            assert!(
                matches!(&read.body, FrameBody::NotUnderstood { label, .. } if label == change.body.label()),
                "{}: a frame that needs a higher level reads as not understood",
                change.name
            );
        }
        assert!(
            mutation_log::SignedEntry::from_frame(&frame)
                .is_ok_and(|entry| entry.understood() == understood),
            "{}: typed entry",
            change.name
        );
        let mut changed = frame.clone();
        if let Some(last) = changed.last_mut() {
            *last ^= 1;
        }
        assert!(read_frame(&changed).is_err(), "{}: changed", change.name);
        let labelled = verify_labelled(&frame).expect("a vector frame verifies");
        let body = labelled
            .bytes
            .get(HEADER_FIXED + 32 * header.seen.len()..)
            .expect("a vector frame holds its header");
        self.frames.push(json!({
            "name": change.name,
            "label": labelled.label,
            "signer": header.signer.to_hex(),
            "database": header.database.to_hex(),
            "stream": header.stream.to_hex(),
            "seq": header.seq,
            "prev": header.prev.to_hex(),
            "time_ms": header.time_ms,
            "needs": header.needs.0,
            "seen": header.seen.iter().map(Hex32::to_hex).collect::<Vec<_>>(),
            "body": hex_lower(body),
            "frame": hex_lower(&frame),
            "entry_id": read.id.to_hex(),
        }));
        self.signed.push(frame);
        read.id
    }

    /// Record `frame` as one every reader refuses, after checking that `read_frame` refuses it
    /// with `code`.
    pub(crate) fn refuse(&mut self, name: &str, code: &str, frame: &[u8]) {
        let got = read_frame(frame)
            .map(|_| ())
            .map_err(|error| error_code(&error));
        assert!(got == Err(code), "{name}: refused as {code}, got {got:?}");
        self.refused.push(json!({
            "name": name,
            "result": "invalid",
            "error": code,
            "frame": hex_lower(frame),
        }));
    }
}

/// The stable name of a refusal, as the vectors write it.
fn error_code(error: &FrameError) -> &'static str {
    match error {
        FrameError::UnknownFormat(_) => "unknown_format",
        FrameError::TooLong => "too_long",
        FrameError::Short => "short",
        FrameError::BadSigner => "bad_signer",
        FrameError::WeakSigner => "weak_signer",
        FrameError::BadSignature => "bad_signature",
        FrameError::BadLabel => "bad_label",
        FrameError::SignerMismatch => "signer_mismatch",
        FrameError::Malformed { .. } => "malformed",
    }
}
