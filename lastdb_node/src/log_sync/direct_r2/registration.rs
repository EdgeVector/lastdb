//! A device announces only its own writer. The service owns the directory.

use std::io::{ErrorKind, Read};
use std::path::Path;

use app_identity_crypto::{hex_lower, SigningKey};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use relay_protocol::r2_sync::{
    directory::{stream_tag, AnnouncementKind},
    seal_object, sign_metadata, ObjectKey, RegisteredStream, StreamRegistry,
};

use super::{lookup, persist_new, DirectWriter, NavigationCache, OwnerProgress};

pub(super) fn check_directory(
    navigation: &NavigationCache,
    progress: &OwnerProgress,
    writer: Option<&RegisteredStream>,
) -> Result<(), String> {
    let nav = navigation.current().ok_or("missing direct R2 roster")?;
    if !navigation.uses_directory()
        || nav.latest.is_none()
        || writer.is_some_and(|writer| !nav.roster.streams.contains(writer))
        || progress
            .streams
            .keys()
            .any(|stream| !nav.roster.streams.iter().any(|row| row.stream == *stream))
    {
        return Err("direct R2 registration disagrees with the local baseline".into());
    }
    Ok(())
}

pub(super) struct Registration<'a> {
    pub database: &'a str,
    pub write: &'a DirectWriter,
    pub signer: &'a SigningKey,
    pub key: &'a [u8; 32],
    pub progress: &'a OwnerProgress,
}

impl Registration<'_> {
    pub(super) async fn announce(
        &self,
        journal: &Path,
        writer: &RegisteredStream,
        roster: &StreamRegistry,
    ) -> Result<(), String> {
        let path = ObjectKey::streams(self.write.owner_locator(), self.database)?;
        let proof = StreamRegistry {
            creation_id: self.progress.creation_id.clone(),
            generation: self.progress.generation.clone(),
            revision: 1,
            streams: vec![writer.clone()],
        };
        proof.validate()?;
        let existing = roster
            .streams
            .iter()
            .find(|row| row.stream == writer.stream);
        if existing.is_some_and(|row| row != writer) {
            return Err("conflicting direct R2 writer registration".into());
        }
        let sealed = match load(journal)? {
            Some(bytes) => {
                let owner = self.signer.verifying_key();
                if lookup::is_directory(&bytes)
                    || lookup::roster(&bytes, &path, self.key, &owner)? != proof
                {
                    return Err("direct R2 registration journal names another writer".into());
                }
                bytes
            }
            None if existing.is_some() => {
                return Err("the restored direct R2 writer stream is already in use".into());
            }
            None => {
                let signed = sign_metadata(&path, self.signer, &proof)
                    .map_err(|_| "cannot sign direct R2 registration")?;
                let bytes = seal_object(&path, self.key, &signed, rand::random())
                    .map_err(|_| "cannot seal direct R2 registration")?;
                let id = hex_lower(&rand::random::<[u8; 32]>());
                if !persist_new(journal, &id, &STANDARD.encode(&bytes))? {
                    return Err("direct R2 registration appeared concurrently".into());
                }
                bytes
            }
        };
        // A lost reply and a fresh request follow the same idempotent path.
        // Readback of the resulting directory is mandatory before serving.
        let kind = AnnouncementKind::Register {
            stream_tag: stream_tag(&writer.stream)?,
        };
        self.write.announce(self.database, kind, &sealed).await?;
        Ok(())
    }
}

fn load(journal: &Path) -> Result<Option<Vec<u8>>, String> {
    const MAX_BYTES: u64 = 64 * 1024;
    let file = match std::fs::File::open(journal) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("cannot open direct R2 registration".into()),
    };
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read direct R2 registration")?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("oversized direct R2 registration".into());
    }
    let encoded = serde_json::from_slice::<String>(&bytes)
        .map_err(|_| "invalid direct R2 registration journal")?;
    STANDARD
        .decode(encoded)
        .map(Some)
        .map_err(|_| "invalid direct R2 registration bytes".into())
}
