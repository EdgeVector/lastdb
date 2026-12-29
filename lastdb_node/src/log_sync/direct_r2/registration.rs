//! A device announces only its own writer. The service owns the directory.

use std::path::Path;

use app_identity_crypto::{hex_lower, SigningKey};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cloud_log_storage::{
    directory::{stream_tag, AnnouncementKind},
    RegisteredStream, StreamRegistry,
};

use super::{facts, lookup, paths, persist_new, DirectWriter, NavigationCache, OwnerProgress};

pub(super) fn check_directory(
    navigation: &NavigationCache,
    progress: &OwnerProgress,
    writer: Option<&RegisteredStream>,
) -> Result<(), String> {
    let nav = navigation.current().ok_or("missing direct R2 roster")?;
    if !navigation.uses_directory()
        || (nav.latest.is_none() && !navigation.may_open())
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

pub(in crate::log_sync) struct Registration<'a> {
    pub database: &'a str,
    pub write: &'a DirectWriter,
    pub signer: &'a SigningKey,
    pub key: &'a [u8; 32],
    pub progress: &'a OwnerProgress,
}

impl Registration<'_> {
    pub(in crate::log_sync) async fn publish(
        &self,
        journal: &Path,
        writer: &RegisteredStream,
        roster: &StreamRegistry,
    ) -> Result<(), String> {
        let locator = self.write.owner_locator();
        let existing = roster
            .streams
            .iter()
            .find(|row| row.stream == writer.stream);
        if existing.is_some_and(|row| row != writer) {
            return Err("conflicting direct R2 writer registration".into());
        }
        let prefix = self.write.prefix();
        let sealed = match load(journal)? {
            Some(bytes) => {
                let path = paths::streams_key(locator, self.database, prefix)?;
                let owner = self.signer.verifying_key();
                let proof = lookup::registration(&bytes, &path, self.key, &owner)?;
                if proof.creation_id != self.progress.creation_id
                    || proof.generation != self.progress.generation
                    || &proof.writer != writer
                {
                    return Err("direct R2 registration journal names another writer".into());
                }
                bytes
            }
            None if existing.is_some() => {
                return Err("the restored direct R2 writer stream is already in use".into());
            }
            None => {
                let bytes = facts::seal_registration_at(
                    self.signer,
                    self.key,
                    &facts::RegistrationScope {
                        locator,
                        database: self.database,
                        prefix,
                        creation: &self.progress.creation_id,
                        generation: &self.progress.generation,
                    },
                    writer,
                )?;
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
        self.write
            .publish_fact(self.database, kind, &sealed)
            .await?;
        Ok(())
    }
}

fn load(journal: &Path) -> Result<Option<Vec<u8>>, String> {
    let Some(bytes) = crate::offline_home::read_private_named(
        journal,
        64 * 1024,
        "cannot verify direct R2 registration",
        "oversized direct R2 registration",
    )?
    else {
        return Ok(None);
    };
    let encoded = serde_json::from_slice::<String>(&bytes)
        .map_err(|_| "invalid direct R2 registration journal")?;
    STANDARD
        .decode(encoded)
        .map(Some)
        .map_err(|_| "invalid direct R2 registration bytes".into())
}
