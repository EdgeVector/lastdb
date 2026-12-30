//! Leave the enrollment of a device stream that this home no longer writes.

use std::path::Path;

use cloud_log_storage::RegisteredStream;

use super::{paths, OwnerProgress};
use crate::host::databases::{Database, KeySource};
use crate::host::Host;
use crate::log_sync::personal::direct_turn::position_after;

fn exists(path: &Path) -> Result<bool, String> {
    path.try_exists()
        .map_err(|_| "cannot look at a direct R2 journal".into())
}

/// Whether the enrollment of `database` can move to another stream now.
///
/// # Errors
/// Refuses while the first enrollment of an owned database is under way. It names the present
/// stream in more than one place, and it ends in a few turns.
pub(in crate::log_sync) fn check(host: &Host, database: &Database) -> Result<(), String> {
    let (home, id, personal) = (&host.home, &database.id, host.owned.default_id());
    let journals = paths::journals(home, id, personal);
    if exists(&journals.metadata_journal)? {
        return Err(format!("database {id} has a pending metadata upload"));
    }
    if matches!(database.keys, KeySource::Link { .. }) || exists(&paths::ready(home, id, personal))?
    {
        return Ok(());
    }
    if exists(&paths::genesis(home, id, personal))?
        || exists(&paths::registration(home, id, personal))?
        || exists(&journals.bundle_journal)?
    {
        return Err(format!("the enrollment of database {id} is not complete"));
    }
    Ok(())
}

/// Forget the enrollment as the writer of the stream `from`, and read `from` from here on as the
/// stream of another device. The next turn announces the present stream, as a restored device
/// does. The same call again changes nothing.
pub(in crate::log_sync) async fn enroll_again(
    host: &Host,
    database: &Database,
    from: &str,
) -> Result<(), String> {
    let (home, id, personal) = (&host.home, &database.id, host.owned.default_id());
    let journals = paths::journals(home, id, personal);
    if exists(&journals.cursor_file)? {
        let mut progress = OwnerProgress::load(&journals.cursor_file)?;
        if !progress.streams.contains_key(from) {
            let signer = app_identity_crypto::hex_lower(&host.keypair.public_key_bytes());
            let stream = RegisteredStream {
                signer,
                stream: from.to_owned(),
                first_mutation_seq: 1,
            };
            let name = format!("{}:{from}", stream.signer);
            let head = database
                .store
                .mutation_manager()
                .replay_stream_heads(std::slice::from_ref(&name))
                .await
                .map_err(|error| format!("a stream head could not be read: {error}"))?
                .pop()
                .flatten();
            let cursor = position_after(&stream, head.as_ref())?;
            progress.streams.insert(from.to_owned(), cursor);
            progress.persist(&journals.cursor_file)?;
        }
    }
    for path in [
        paths::ready(home, id, personal),
        paths::genesis(home, id, personal),
        paths::registration(home, id, personal),
        journals.bundle_journal,
    ] {
        crate::profile::private_fs::remove_private(&path)
            .map_err(|error| format!("an old direct R2 journal cannot be removed: {error}"))?;
    }
    Ok(())
}
