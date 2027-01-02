//! Direct Sync open with an explicit read origin, as `lastdb_wasm` `open_direct` does.
//! Create a database, publish it, restore a second home, and read the record.

use std::path::Path;

use lastdb_ffi::{restore_from_recovery_phrase_direct_r2, DirectR2DevConfig, Node};

use super::{drain, safe, write_post, POST_KEY, SETUP};

pub(super) fn create_and_restore(root: &Path, relay: &str) -> Result<(), String> {
    let writer = open(root.join("direct-writer").as_path(), relay)?;
    let phrase = writer
        .recovery_phrase()
        .map_err(|error| safe(&error.to_string()))?;
    let family = writer
        .create_database("Direct", SETUP)
        .map_err(|error| safe(&error.to_string()))?;
    write_post(&writer, &family.id)?;
    drain(&writer)?;
    drop(writer);
    let restored = root.join("direct-restored");
    restore_from_recovery_phrase_direct_r2(phrase, &restored.display().to_string(), origin(relay))
        .map_err(|error| safe(&error.to_string()))?;
    let reader = open(&restored, relay)?;
    let post = reader
        .get_record(&family.id, "social/Post", POST_KEY, None)
        .map_err(|error| safe(&error.to_string()))?
        .ok_or("the Direct Sync restore did not keep the post")?;
    if !post.record_json.contains("hello from the phone") {
        return Err("the Direct Sync restore lost the post body".into());
    }
    Ok(())
}

fn open(home: &Path, relay: &str) -> Result<std::sync::Arc<Node>, String> {
    Node::open_direct_r2(
        home.display().to_string(),
        Some(relay.to_owned()),
        origin(relay),
    )
    .map_err(|error| safe(&error.to_string()))
}

fn origin(relay: &str) -> DirectR2DevConfig {
    DirectR2DevConfig {
        read_origin: relay.to_owned(),
    }
}
