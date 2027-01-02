//! Create a node, two databases of the phone sample setup, a photo and a post, and restore
//! a second device from the recovery phrase. Every call goes through
//! `lastdb_ffi`. The phrase is checked and never printed. This program does
//! not sleep.

mod device;
mod direct;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use device::{hex_id, offline_device, stored_device};
use lastdb_ffi::{restore_from_recovery_phrase, AttachedBytes, Node, RecordWrite};

const PHOTO_HASH: &str = "3b2f8b8022c71a82ee5a376fe6389489dfc35c669a5d6d1872ae05d0447dab14";
const POST_KEY: &str = "post-1";
const TURNS: u32 = 40;
const SETUP: &[u8] = include_bytes!("../../../fixtures/phone-setup-v1.json");
const RESERVED_SETUP: &[u8] =
    br#"[{"app_id":"lastdb:core:pairing","schema":{"name":"lastdb:core:pairing/Item"}}]"#;

fn main() -> ExitCode {
    let started = std::thread::Builder::new()
        .name("social-proof".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(prove);
    let result = match started {
        Ok(handle) => handle.join(),
        Err(error) => {
            eprintln!("social_proof: {error}");
            return ExitCode::from(1);
        }
    };
    match result {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            eprintln!("social_proof: {}", safe(&error));
            ExitCode::from(1)
        }
        Err(_) => {
            eprintln!("social_proof: the proof thread stopped");
            ExitCode::from(1)
        }
    }
}

struct Homes {
    root: PathBuf,
    relay: String,
}

fn prove() -> Result<(), String> {
    let homes = prepare()?;
    offline_device(&homes.root)?;
    let original = vec![0x11u8; 100];
    let thumbnail = vec![0xABu8; 32];
    let writer_home = homes.root.join("writer");
    let writer = Node::open(writer_home.display().to_string(), Some(homes.relay.clone()))
        .map_err(|error| safe(&error.to_string()))?;
    let phrase = writer
        .recovery_phrase()
        .map_err(|error| safe(&error.to_string()))?;
    phrase_ok(&phrase)?;
    let again = writer
        .recovery_phrase()
        .map_err(|error| safe(&error.to_string()))?;
    if again != phrase {
        return Err("the recovery phrase changed before confirmation".into());
    }
    let family = writer
        .create_database("Family", SETUP)
        .map_err(|error| safe(&error.to_string()))?;
    let friends = writer
        .create_database("Friends", SETUP)
        .map_err(|error| safe(&error.to_string()))?;
    if writer.create_database("Other", RESERVED_SETUP).is_ok() {
        return Err("a reserved namespace was declared".into());
    }
    expect_named(&writer, &family.id, "Family")?;
    expect_named(&writer, &friends.id, "Friends")?;
    write_photo(&writer, &family.id, &original, &thumbnail)?;
    write_post(&writer, &family.id)?;
    refuse_other_schema(&writer, &family.id)?;
    refuse_closed_namespaces(&writer, &family.id)?;
    refuse_large_thumbnail(&writer, &family.id, &original)?;
    drain(&writer)?;
    let device_a = writer
        .device_id()
        .map_err(|error| safe(&error.to_string()))?;
    stored_device(&writer_home, &device_a)?;
    let restored = homes.root.join("restored");
    let ids = [family.id.clone(), friends.id.clone()];
    restore_from_recovery_phrase(phrase, &restored.display().to_string(), &homes.relay, &ids)
        .map_err(|error| safe(&error.to_string()))?;
    let reader = Node::open(restored.display().to_string(), Some(homes.relay.clone()))
        .map_err(|error| safe(&error.to_string()))?;
    check_restored(
        &reader,
        &device_a,
        &family.id,
        &friends.id,
        &original,
        &thumbnail,
    )?;
    let restored_id = reader
        .device_id()
        .map_err(|error| safe(&error.to_string()))?;
    stored_device(&restored, &restored_id)?;
    writer
        .confirm_recovery_phrase()
        .map_err(|error| safe(&error.to_string()))?;
    if writer.recovery_phrase().is_ok() {
        return Err("the recovery phrase was still available after confirmation".into());
    }
    drop(reader);
    drop(writer);
    direct::create_and_restore(&homes.root, &homes.relay)?;
    let _ = std::fs::remove_dir_all(&homes.root);
    println!("social_proof: restored family and friends; device ids differ; Direct Sync open created and restored a database");
    Ok(())
}

fn phrase_ok(phrase: &str) -> Result<(), String> {
    let words: Vec<&str> = phrase.split_whitespace().collect();
    let words_ok = words.len() == 24
        && words
            .iter()
            .all(|word| !word.is_empty() && word.chars().all(|c| c.is_ascii_alphabetic()));
    if words_ok {
        Ok(())
    } else {
        Err("the recovery phrase was empty or not 24 words".into())
    }
}

fn expect_named(node: &Node, id: &str, name: &str) -> Result<(), String> {
    let rows = node
        .list_databases()
        .map_err(|error| safe(&error.to_string()))?;
    if rows.iter().any(|row| row.id == id && row.name == name) {
        Ok(())
    } else {
        Err(format!("database {name} was not listed"))
    }
}

fn write_photo(
    node: &Node,
    database: &str,
    original: &[u8],
    thumbnail: &[u8],
) -> Result<(), String> {
    let record = concat!(
        r#"{"camera_make":"none","camera_model":"none","file_media_type":"image/jpeg","#,
        r#""file_size_bytes":100,"geographic_latitude_degrees":0.0,"#,
        r#""geographic_longitude_degrees":0.0,"image_height_pixels":1,"#,
        r#""image_width_pixels":1,"photo_caption":"day","#,
        r#""photo_taken_at":"2026-12-09T10:00:00Z"}"#
    )
    .to_string();
    node.put_record(RecordWrite {
        database: database.to_owned(),
        schema: "social/Photo".to_owned(),
        hash: PHOTO_HASH.to_owned(),
        range: None,
        record_json: record,
        file: Some(AttachedBytes {
            name: Some("day.jpg".to_owned()),
            media_type: Some("image/jpeg".to_owned()),
            bytes: original.to_vec(),
        }),
        inline_file: Some(AttachedBytes {
            name: Some("day-thumb.jpg".to_owned()),
            media_type: Some("image/jpeg".to_owned()),
            bytes: thumbnail.to_vec(),
        }),
    })
    .map(|_| ())
    .map_err(|error| safe(&error.to_string()))
}

fn write_post(node: &Node, database: &str) -> Result<(), String> {
    let record = concat!(
        r#"{"album_id":"","body":"hello from the phone","created_at":"2026-12-09T10:00:00Z","#,
        r#""kind":"text","title":"note","updated_at":"2026-12-09T10:00:00Z"}"#,
    );
    node.put_record(RecordWrite {
        database: database.to_owned(),
        schema: "social/Post".to_owned(),
        hash: POST_KEY.to_owned(),
        range: None,
        record_json: record.to_owned(),
        file: None,
        inline_file: None,
    })
    .map(|_| ())
    .map_err(|error| safe(&error.to_string()))
}

fn refuse_other_schema(node: &Node, database: &str) -> Result<(), String> {
    let refused = node.put_record(RecordWrite {
        database: database.to_owned(),
        schema: "social/Item".to_owned(),
        hash: "not-a-social-schema".to_owned(),
        range: None,
        record_json: r#"{"body":"no"}"#.to_owned(),
        file: None,
        inline_file: None,
    });
    if refused.is_ok() {
        Err("a schema outside the phone sample setup was accepted".into())
    } else {
        Ok(())
    }
}

fn refuse_closed_namespaces(node: &Node, database: &str) -> Result<(), String> {
    for schema in [
        "lastdb:core:pairing",
        "lastdb:core:pairing/Item",
        "notes/Item",
    ] {
        let put = node.put_record(RecordWrite {
            database: database.to_owned(),
            schema: schema.to_owned(),
            hash: "k".to_owned(),
            range: None,
            record_json: r#"{"body":"no"}"#.to_owned(),
            file: None,
            inline_file: None,
        });
        let open = put.is_ok()
            || node.get_record(database, schema, "k", None).is_ok()
            || node.list_records(database, schema).is_ok()
            || node.read_original(database, schema, "k", None).is_ok();
        if open {
            return Err(format!("{schema} was accepted"));
        }
    }
    Ok(())
}

fn refuse_large_thumbnail(node: &Node, database: &str, original: &[u8]) -> Result<(), String> {
    let refused = node.put_record(RecordWrite {
        database: database.to_owned(),
        schema: "social/Photo".to_owned(),
        hash: PHOTO_HASH.to_owned(),
        range: None,
        record_json: r#"{"photo_caption":"too-big"}"#.to_owned(),
        file: Some(AttachedBytes {
            name: None,
            media_type: None,
            bytes: original.to_vec(),
        }),
        inline_file: Some(AttachedBytes {
            name: None,
            media_type: None,
            bytes: vec![0u8; 64 * 1024 + 1],
        }),
    });
    if refused.is_ok() {
        Err("an inline file over 64 KiB was accepted".into())
    } else {
        Ok(())
    }
}

fn drain(node: &Node) -> Result<(), String> {
    for _ in 0..TURNS {
        node.sync(0).map_err(|error| safe(&error.to_string()))?;
        if !node
            .spool_pending()
            .map_err(|error| safe(&error.to_string()))?
        {
            return Ok(());
        }
    }
    Err("the spool was not acknowledged".into())
}

fn check_restored(
    node: &Node,
    device_a: &str,
    family: &str,
    friends: &str,
    original: &[u8],
    thumbnail: &[u8],
) -> Result<(), String> {
    let device_b = node.device_id().map_err(|error| safe(&error.to_string()))?;
    if device_a == device_b || !hex_id(device_a) || !hex_id(&device_b) {
        return Err("the restored home did not mint a new device id".into());
    }
    let rows = node
        .list_databases()
        .map_err(|error| safe(&error.to_string()))?;
    if !rows.iter().any(|row| row.id == family) || !rows.iter().any(|row| row.id == friends) {
        return Err("the restored home is missing a database".into());
    }
    let photo = node
        .get_record(family, "social/Photo", PHOTO_HASH, None)
        .map_err(|error| safe(&error.to_string()))?
        .ok_or("the photo record did not restore")?;
    if !photo.record_json.contains("day") {
        return Err("the photo record did not restore its caption".into());
    }
    let post = node
        .get_record(family, "social/Post", POST_KEY, None)
        .map_err(|error| safe(&error.to_string()))?
        .ok_or("the post did not restore")?;
    if !post.record_json.contains("hello from the phone") {
        return Err("the post body did not restore".into());
    }
    let got = node
        .read_original(family, "social/Photo", PHOTO_HASH, None)
        .map_err(|error| safe(&error.to_string()))?;
    if got != original {
        return Err("the restored original is not the uploaded bytes".into());
    }
    let thumb = node
        .read_inline(family, "social/Photo", PHOTO_HASH, None)
        .map_err(|error| safe(&error.to_string()))?
        .ok_or("the thumbnail did not restore")?;
    if thumb != thumbnail {
        return Err("the restored thumbnail is not the uploaded bytes".into());
    }
    let keys = node
        .list_records(family, "social/Photo")
        .map_err(|error| safe(&error.to_string()))?;
    if !keys
        .iter()
        .any(|key| key.hash == PHOTO_HASH && key.range.is_none())
    {
        return Err("the photo key was not listed".into());
    }
    Ok(())
}

fn prepare() -> Result<Homes, String> {
    let root = std::env::temp_dir().join(format!("lastdb-social-proof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).map_err(|error| error.to_string())?;
    std::env::set_var("LASTDB_SUPPRESS_RECOVERY_PHRASE", "1");
    let addr = start_relay(&root.join("relay"))?;
    Ok(Homes {
        root,
        relay: format!("http://{addr}"),
    })
}

fn start_relay(home: &Path) -> Result<std::net::SocketAddr, String> {
    std::fs::create_dir_all(home).map_err(|error| error.to_string())?;
    let (ready, bound) = tokio::sync::oneshot::channel();
    let home = PathBuf::from(home);
    std::thread::spawn(move || {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(error) => {
                eprintln!("social_proof: relay runtime: {error}");
                return;
            }
        };
        if let Err(error) = rt.block_on(reference_relay::serve_local_ready(home, 0, Some(ready))) {
            eprintln!("social_proof: relay stopped: {error}");
        }
    });
    bound
        .blocking_recv()
        .map_err(|_| "the relay did not bind".to_owned())
}

/// Drop an error that looks like it contains recovery-phrase words.
fn safe(error: &str) -> String {
    let words: Vec<&str> = error.split_whitespace().collect();
    let phrase_like = words.windows(12).any(|window| {
        window
            .iter()
            .all(|word| word.len() > 2 && word.chars().all(|c| c.is_ascii_alphabetic()))
    });
    if phrase_like {
        "an error included recovery-phrase words and was redacted".to_owned()
    } else {
        error.to_owned()
    }
}
