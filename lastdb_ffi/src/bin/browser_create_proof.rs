//! A browser page creates a database on Direct Sync; a second page of the same owner
//! restores and reads it.
//!
//! Uses the same open calls `lastdb_wasm` exposes (`Node::open` / `open_direct_r2` and
//! the matching restore), against a loopback relay. Enrollment goes through
//! `cloud-log/create`. This program does not sleep.

use std::process::ExitCode;

use lastdb_ffi::{
    restore_from_recovery_phrase, restore_from_recovery_phrase_direct_r2, DirectR2DevConfig, Node,
    RecordWrite, WriteResult,
};

const SETUP: &[u8] = include_bytes!("../../fixtures/phone-setup-v1.json");
const SCHEMA: &str = "social/Post";
const HASH: &str = "note-1";
const BODY: &str = concat!(
    r#"{"album_id":"","body":"from the browser create proof","created_at":"2026-12-09T10:00:00Z","#,
    r#""kind":"text","title":"note","updated_at":"2026-12-09T10:00:00Z"}"#,
);
const TURNS: u32 = 40;

fn main() -> ExitCode {
    let started = std::thread::Builder::new()
        .name("browser-create-proof".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(prove);
    let result = match started {
        Ok(handle) => handle.join(),
        Err(error) => {
            eprintln!("browser_create_proof: {error}");
            return ExitCode::from(1);
        }
    };
    match result {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            eprintln!("browser_create_proof: {error}");
            ExitCode::from(1)
        }
        Err(_) => {
            eprintln!("browser_create_proof: the proof thread stopped");
            ExitCode::from(1)
        }
    }
}

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn prove() -> Result<(), String> {
    let root = std::env::temp_dir().join(format!(
        "lastdb-browser-create-proof-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).map_err(err)?;
    let relay = format!("http://{}", start_relay(&root.join("relay"))?);

    prove_open(&root, &relay)?;
    prove_open_direct(&root, &relay)?;

    let _ = std::fs::remove_dir_all(&root);
    println!(
        "browser_create_proof: open and open_direct each created a database through cloud-log/create; a restored node read it"
    );
    Ok(())
}

/// The page's `{"op":"open"}` path: Direct Sync is selected automatically.
fn prove_open(root: &std::path::Path, relay: &str) -> Result<(), String> {
    let writer =
        Node::open(path(&root.join("open-writer")), Some(relay.to_owned())).map_err(err)?;
    let phrase = writer.recovery_phrase().map_err(err)?;
    let database = create_and_publish(&writer, "open-db")?;
    let restored = root.join("open-restored");
    restore_from_recovery_phrase(
        phrase,
        &path(&restored),
        relay,
        std::slice::from_ref(&database),
    )
    .map_err(err)?;
    let reader = Node::open(path(&restored), Some(relay.to_owned())).map_err(err)?;
    expect_body(&reader, &database)
}

/// The page's `{"op":"open_direct","read_origin"}` path.
fn prove_open_direct(root: &std::path::Path, relay: &str) -> Result<(), String> {
    let origin = || DirectR2DevConfig {
        read_origin: relay.to_owned(),
    };
    let writer = Node::open_direct_r2(
        path(&root.join("direct-writer")),
        Some(relay.to_owned()),
        origin(),
    )
    .map_err(err)?;
    let phrase = writer.recovery_phrase().map_err(err)?;
    let database = create_and_publish(&writer, "direct-db")?;
    let restored = root.join("direct-restored");
    restore_from_recovery_phrase_direct_r2(phrase, &path(&restored), origin()).map_err(err)?;
    let reader =
        Node::open_direct_r2(path(&restored), Some(relay.to_owned()), origin()).map_err(err)?;
    expect_body(&reader, &database)
}

fn create_and_publish(writer: &Node, name: &str) -> Result<String, String> {
    let created = writer.create_database(name, SETUP).map_err(err)?;
    put(writer, &created.id)?;
    drain(writer)?;
    Ok(created.id)
}

fn expect_body(reader: &Node, database: &str) -> Result<(), String> {
    until(reader, "the restored node holds the record", || {
        Ok(get(reader, database)?.as_deref() == Some(BODY))
    })
}

fn put(node: &Node, database: &str) -> Result<(), String> {
    match node
        .put_record(RecordWrite {
            database: database.to_owned(),
            schema: SCHEMA.to_owned(),
            hash: HASH.to_owned(),
            range: None,
            record_json: BODY.to_owned(),
            file: None,
            inline_file: None,
        })
        .map_err(err)?
    {
        WriteResult::Applied { .. } | WriteResult::Pending { .. } => Ok(()),
    }
}

fn get(node: &Node, database: &str) -> Result<Option<String>, String> {
    Ok(node
        .get_record(database, SCHEMA, HASH, None)
        .map_err(err)?
        .map(|record| record.record_json))
}

fn until(
    node: &Node,
    what: &str,
    mut done: impl FnMut() -> Result<bool, String>,
) -> Result<(), String> {
    for _ in 0..TURNS {
        node.sync(0).map_err(err)?;
        if done()? {
            return Ok(());
        }
    }
    Err(format!("not done after {TURNS} turns: {what}"))
}

fn drain(node: &Node) -> Result<(), String> {
    until(node, "the spool was acknowledged", || {
        Ok(!node.spool_pending().map_err(err)?)
    })
}

fn path(dir: &std::path::Path) -> String {
    dir.display().to_string()
}

fn start_relay(home: &std::path::Path) -> Result<std::net::SocketAddr, String> {
    std::fs::create_dir_all(home).map_err(err)?;
    let (ready, bound) = tokio::sync::oneshot::channel();
    let home = home.to_path_buf();
    std::thread::spawn(move || {
        let Ok(rt) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return;
        };
        if let Err(error) = rt.block_on(reference_relay::serve_local_ready(home, 0, Some(ready))) {
            eprintln!("browser_create_proof: relay stopped: {error}");
        }
    });
    bound
        .blocking_recv()
        .map_err(|_| "the relay did not bind".to_owned())
}
