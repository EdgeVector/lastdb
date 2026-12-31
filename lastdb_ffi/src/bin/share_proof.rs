//! Two phones share Friends through a mailbox invite, end to end over a loopback relay.
//!
//! Every call goes through `lastdb_ffi`, as the phone app makes it. The owner seals an
//! invite to its contact at their pairwise address; the friend opens it and seals the
//! acceptance to the response address; the owner grants the friend `submit` for 7 days,
//! mints the read link and seals it as join material at the next slot. The friend adds
//! Friends, reads the owner's post, and comments; the owner's node accepts the comment;
//! the owner deletes it, and the friend sees it gone. The invite protocol is the app's,
//! not LastDB's; this program plays a sample app's part. This program does not sleep.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use lastdb_ffi::{DeleteResult, Node, RecordWrite, WriteResult, WriteState};
use serde_json::{Number, Value};
use sha2::{Digest, Sha256};

type AnyJson = Value; // People invite mailbox payload (contract open JSON)

const SETUP: &[u8] = include_bytes!("../../fixtures/phone-setup-v1.json");
const APP: &str = "people";
const INVITE: &str = "sample-invite-v1";
const ACCEPT: &str = "sample-accept-v1";
const JOIN: &str = "sample-join-v1";
const WEEK_MS: u64 = 7 * 24 * 60 * 60 * 1000;
const POST: &str = "post-1";
const TURNS: u32 = 40;

fn main() -> ExitCode {
    let started = std::thread::Builder::new()
        .name("share-proof".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(prove);
    match started.map(std::thread::JoinHandle::join) {
        Ok(Ok(Ok(()))) => ExitCode::SUCCESS,
        Ok(Ok(Err(error))) => {
            eprintln!("share_proof: {error}");
            ExitCode::from(1)
        }
        _ => {
            eprintln!("share_proof: the proof thread stopped");
            ExitCode::from(1)
        }
    }
}

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

struct Pair {
    owner: Arc<Node>,
    friend: Arc<Node>,
    friends: String,
    owner_key: String,
    owner_encryption: String,
    friend_key: String,
}

fn prove() -> Result<(), String> {
    let root = std::env::temp_dir().join(format!("lastdb-share-proof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).map_err(err)?;
    std::env::set_var("LASTDB_SUPPRESS_RECOVERY_PHRASE", "1");
    let relay = format!("http://{}", start_relay(&root.join("relay"))?);
    let owner = Node::open(path(&root, "owner"), Some(relay.clone())).map_err(err)?;
    let friend = Node::open(path(&root, "friend"), Some(relay)).map_err(err)?;
    let friends = owner.create_database("Friends", SETUP).map_err(err)?.id;
    put(&owner, &friends, "social/Post", POST, None, &post())?;
    let owner_identity = owner.mailbox_identity().map_err(err)?;
    let friend_key = friend.mailbox_identity().map_err(err)?.node_key;
    let pair = Pair {
        owner,
        friend,
        friends,
        owner_key: owner_identity.node_key,
        owner_encryption: owner_identity.encryption_key,
        friend_key,
    };
    let (invite_id, secret) = invite(&pair)?;
    respond(&pair, &invite_id, &secret)?;
    join(&pair)?;
    comment(&pair)?;
    drop(pair);
    let _ = std::fs::remove_dir_all(&root);
    println!(
        "share_proof: invite, acceptance, 7-day submit grant, join, comment accepted, owner delete"
    );
    Ok(())
}

/// Contact-first: each phone holds the other's node key, and both compute addr(n). The
/// owner seals the invite at slot 0; the slot is write-once.
fn invite(pair: &Pair) -> Result<(String, String), String> {
    let (owner, friend): (&Node, &Node) = (&pair.owner, &pair.friend);
    let slot0 = owner.contact_address(&pair.friend_key, 0).map_err(err)?;
    if friend.contact_address(&pair.owner_key, 0).map_err(err)? != slot0 {
        return Err("the two contacts computed different addresses".into());
    }
    if owner.contact_address(&pair.friend_key, 1).map_err(err)? == slot0 {
        return Err("two slots share one address".into());
    }
    let secret = hex(&Sha256::digest(format!("secret-{}", std::process::id())));
    let invite_id = hex(&Sha256::digest(format!("invite-{secret}")));
    let now = now_ms();
    let invite = object([
        ("version", Value::Number(Number::from(1u64))),
        ("inviteId", Value::String(invite_id.clone())),
        ("databaseId", Value::String(pair.friends.clone())),
        ("relay", Value::String("loopback".into())),
        ("role", Value::String("submit".into())),
        ("issuedAt", Value::Number(Number::from(now))),
        ("expiresAt", Value::Number(Number::from(now + WEEK_MS))),
        ("inviter", Value::String(pair.owner_key.clone())),
        (
            "encryptionKey",
            Value::String(pair.owner_encryption.clone()),
        ),
        ("secret", Value::String(secret.clone())),
        ("slot", Value::Number(Number::from(0u64))),
    ])
    .to_string();
    let seal = || owner.mailbox_seal(APP, INVITE, &invite, &pair.friend_key, &slot0);
    let sealed = seal().map_err(err)?;
    owner.mailbox_put(sealed.clone()).map_err(err)?;
    owner.mailbox_put(sealed).map_err(err)?;
    match owner.mailbox_put(seal().map_err(err)?) {
        Err(error) if error.to_string().contains("already_exists") => {}
        _ => return Err("a second object at one address was not refused".into()),
    }

    // The friend probes its window, opens the invite, and accepts.
    let fetched = friend
        .mailbox_get(&slot0)
        .map_err(err)?
        .ok_or("the invite was not at its slot")?;
    if friend.mailbox_open("other-app", fetched.clone()).is_ok() {
        return Err("another app opened the invite".into());
    }
    if owner.mailbox_open(APP, fetched.clone()).is_ok() {
        return Err("the inviter opened an object sealed to the invitee".into());
    }
    let opened = friend.mailbox_open(APP, fetched).map_err(err)?;
    let payload: AnyJson = serde_json::from_str(&opened.payload_json).map_err(err)?;
    if opened.signer != pair.owner_key
        || opened.purpose != INVITE
        || opened.address != slot0
        || payload["databaseId"] != pair.friends.as_str()
        || payload["expiresAt"].as_u64() != Some(now + WEEK_MS)
    {
        return Err("the opened invite does not match what was sealed".into());
    }
    let acceptance = object([
        ("version", Value::Number(Number::from(1u64))),
        ("inviteId", Value::String(invite_id.clone())),
        ("invitee", Value::String(pair.friend_key.clone())),
    ])
    .to_string();
    let response = response_address(&secret);
    let sealed = friend
        .mailbox_seal(APP, ACCEPT, &acceptance, &pair.owner_key, &response)
        .map_err(err)?;
    friend.mailbox_put(sealed).map_err(err)?;
    Ok((invite_id, secret))
}

/// The owner opens the acceptance, grants `submit` for 7 days, and returns the read link
/// as join material at the next slot.
fn respond(pair: &Pair, invite_id: &str, secret: &str) -> Result<(), String> {
    let owner: &Node = &pair.owner;
    let now = now_ms();
    let fetched = owner
        .mailbox_get(&response_address(secret))
        .map_err(err)?
        .ok_or("the acceptance was not at the response address")?;
    let accepted = owner.mailbox_open(APP, fetched).map_err(err)?;
    if accepted.signer != pair.friend_key || accepted.purpose != ACCEPT {
        return Err("the acceptance was not signed by the invitee".into());
    }
    let grant = owner
        .grant(&pair.friends, &accepted.signer, "submit", WEEK_MS)
        .map_err(err)?;
    let end = grant.until_ms.saturating_sub(now);
    if grant.role != "submit" || !(WEEK_MS - 60_000..=WEEK_MS + 60_000).contains(&end) {
        return Err(format!(
            "the grant ends {end} ms after the acceptance, not 7 days"
        ));
    }
    let link = owner.share_link(&pair.friends).map_err(err)?;
    let slot1 = owner.contact_address(&pair.friend_key, 1).map_err(err)?;
    let join = object([
        ("version", Value::Number(Number::from(1u64))),
        ("inviteId", Value::String(invite_id.to_owned())),
        ("link", Value::String(link)),
    ])
    .to_string();
    let sealed = owner
        .mailbox_seal(APP, JOIN, &join, &pair.friend_key, &slot1)
        .map_err(err)?;
    owner.mailbox_put(sealed).map_err(err)?;
    drain(owner)
}

/// The friend opens the join material, adds Friends, and reads the owner's post.
fn join(pair: &Pair) -> Result<(), String> {
    let friend: &Node = &pair.friend;
    let slot1 = friend.contact_address(&pair.owner_key, 1).map_err(err)?;
    let fetched = friend
        .mailbox_get(&slot1)
        .map_err(err)?
        .ok_or("the join material was not at the next slot")?;
    let joined = friend.mailbox_open(APP, fetched).map_err(err)?;
    let joined: AnyJson = serde_json::from_str(&joined.payload_json).map_err(err)?;
    let link = joined["link"]
        .as_str()
        .ok_or("the join material has no link")?;
    let added = friend
        .accept_link(link, "Friends-from-owner")
        .map_err(err)?;
    if added.id != pair.friends {
        return Err("the link named another database".into());
    }
    until(friend, "the friend read the owner's post", || {
        Ok(friend
            .get_record(&pair.friends, "social/Post", POST, None)
            .ok()
            .flatten()
            .is_some())
    })?;
    let role = friend.database_role(&pair.friends).map_err(err)?;
    if role.as_deref() != Some("submit") {
        return Err(format!("the friend holds {role:?}, not submit"));
    }
    Ok(())
}

/// The friend comments; the owner's node accepts it; the friend may not change the
/// owner's post; the owner deletes the comment, and the friend sees it gone.
fn comment(pair: &Pair) -> Result<(), String> {
    let (owner, friend, friends): (&Node, &Node, &String) =
        (&pair.owner, &pair.friend, &pair.friends);
    let hash = format!("social/Post:{POST}");
    let read = |node: &Node| {
        node.get_record(friends, "social/Comment", &hash, Some("c1".into()))
            .map_err(err)
            .map(|record| record.is_some())
    };
    let comment = object([
        (
            "target",
            object([
                ("database", Value::String(friends.clone())),
                ("schema", Value::String("social/Post".into())),
                ("key", Value::String(POST.into())),
            ]),
        ),
        ("author_id", Value::String(pair.friend_key.clone())),
        ("social_comment_text", Value::String("nice".into())),
        ("created_at", Value::String("2026-12-11T10:00:00Z".into())),
    ]);
    let seen = friend.changes(friends, 0).map_err(err)?;
    let pending = put(
        friend,
        friends,
        "social/Comment",
        &hash,
        Some("c1"),
        &comment,
    )?;
    let WriteResult::Pending { mutation_id } = pending else {
        return Err("a member's comment was not a proposal".into());
    };
    if friend.write_status(friends, &mutation_id).map_err(err)? != WriteState::Pending {
        return Err("a comment that nobody decided was not pending".into());
    }
    until(friend, "the owner accepted the friend's comment", || {
        owner.sync(0).map_err(err)?;
        read(owner)
    })?;
    drain(owner)?;
    until(friend, "the friend read its accepted comment", || {
        read(friend)
    })?;
    until(friend, "the friend's comment was published", || {
        let state = friend.write_status(friends, &mutation_id).map_err(err)?;
        Ok(state == WriteState::Published)
    })?;
    let page = friend.changes(friends, seen.head).map_err(err)?;
    let named = page
        .changes
        .iter()
        .any(|one| one.schema == "social/Comment" && one.hash.as_deref() == Some(hash.as_str()));
    if page.id != seen.id || page.gap || !named {
        return Err("the change list did not name the accepted comment".into());
    }
    if put(friend, friends, "social/Post", POST, None, &post()).is_ok() {
        return Err("a member changed a record it did not create".into());
    }
    let deleted = owner
        .delete_record(friends, "social/Comment", &hash, Some("c1".into()))
        .map_err(err)?;
    if deleted != DeleteResult::Deleted {
        return Err("the owner's delete found no comment".into());
    }
    drain(owner)?;
    until(friend, "the friend saw the owner's delete", || {
        read(friend).map(|present| !present)
    })
}

fn post() -> AnyJson {
    object([
        ("album_id", Value::String(String::new())),
        ("body", Value::String("hello friends".into())),
        ("created_at", Value::String("2026-12-11T10:00:00Z".into())),
        ("kind", Value::String("text".into())),
        ("title", Value::String("note".into())),
        ("updated_at", Value::String("2026-12-11T10:00:00Z".into())),
    ])
}

fn object(fields: impl IntoIterator<Item = (&'static str, AnyJson)>) -> AnyJson {
    AnyJson::Object(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

fn put(
    node: &Node,
    database: &str,
    schema: &str,
    hash: &str,
    range: Option<&str>,
    record: &AnyJson,
) -> Result<WriteResult, String> {
    node.put_record(RecordWrite {
        database: database.to_owned(),
        schema: schema.to_owned(),
        hash: hash.to_owned(),
        range: range.map(str::to_owned),
        record_json: record.to_string(),
        file: None,
        inline_file: None,
    })
    .map_err(err)
}

/// Run sync turns on `node` until `done` holds, at most [`TURNS`].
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

/// `SHA-256("people-invite-response-v1" ‖ 0x00 ‖ secret bytes)`, the spec's response address.
fn response_address(secret_hex: &str) -> String {
    let secret: Vec<u8> = (0..secret_hex.len())
        .step_by(2)
        .filter_map(|i| u8::from_str_radix(&secret_hex[i..i + 2], 16).ok())
        .collect();
    let mut digest = Sha256::new();
    digest.update(b"people-invite-response-v1");
    digest.update([0u8]);
    digest.update(&secret);
    hex(&digest.finalize())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

fn path(root: &Path, name: &str) -> String {
    root.join(name).display().to_string()
}

fn start_relay(home: &Path) -> Result<std::net::SocketAddr, String> {
    std::fs::create_dir_all(home).map_err(err)?;
    let (ready, bound) = tokio::sync::oneshot::channel();
    let home = PathBuf::from(home);
    std::thread::spawn(move || {
        let Ok(rt) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return;
        };
        if let Err(error) = rt.block_on(reference_relay::serve_local_ready(home, 0, Some(ready))) {
            eprintln!("share_proof: relay stopped: {error}");
        }
    });
    bound
        .blocking_recv()
        .map_err(|_| "the relay did not bind".to_owned())
}
