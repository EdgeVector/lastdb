//! Live parity checks for `app_bind` child sockets, typed `mailbox` + canonical base64,
//! `grant_member_with_idempotency_key`, and `publication_status`.

use std::path::Path;

use lastdb_app_client::{
    decode_base64, encode_base64, AppBind, AppBindReply, Client, DatabasesCreateRequest,
    DatabasesGrantRequest, DatabasesPublicationStatusRequest, Error, Key, MailboxHeader,
    MailboxRequest, Read, Role, API_VERSION,
};
use serde_json::json;

use super::{check, text, SCHEMA};

pub fn child_bind_and_mailbox() -> Result<(), String> {
    check_base64()?;
    let parent = Client::connect("parent-proof").map_err(|e| text(&e))?;
    let req = AppBind::new("clientproof-child");
    let roundtrip: AppBind = serde_json::from_str(
        &serde_json::to_string(&req).map_err(|e| format!("serialize AppBind: {e}"))?,
    )
    .map_err(|e| format!("deserialize AppBind: {e}"))?;
    check(roundtrip == req, "AppBind derives Serialize + Deserialize")?;

    let bound = parent.app_bind(&req).map_err(|e| text(&e))?;
    let reply_rt: AppBindReply = serde_json::from_str(
        &serde_json::to_string(&bound).map_err(|e| format!("serialize AppBindReply: {e}"))?,
    )
    .map_err(|e| format!("deserialize AppBindReply: {e}"))?;
    check(
        reply_rt == bound && Path::new(&bound.socket).exists(),
        "parent app_bind binds a child capability socket and AppBindReply round-trips JSON",
    )?;

    let wrong = Client::at(Path::new(&bound.socket), "wrong-app");
    let mismatch = wrong.read(&[Read::key(SCHEMA, Key::hash("a"))]);
    check(
        matches!(&mismatch, Err(Error::Api(err)) if err.status == 403),
        "bound child socket refuses inherited parent LASTDB_APP without with_app_id",
    )?;

    let child =
        Client::at(Path::new(&bound.socket), "child-proof").with_app_id("clientproof-child");
    let ver = child
        .require_api_version(API_VERSION)
        .map_err(|e| text(&e))?;
    check(
        ver.api_version >= API_VERSION,
        "with_app_id connects to child app_bind socket and answers /api/version",
    )?;
    let page = child
        .read(&[Read::key(SCHEMA, Key::hash("a"))])
        .map_err(|e| text(&e))?
        .remove(0)
        .into_records()
        .map_err(|e| text(&e))?;
    check(
        page.records.len() == 1 && page.records[0].record["n"] == 10,
        "child bound socket reads granted schema while LASTDB_APP names parent",
    )?;
    check_mailbox(&parent, &child)
}

fn check_base64() -> Result<(), String> {
    for sample in [
        b"".as_slice(),
        b"a".as_slice(),
        b"ab".as_slice(),
        b"abc".as_slice(),
        b"canonical-mailbox-payload".as_slice(),
    ] {
        let encoded = encode_base64(sample);
        let decoded = decode_base64(&encoded).map_err(|e| text(&e))?;
        if decoded != sample {
            return Err("base64 round-trip mismatch".into());
        }
    }
    let bad = ["YQo", "YR==", "Y===", "YQ=A"];
    check(
        bad.iter().all(|raw| decode_base64(raw).is_err()),
        "encode_base64/decode_base64 round-trip and reject non-canonical padding or trailing bits",
    )
}

fn check_mailbox(parent: &Client, child: &Client) -> Result<(), String> {
    let raw_id = child
        .mailbox(&json!({ "action": "identity" }))
        .map_err(|e| text(&e))?;
    check(
        raw_id["ok"] == true && raw_id["encryption_key"].is_string(),
        "raw Client::mailbox returns validated ok == true object",
    )?;
    let id = child
        .mailbox_typed(&MailboxRequest::Identity)
        .map_err(|e| text(&e))?;
    let enc_key = id
        .get_str("encryption_key")
        .ok_or_else(|| "missing encryption_key".to_owned())?
        .to_owned();
    let signed = child
        .mailbox_typed(&MailboxRequest::Sign {
            purpose: "proof.greeting".into(),
            payload: json!({ "msg": "hello" }),
        })
        .map_err(|e| text(&e))?;
    let statement = signed
        .get_str("statement")
        .ok_or_else(|| "missing statement".to_owned())?
        .to_owned();
    let verified = child
        .mailbox_typed(&MailboxRequest::Verify {
            purpose: "proof.greeting".into(),
            statement: statement.clone(),
        })
        .map_err(|e| text(&e))?;
    let cross_verify = parent.mailbox_typed(&MailboxRequest::Verify {
        purpose: "proof.greeting".into(),
        statement,
    });
    check(
        verified.ok
            && verified.get("payload") == Some(&json!({ "msg": "hello" }))
            && cross_verify.is_err(),
        "mailbox_typed sign + verify succeeds in-app and refuses cross-app verification",
    )?;

    let addr = "11".repeat(32);
    let header = MailboxHeader::new(&addr, "1700000000000");
    let secret_bytes = b"top-secret-mailbox-bytes";
    let sealed = child
        .mailbox_typed(&MailboxRequest::Seal {
            header: header.clone(),
            recipient_key: enc_key,
            plaintext: encode_base64(secret_bytes),
        })
        .map_err(|e| text(&e))?;
    let object = sealed
        .get_str("object")
        .ok_or_else(|| "missing sealed object".to_owned())?
        .to_owned();
    let opened = child
        .mailbox_typed(&MailboxRequest::Open { object })
        .map_err(|e| text(&e))?;
    let plain_b64 = opened
        .get_str("plaintext")
        .ok_or_else(|| "missing opened plaintext".to_owned())?;
    let debug_repr = format!("{opened:?}");
    let plain = decode_base64(plain_b64).map_err(|e| text(&e))?;
    check(
        plain == secret_bytes
            && opened.header().map_err(|e| text(&e))? == header
            && !debug_repr.contains(plain_b64),
        "mailbox_typed seal + open round-trips canonical base64 and Debug redacts plaintext",
    )
}

pub fn grants_and_publication() -> Result<(), String> {
    let client = Client::connect("grants-proof").map_err(|e| text(&e))?;
    let created = client
        .create_database(
            &DatabasesCreateRequest {
                name: "parity-shared".into(),
                database_id: None,
            },
            Some("rust-db-idem-1"),
        )
        .map_err(|e| text(&e))?;
    let db_id = created.database.id;
    let grant_req = DatabasesGrantRequest {
        database: Some(db_id.clone()),
        grantee: "22".repeat(32),
        role: Role::Read,
        period_ms: Some(60_000),
        until_ms: None,
        renew_until_ms: None,
    };
    let first = client
        .grant_member_with_idempotency_key(&grant_req, Some("rust-grant-idem-1"))
        .map_err(|e| text(&e))?;
    let retry = client
        .grant_member_with_idempotency_key(&grant_req, Some("rust-grant-idem-1"))
        .map_err(|e| text(&e))?;
    check(
        retry == first && first.ok && first.writer_seq >= 1,
        "grant_member_with_idempotency_key returns identical acknowledgement on retry",
    )?;
    let mut different = grant_req;
    different.role = Role::Submit;
    let conflict = client.grant_member_with_idempotency_key(&different, Some("rust-grant-idem-1"));
    check(
        conflict
            .as_ref()
            .err()
            .and_then(Error::api)
            .is_some_and(|err| err.status == 409),
        "grant_member_with_idempotency_key rejects changed parameters under same key with 409",
    )?;
    let status = client
        .publication_status(&DatabasesPublicationStatusRequest {
            database: Some(db_id),
            entry_hash: first.entry_hash.clone(),
            writer_seq: first.writer_seq,
        })
        .map_err(|e| text(&e))?;
    check(
        status.ok
            && status.entry_hash == first.entry_hash
            && status.status.as_deref() == Some("pending"),
        "Client::publication_status reports pending status for an offline-authored grant",
    )
}
