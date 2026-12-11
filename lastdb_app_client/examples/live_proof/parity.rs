//! Live parity checks for `app_bind` child sockets, `mailbox` actions + canonical base64,
//! `grant_member_with_idempotency_key`, and `publication_status`.

use std::ffi::OsString;
use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixListener;
use std::path::Path;

use lastdb_app_client::lastdb_api::databases_req::{
    ActionCreate, ActionGrant, ActionPublicationStatus,
};
use lastdb_app_client::lastdb_api::mailbox::{
    MailboxActionOpen, MailboxActionSeal, MailboxActionSign, MailboxActionVerify,
    MailboxHeaderVersion,
};
use lastdb_app_client::lastdb_api::{
    DatabaseSelector, DatabasesCreateRequest, DatabasesGrantRequest,
    DatabasesPublicationStatusRequest, GrantPublicationState, MailboxHeader,
    MailboxIdentityRequest, MailboxKind, MailboxOpenRequest, MailboxSealRequest,
    MailboxSignRequest, MailboxVerifyRequest, Role,
};
use lastdb_app_client::{
    decode_base64, encode_base64, AppBindExtensionReply, AppBindExtensionRequest, Client, Error,
    ReadResultExt, API_VERSION,
};
use serde_json::json;

use super::{check, get, text};

struct UnsetAppEnv {
    lastdb_app: Option<OsString>,
}

impl UnsetAppEnv {
    fn enter() -> Self {
        let guard = Self {
            lastdb_app: std::env::var_os("LASTDB_APP"),
        };
        std::env::remove_var("LASTDB_APP");
        guard
    }
}

impl Drop for UnsetAppEnv {
    fn drop(&mut self) {
        if let Some(val) = self.lastdb_app.take() {
            std::env::set_var("LASTDB_APP", val);
        }
    }
}

fn verify_consumer_pid_header(req: &AppBindExtensionRequest) -> Result<bool, String> {
    let pid = std::process::id();
    let sock_path = std::env::temp_dir().join(format!("lastdb-pid-spy-{pid}.sock"));
    let _ = std::fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path).map_err(|e| format!("bind pid spy: {e}"))?;
    let server = std::thread::spawn(move || -> Result<String, String> {
        let (mut stream, _) = listener.accept().map_err(|e| format!("accept: {e}"))?;
        let mut buf = [0_u8; 2048];
        let mut raw = Vec::new();
        loop {
            let n = stream.read(&mut buf).map_err(|e| format!("read: {e}"))?;
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let body = r#"{"socket":"/tmp/spy-sock","data_dir":"/tmp/spy-data"}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(resp.as_bytes())
            .map_err(|e| format!("write: {e}"))?;
        Ok(String::from_utf8_lossy(&raw).into_owned())
    });
    let client_res = Client::at(&sock_path, "pid-spy").app_bind(req);
    let _ = std::fs::remove_file(&sock_path);
    client_res.map_err(|e| text(&e))?;
    let raw_req = server
        .join()
        .map_err(|_| "pid spy thread panicked".to_owned())??;
    let needle = format!("x-lastdb-consumer-pid: {pid}\r\n");
    Ok(raw_req.to_ascii_lowercase().contains(&needle))
}

fn read_n_ten(client: &Client) -> Result<bool, String> {
    let page = client
        .read(&[get("a")])
        .map_err(|e| text(&e))?
        .remove(0)
        .into_records()
        .map_err(|e| text(&e))?;
    Ok(page.records.len() == 1 && page.records[0].record.0["n"] == 10)
}

pub fn child_bind_and_mailbox() -> Result<(), String> {
    check_base64()?;
    let parent = Client::connect("parent-proof").map_err(|e| text(&e))?;
    let req = AppBindExtensionRequest {
        app: "clientproof-child".into(),
        ..AppBindExtensionRequest::default()
    };
    let roundtrip: AppBindExtensionRequest = serde_json::from_str(
        &serde_json::to_string(&req).map_err(|e| format!("serialize the app_bind request: {e}"))?,
    )
    .map_err(|e| format!("deserialize the app_bind request: {e}"))?;
    check(
        roundtrip == req,
        "the contract app_bind request round-trips through JSON",
    )?;

    let bound = parent.app_bind(&req).map_err(|e| text(&e))?;
    let reply_rt: AppBindExtensionReply = serde_json::from_str(
        &serde_json::to_string(&bound).map_err(|e| format!("serialize the app_bind reply: {e}"))?,
    )
    .map_err(|e| format!("deserialize the app_bind reply: {e}"))?;
    let sent_pid = verify_consumer_pid_header(&req)?;
    check(
        reply_rt == bound && Path::new(&bound.socket).exists() && sent_pid,
        "parent app_bind sends X-LastDB-Consumer-Pid, binds child socket, and round-trips JSON",
    )?;

    let bound_path = Path::new(&bound.socket);
    let wrong = Client::at(bound_path, "wrong-app");
    let mismatch = wrong.read(&[get("a")]);
    let cleared_shared = Client::at(parent.socket(), "clientproof-parent").with_app_id("");
    let unattributed_shared = cleared_shared.read(&[get("a")]);
    check(
        matches!(&mismatch, Err(Error::Api(err)) if err.status == 403)
            && matches!(&unattributed_shared, Err(Error::Api(err)) if err.status == 403),
        "bound socket refuses inherited parent LASTDB_APP and with_app_id(\"\") omits header on apps.sock",
    )?;

    let child = Client::at(bound_path, "child-proof").with_app_id("clientproof-child");
    let ver = child.check_version().map_err(|e| text(&e))?;
    check(
        ver.api_version == API_VERSION,
        "with_app_id connects to child app_bind socket and answers /api/version",
    )?;
    let cleared_bound = Client::at(bound_path, "worker-label").with_app_id("");
    let (uninherited_bound_ok, shared_fallback_ok) = {
        let _unset = UnsetAppEnv::enter();
        let uninherited_bound = Client::at(bound_path, "worker-label");
        let shared_fallback = Client::at(parent.socket(), "clientproof-child");
        (
            read_n_ten(&uninherited_bound)?,
            read_n_ten(&shared_fallback)?,
        )
    };
    check(
        read_n_ten(&child)?
            && read_n_ten(&cleared_bound)?
            && uninherited_bound_ok
            && shared_fallback_ok,
        "child bound socket reads with explicit app id, with_app_id(\"\"), and uninherited worker label",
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
    let id = child
        .mailbox(&MailboxIdentityRequest::default())
        .map_err(|e| text(&e))?;
    check(
        id.encryption_key.len() == 64 && id.node_key.len() == 64,
        "mailbox identity returns the typed identity reply",
    )?;
    let signed = child
        .mailbox(&MailboxSignRequest {
            action: MailboxActionSign,
            purpose: "proof.greeting".into(),
            payload: json!({ "msg": "hello" }),
        })
        .map_err(|e| text(&e))?;
    let verify = MailboxVerifyRequest {
        action: MailboxActionVerify,
        purpose: "proof.greeting".into(),
        statement: signed.statement,
    };
    let verified = child.mailbox(&verify).map_err(|e| text(&e))?;
    let cross_verify = parent.mailbox(&verify);
    check(
        verified.payload == json!({ "msg": "hello" }) && cross_verify.is_err(),
        "mailbox sign + verify succeeds in-app and refuses cross-app verification",
    )?;

    let header = MailboxHeader {
        version: MailboxHeaderVersion,
        kind: MailboxKind::Mailbox,
        address: "11".repeat(32),
        issued_at_ms: "1700000000000".into(),
    };
    let secret_bytes = b"top-secret-mailbox-bytes";
    let sealed = child
        .mailbox(&MailboxSealRequest {
            action: MailboxActionSeal,
            header: header.clone(),
            recipient_key: id.encryption_key,
            plaintext: encode_base64(secret_bytes),
        })
        .map_err(|e| text(&e))?;
    let opened = child
        .mailbox(&MailboxOpenRequest {
            action: MailboxActionOpen,
            object: sealed.object,
        })
        .map_err(|e| text(&e))?;
    let plain = decode_base64(&opened.plaintext).map_err(|e| text(&e))?;
    check(
        plain == secret_bytes && opened.header == header,
        "mailbox seal + open round-trips canonical base64 and the header",
    )
}

pub fn grants_and_publication() -> Result<(), String> {
    let client = Client::connect("grants-proof").map_err(|e| text(&e))?;
    let created = client
        .create_database(
            &DatabasesCreateRequest {
                action: ActionCreate,
                name: "parity-shared".into(),
                database_id: None,
            },
            Some("rust-db-idem-1"),
        )
        .map_err(|e| text(&e))?;
    let db_id = created.database.id;
    let grant_req = DatabasesGrantRequest {
        action: ActionGrant,
        database: Some(DatabaseSelector(db_id.clone())),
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
            action: ActionPublicationStatus,
            database: Some(DatabaseSelector(db_id)),
            entry_hash: first.entry_hash.clone(),
            writer_seq: first.writer_seq,
        })
        .map_err(|e| text(&e))?;
    check(
        status.ok
            && status.entry_hash == first.entry_hash
            && status.status == Some(GrantPublicationState::Pending),
        "Client::publication_status reports pending status for an offline-authored grant",
    )
}
