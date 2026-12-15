//! Live parity checks for `app_bind` child sockets, the mailbox actions, the `Idempotency-Key`
//! of the databases actions, and `publication_status`.

use std::ffi::OsString;
use std::path::Path;

use lastdb_app_client::lastdb_api::databases_req::{
    ActionCreate, ActionGrant, ActionPublicationStatus,
};
use lastdb_app_client::lastdb_api::mailbox::{
    MailboxActionOpen, MailboxActionSeal, MailboxActionSign, MailboxActionVerify,
    MailboxHeaderVersion,
};
use lastdb_app_client::lastdb_api::{
    AppBindExtensionReply, DatabaseSelector, DatabasesCreateRequest, DatabasesGrantRequest,
    DatabasesPublicationStatusRequest, GrantPublicationState, MailboxHeader,
    MailboxIdentityRequest, MailboxKind, MailboxOpenRequest, MailboxSealRequest,
    MailboxSignRequest, MailboxVerifyRequest, Role,
};
use lastdb_app_client::{
    AppBindExtensionRequest, CallOptions, Client, Error, GENERATED_APP_API_VERSION,
};
use serde_json::{Map, Value};

use super::extras::{reply, Spy};
use super::{check, first, get, records, text};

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

/// The generated `app_bind` sends the route's `X-LastDB-Consumer-Pid` header.
fn verify_consumer_pid_header(req: &AppBindExtensionRequest) -> Result<bool, String> {
    let body = r#"{"socket":"/tmp/spy-sock","data_dir":"/tmp/spy-data"}"#;
    let spy = Spy::start("pid-spy", vec![reply("200 OK", "", body)])?;
    let answered = Client::at(&spy.path, "pid-spy").app_bind(req, &CallOptions::NONE);
    let seen = spy.finish()?;
    answered.map_err(|e| text(&e))?;
    let needle = format!("x-lastdb-consumer-pid: {}\r\n", std::process::id());
    Ok(seen
        .first()
        .is_some_and(|raw| raw.to_ascii_lowercase().contains(&needle)))
}

/// Standard base64 with padding, for the mailbox plaintext.
fn base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().enumerate().fold(0u32, |n, (at, byte)| {
            n | (u32::from(*byte) << (16 - 8 * at))
        });
        for at in 0..4 {
            if at <= chunk.len() {
                out.push(char::from(TABLE[((n >> (18 - 6 * at)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn read_n_ten(client: &Client) -> Result<bool, String> {
    let page = records(first(client, vec![get("a")])?).map_err(|e| text(&e))?;
    Ok(page.records.len() == 1 && page.records[0].record.0["n"] == 10)
}

pub fn child_bind_and_mailbox() -> Result<(), String> {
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

    let bound = parent
        .app_bind(&req, &CallOptions::NONE)
        .map_err(|e| text(&e))?;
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
    let mismatch = super::read(&wrong, vec![get("a")]);
    let cleared_shared = Client::at(parent.socket(), "clientproof-parent").with_app_id("");
    let unattributed_shared = super::read(&cleared_shared, vec![get("a")]);
    check(
        refused_403(&mismatch) && refused_403(&unattributed_shared),
        "bound socket refuses inherited parent LASTDB_APP and with_app_id(\"\") omits header on apps.sock",
    )?;

    let child = Client::at(bound_path, "child-proof").with_app_id("clientproof-child");
    let ver = child.check_version().map_err(|e| text(&e))?;
    check(
        ver.app_api_version == GENERATED_APP_API_VERSION,
        "with_app_id connects to child app_bind socket and answers /app/v5/version",
    )?;
    let cleared_bound = Client::at(bound_path, "worker-label").with_app_id("");
    let (uninherited_bound_ok, shared_fallback_ok) = {
        let _unset = UnsetAppEnv::enter();
        let uninherited_bound = Client::at(bound_path, "worker-label");
        let shared_fallback =
            Client::at(parent.socket(), "worker-label").with_app_id("clientproof-child");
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
        "the bound socket reads with an explicit app id, with with_app_id(\"\") and with no LASTDB_APP; apps.sock reads with with_app_id",
    )?;
    check_mailbox(&parent, &child)
}

fn refused_403<T>(answer: &Result<T, Error>) -> bool {
    answer
        .as_ref()
        .err()
        .and_then(Error::api)
        .is_some_and(|err| err.status == 403)
}

fn check_mailbox(parent: &Client, child: &Client) -> Result<(), String> {
    let id = child
        .mailbox_identity_action(&MailboxIdentityRequest::default(), &CallOptions::NONE)
        .map_err(|e| text(&e))?;
    check(
        id.encryption_key.len() == 64 && id.node_key.len() == 64,
        "mailbox identity returns the typed identity reply",
    )?;
    let greeting = {
        let mut map = Map::new();
        map.insert("msg".into(), Value::String("hello".into()));
        Value::Object(map)
    };
    let signed = child
        .mailbox_sign_action(
            &MailboxSignRequest {
                action: MailboxActionSign,
                purpose: "proof.greeting".into(),
                payload: greeting.clone(),
            },
            &CallOptions::NONE,
        )
        .map_err(|e| text(&e))?;
    let verify = MailboxVerifyRequest {
        action: MailboxActionVerify,
        purpose: "proof.greeting".into(),
        statement: signed.statement,
    };
    let verified = child
        .mailbox_verify_action(&verify, &CallOptions::NONE)
        .map_err(|e| text(&e))?;
    let cross_verify = parent.mailbox_verify_action(&verify, &CallOptions::NONE);
    check(
        verified.payload == greeting && cross_verify.is_err(),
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
        .mailbox_seal_action(
            &MailboxSealRequest {
                action: MailboxActionSeal,
                header: header.clone(),
                recipient_key: id.encryption_key,
                plaintext: base64(secret_bytes),
            },
            &CallOptions::NONE,
        )
        .map_err(|e| text(&e))?;
    let opened = child
        .mailbox_open_action(
            &MailboxOpenRequest {
                action: MailboxActionOpen,
                object: sealed.object,
            },
            &CallOptions::NONE,
        )
        .map_err(|e| text(&e))?;
    check(
        opened.plaintext == base64(secret_bytes) && opened.header == header,
        "mailbox seal + open round-trips canonical base64 and the header",
    )
}

fn idempotent(key: &str) -> CallOptions {
    CallOptions {
        idempotency_key: Some(key.to_owned()),
        ..CallOptions::NONE
    }
}

pub fn grants_and_publication() -> Result<(), String> {
    let client = lastdb_app_client::AppClient::connect("grants-proof").map_err(|e| text(&e))?;
    let created = client
        .databases_create_action(
            &DatabasesCreateRequest {
                action: ActionCreate,
                name: "parity-shared".into(),
                database_id: None,
            },
            &idempotent("rust-db-idem-1"),
        )
        .map_err(|e| text(&e))?;
    let db_id = created.database.id;
    let grant_req = DatabasesGrantRequest {
        action: ActionGrant,
        database: Some(DatabaseSelector(db_id.clone())),
        grantee: lastdb_app_client::lastdb_api::GranteeSelector::Member("22".repeat(32)),
        role: Role::Read,
        period_ms: Some(60_000),
        until_ms: None,
        renew_until_ms: None,
    };
    let key = idempotent("rust-grant-idem-1");
    let granted = client
        .databases_grant_action(&grant_req, &key)
        .map_err(|e| text(&e))?;
    let again = client
        .databases_grant_action(&grant_req, &key)
        .map_err(|e| text(&e))?;
    check(
        again == granted && granted.ok && granted.writer_seq >= 1,
        "the grant action returns the identical acknowledgement for a repeated Idempotency-Key",
    )?;
    let mut different = grant_req;
    different.role = Role::Submit;
    let conflict = client.databases_grant_action(&different, &key);
    check(
        conflict
            .as_ref()
            .err()
            .and_then(Error::api)
            .is_some_and(|err| err.status == 409),
        "the grant action refuses changed parameters under the same Idempotency-Key with 409",
    )?;
    let status = client
        .databases_publication_status_action(
            &DatabasesPublicationStatusRequest {
                action: ActionPublicationStatus,
                database: Some(DatabaseSelector(db_id)),
                entry_hash: granted.entry_hash.clone(),
                writer_seq: granted.writer_seq,
            },
            &CallOptions::NONE,
        )
        .map_err(|e| text(&e))?;
    check(
        status.ok
            && status.entry_hash == granted.entry_hash
            && status.status == Some(GrantPublicationState::Pending),
        "the publication_status action reports pending status for an offline-authored grant",
    )
}
