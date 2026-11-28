//! Durable scoped permission control for the reference relay.
use std::{collections::BTreeMap, io::ErrorKind, path::Path, sync::Arc};

use axum::{
    body::Bytes,
    extract::{OriginalUri, State},
    http::HeaderMap,
    Json,
};
use cloud_types::{
    AccessReceipt, ControlRoute, CurrentAccess, RegisterDatabase, RenewPermissions, RenewalReceipt,
};
use mutation_log::{verify_birth_signature, Hex32, NodeKey};
use relay_protocol::permissions::{
    permits, request as cloud_types, DecimalU64, Grant, Id, Instant, Operation, SignedUpdate,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    auth,
    error::{ApiError, ApiResult},
    handlers::AppState,
    store::{atomic_write, now_ms},
};

#[derive(Serialize, Deserialize)]
struct User {
    policy: Grant,
    revision: u64,
    active_until: Option<Instant>,
}

#[derive(Default, Serialize, Deserialize)]
struct Database {
    authority: Option<NodeKey>,
    revision: u64,
    users: BTreeMap<String, User>,
    receipts: BTreeMap<u64, String>,
    nonces: BTreeMap<String, u64>,
}

pub(crate) async fn handle(
    State(state): State<Arc<AppState>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<Value>> {
    let route = ControlRoute::from_path(uri.path()).ok_or_else(|| ApiError::not_found("route"))?;
    let caller = auth::verify_request(&headers, route.path(), &body)?;
    let db = header(&headers, relay_protocol::headers::DATABASE_ID)?;
    let db_id = Id::try_from(db.to_owned()).map_err(|_| ApiError::invalid("database_id"))?;
    let nonce = header(&headers, relay_protocol::headers::NONCE)?;
    let issued: u64 = header(&headers, relay_protocol::headers::ISSUED_AT)?
        .parse()
        .map_err(|_| ApiError::unauthorized("issued_at"))?;
    let _serial = state.permission_lock.lock().await;
    let directory = state.store.root().join("permissions");
    let path = directory.join(format!("{}.json", db_id.as_str()));
    let mut database = load(&path).await?;
    let now = now_ms() / 1000;
    if now == 0 || now.abs_diff(issued) > 60 {
        return Err(ApiError::unauthorized("issued_at"));
    }
    database.nonces.retain(|_, end| *end >= now);
    if database
        .nonces
        .insert(
            format!("{}:{nonce}", caller.node_key),
            issued.saturating_add(60),
        )
        .is_some()
    {
        return Err(ApiError::unauthorized("nonce"));
    }
    let existed = database.authority.is_some();
    let result = execute(&mut database, route, &db_id, caller.node_key, &body, now);
    if existed || result.is_ok() {
        save(&directory, &path, &database).await?;
    }
    result.map(Json)
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> ApiResult<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ApiError::unauthorized("request.headers"))
}

async fn load(path: &Path) -> ApiResult<Database> {
    match tokio::fs::read(path).await {
        Ok(data) => {
            serde_json::from_slice(&data).map_err(|_| ApiError::invalid("permissions.store"))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Database::default()),
        Err(_) => Err(ApiError::invalid("permissions.store")),
    }
}

async fn save(dir: &Path, path: &Path, db: &Database) -> ApiResult<()> {
    tokio::fs::create_dir_all(dir)
        .await
        .map_err(|_| ApiError::invalid("data_dir"))?;
    atomic_write(
        path,
        &serde_json::to_vec(db).map_err(|_| ApiError::invalid("permissions.store"))?,
    )
    .await
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> ApiResult<T> {
    serde_json::from_slice(body).map_err(|_| ApiError::invalid("permissions.body"))
}

fn encoded<T: Serialize>(value: &T) -> ApiResult<Value> {
    serde_json::to_value(value).map_err(|_| ApiError::invalid("permissions.encode"))
}

fn same_database(header: &Id, body: &Id) -> ApiResult<()> {
    if header == body {
        Ok(())
    } else {
        Err(ApiError::invalid("database_id"))
    }
}

fn execute(
    db: &mut Database,
    route: ControlRoute,
    id: &Id,
    caller: NodeKey,
    body: &[u8],
    now: u64,
) -> ApiResult<Value> {
    match route {
        ControlRoute::Register => {
            let req: RegisterDatabase = decode(body)?;
            same_database(id, &req.database_id)?;
            let hex =
                |v: &Id| Hex32::from_hex(v.as_str()).map_err(|_| ApiError::invalid("database_id"));
            verify_birth_signature(hex(id)?, caller, hex(&req.db_salt)?, &req.birth_signature)
                .map_err(|_| ApiError::forbidden("database.authority"))?;
            if db.authority.is_some_and(|known| known != caller) {
                return Err(ApiError::conflict("database.authority"));
            }
            db.authority = Some(caller);
            Ok(json!({"database_id": id, "authority": caller}))
        }
        ControlRoute::Apply => apply(db, id, decode(body)?),
        ControlRoute::Renew => {
            let req: RenewPermissions = decode(body)?;
            same_database(id, &req.database_id)?;
            renew(db, caller, &req, now as i64)
        }
        ControlRoute::CurrentAccess => {
            let req: CurrentAccess = decode(body)?;
            same_database(id, &req.database_id)?;
            access(db, caller, now as i64)
        }
    }
}

fn apply(db: &mut Database, id: &Id, signed: SignedUpdate) -> ApiResult<Value> {
    let authority = db
        .authority
        .ok_or_else(|| ApiError::forbidden("database.authority"))?;
    signed
        .verify_owner(id, authority.as_bytes())
        .map_err(|_| ApiError::forbidden("permissions.signature"))?;
    let digest = signed.digest().map_err(ApiError::invalid)?;
    let expected = signed.update.expected_revision.get();
    let next = expected
        .checked_add(1)
        .ok_or_else(|| ApiError::invalid("expected_revision"))?;
    let receipt = json!({"revision": DecimalU64::new(next), "digest": digest});
    if db.receipts.get(&next) == Some(&digest) {
        return Ok(receipt);
    }
    if db.revision != expected {
        return Err(ApiError::conflict("expected_revision"));
    }
    if signed.update.users.len() > 98 {
        return Err(ApiError::batch_too_large("permissions.users"));
    }
    for (subject, policy) in signed.update.users {
        let active_until = policy.initial_deadline();
        db.users.insert(
            subject,
            User {
                policy,
                revision: next,
                active_until,
            },
        );
    }
    db.revision = next;
    db.receipts.insert(next, digest);
    Ok(receipt)
}

fn renew(
    db: &mut Database,
    who: NodeKey,
    request: &RenewPermissions,
    now: i64,
) -> ApiResult<Value> {
    let denied = || ApiError::forbidden("permissions.renew");
    let row = db.users.get_mut(&who.to_hex()).ok_or_else(denied)?;
    if row.revision != request.policy_revision.get() {
        return Err(ApiError::conflict("policy_revision"));
    }
    let active = row.active_until.ok_or_else(denied)?;
    let next = row
        .policy
        .renewed_deadline(active, now)
        .ok_or_else(denied)?;
    if request.observed_active_until > active {
        return Err(ApiError::conflict("active_until"));
    }
    if request.observed_active_until == active {
        row.active_until = Some(next);
    }
    encoded(&RenewalReceipt {
        policy_revision: request.policy_revision,
        active_until: row.active_until.ok_or_else(denied)?,
    })
}

fn access(db: &Database, who: NodeKey, now: i64) -> ApiResult<Value> {
    let named = db.users.get(&who.to_hex());
    let public = db.users.get("*");
    let selected = named
        .or(public)
        .ok_or_else(|| ApiError::forbidden("permissions"))?;
    let list = |op| {
        selected
            .policy
            .resources(op)
            .iter()
            .filter(|id| {
                permits(
                    named.map(|r| (&r.policy, r.active_until)),
                    public.map(|r| &r.policy),
                    id,
                    op,
                    now,
                )
            })
            .cloned()
            .collect()
    };
    encoded(&AccessReceipt {
        policy_revision: DecimalU64::new(selected.revision),
        fetch: list(Operation::Fetch),
        push: list(Operation::Push),
        active_until: selected.active_until,
    })
}
