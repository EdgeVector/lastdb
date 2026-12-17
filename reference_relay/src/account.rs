//! Mirror owner discovery on the verified creation index. Only the hosted
//! service runs the billing clock and the permanent cleanup worker.
use axum::{
    body::Bytes,
    extract::{Extension, State},
    Json,
};
use relay_protocol::{AccountDatabase, AccountDatabases, AccountDatabasesAnswer, ACCOUNT_PAGE};
use std::sync::Arc;
use tokio::fs;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::handlers::{parse_verified, AppState};

fn storage() -> ApiError {
    ApiError::unavailable(relay_protocol::error_fields::DATA_DIR)
}

pub(crate) async fn databases(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<AccountDatabasesAnswer>> {
    let req = parse_verified::<AccountDatabases>(&caller, &body)?;
    req.check()?;
    let grants = state.grants.lock().await;
    let mut ids = grants.owned_by(&caller.signer);
    let list = req.action == "list";
    if list {
        ids.retain(|id| id > &req.after);
        ids.sort_unstable();
    } else {
        ids.retain(|id| id == &req.database_id);
        if ids.is_empty() {
            return Err(ApiError::forbidden("owner"));
        }
    }
    let more = ids.len() > ACCOUNT_PAGE;
    let mut databases = Vec::new();
    for database_id in ids.into_iter().take(ACCOUNT_PAGE) {
        let path = state
            .store
            .root()
            .join("logs")
            .join(&database_id)
            .join("account.json");
        let mut row: AccountDatabase = match fs::read(&path).await {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| storage())?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => AccountDatabase {
                database_id: database_id.clone(),
                state: "active".into(),
                ..Default::default()
            },
            Err(_) => return Err(storage()),
        };
        if row.database_id != database_id {
            return Err(storage());
        }
        if !list {
            let signer = caller.signer.to_hex();
            req.change(&signer, &signer, &mut row, crate::store::now_ms())?;
            let tmp = path.with_extension("pending");
            fs::write(&tmp, serde_json::to_vec(&row).map_err(|_| storage())?)
                .await
                .map_err(|_| storage())?;
            fs::rename(tmp, &path).await.map_err(|_| storage())?;
        }
        databases.push(row);
    }
    Ok(Json(AccountDatabasesAnswer { databases, more }))
}
