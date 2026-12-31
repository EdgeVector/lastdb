//! Request authentication and nonce replay detection for the signed routes.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use mutation_log::NodeKey;
use relay_protocol::{error_fields, NONCE_RETENTION_SECS};

use crate::auth;
use crate::error::ApiError;

const MAX_NONCES: usize = 16_384;

/// Nonces seen on authenticated requests: a replayed nonce is always 401, as on LastDB Cloud.
#[derive(Default)]
pub(crate) struct SeenNonces(Mutex<Nonces>);

#[derive(Default)]
struct Nonces {
    order: VecDeque<((NodeKey, String), u64)>,
    set: HashSet<(NodeKey, String)>,
}

impl Nonces {
    fn insert(&mut self, key: (NodeKey, String), now_secs: u64) -> bool {
        self.evict_expired(now_secs);
        if self.set.contains(&key) {
            return false;
        }
        if self.set.len() >= MAX_NONCES {
            if let Some((oldest, _)) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        self.order.push_back((key.clone(), now_secs));
        self.set.insert(key)
    }

    fn evict_expired(&mut self, now_secs: u64) {
        let cutoff = now_secs.saturating_sub(NONCE_RETENTION_SECS);
        while self
            .order
            .front()
            .is_some_and(|(_, seen_at)| *seen_at < cutoff)
        {
            if let Some((oldest, _)) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
    }
}

/// Authenticate every `POST` to a protocol route once, enforce nonce uniqueness, and
/// attach [`auth::Caller`] to request extensions.
pub(crate) async fn authenticate(
    State(seen): State<Arc<SeenNonces>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    if relay_protocol::Route::from_path(path).is_none() && !crate::cloud_log::is_signed(path) {
        return next.run(request).await;
    }
    if request.method() != Method::POST {
        return next.run(request).await;
    }
    let (mut parts, body) = request.into_parts();
    let Ok(bytes) = to_bytes(body, crate::PLATFORM_PAYLOAD_MAX_BYTES).await else {
        return ApiError::invalid(error_fields::BODY).into_response();
    };
    let caller = match auth::verify_request(&parts.headers, &parts.uri, parts.uri.path(), &bytes) {
        Ok(caller) => caller,
        Err(err) => return err.into_response(),
    };
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let fresh = seen
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert((caller.signer, caller.nonce.clone()), now_secs);
    if !fresh {
        return ApiError::unauthorized(error_fields::NONCE).into_response();
    }
    parts.extensions.insert(caller);
    next.run(Request::from_parts(parts, Body::from(bytes)))
        .await
}
