//! Always-on request authentication, nonce replay detection, and optional `--refuse-first`
//! retryable 429 injection for protocol routes.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use mutation_log::NodeKey;
use relay_protocol::{error_fields, Route, NONCE_RETENTION_SECS};

use crate::auth;
use crate::error::ApiError;
use crate::request_log::route_of;

const MAX_NONCES: usize = 16_384;

#[derive(Default)]
struct SeenNonces {
    order: VecDeque<((NodeKey, String), u64)>,
    set: HashSet<(NodeKey, String)>,
}

impl SeenNonces {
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

pub(crate) struct Refusals {
    /// Route to the field of the refusal it still owes (`--refuse-first`).
    owed: Mutex<HashMap<String, String>>,
    /// Nonces seen on authenticated requests: a replayed nonce is always 401, as on LastDB Cloud.
    nonces: Mutex<SeenNonces>,
}

impl Refusals {
    pub(crate) fn parse(specs: &[String]) -> Result<Arc<Self>, String> {
        let mut owed = HashMap::new();
        for spec in specs {
            let (route, field) = spec
                .split_once('=')
                .filter(|(route, field)| !route.is_empty() && !field.is_empty())
                .ok_or_else(|| format!("--refuse-first {spec:?} is not ROUTE=FIELD"))?;
            owed.insert(route.to_owned(), field.to_owned());
        }
        Ok(Arc::new(Self {
            owed: Mutex::new(owed),
            nonces: Mutex::new(SeenNonces::default()),
        }))
    }
}

/// Authenticate every `POST` to a protocol route once, enforce nonce uniqueness, apply any
/// configured `--refuse-first` 429, and attach [`auth::Caller`] to request extensions.
pub(crate) async fn auth_and_refuse(
    State(refusals): State<Arc<Refusals>>,
    request: Request,
    next: Next,
) -> Response {
    let served = crate::protocols::served(request.uri().path());
    if request.method() != Method::POST || served.is_none() {
        return next.run(request).await;
    }
    let (mut parts, body) = request.into_parts();
    let Ok(bytes) = to_bytes(body, crate::PLATFORM_PAYLOAD_MAX_BYTES).await else {
        return ApiError::invalid(error_fields::BODY).into_response();
    };
    let caller = match auth::verify_request(&parts.headers, parts.uri.path(), &bytes) {
        Ok(caller) => caller,
        Err(err) => return err.into_response(),
    };
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let fresh = refusals
        .nonces
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert((caller.node_key, caller.nonce.clone()), now_secs);
    if !fresh {
        return ApiError::unauthorized(error_fields::NONCE).into_response();
    }
    let field = refusals
        .owed
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&route_of(parts.uri.path()));
    if let Some(field) = field {
        return ApiError::rate_limited(field).into_response();
    }
    if let Some((
        protocol @ (crate::protocols::Served::V3 | crate::protocols::Served::V4),
        Route::LogAppend,
    )) = served
    {
        if let Err(refused) = crate::protocols::check_append(protocol, &bytes) {
            return refused.into_response();
        }
    }
    parts.extensions.insert(caller);
    let bytes = match served {
        Some((
            served @ (crate::protocols::Served::V1
            | crate::protocols::Served::V2
            | crate::protocols::Served::V3),
            Route::LogAppend,
        )) => match crate::protocols::append_body(served, bytes.into()) {
            Ok(body) => body,
            Err(err) => return err.into_response(),
        },
        _ => bytes.into(),
    };
    next.run(Request::from_parts(parts, Body::from(bytes)))
        .await
}
