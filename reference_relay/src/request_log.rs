//! One stderr line per request: route and status. It never prints a payload, key or signature,
//! so a proof can read it to check what a sync did.

use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;

/// `relay route=attachment/get status=200`.
pub(crate) async fn log_request(request: Request, next: Next) -> Response {
    let route = route_of(request.uri().path());
    let started = std::time::Instant::now();
    let length = request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let response = next.run(request).await;
    let status = response.status().as_u16();
    // An upload says its length and how long it took on a line of its own
    // (`relay upload_bytes=N upload_ms=N`), so a proof can tell one long upload from many short
    // ones. The ordinary line keeps its form.
    if route == "blob/upload" && status == 200 {
        eprintln!(
            "relay upload_bytes={length} upload_ms={}",
            started.elapsed().as_millis()
        );
    }
    eprintln!("relay route={route} status={status}");
    response
}

/// The first two segments after the protocol prefix, so a token or digest is not logged.
pub(crate) fn route_of(path: &str) -> String {
    // The protocol routes and the object-store stand-in behind the presigned URLs
    // (`presign.rs`) share the protocol prefix.
    let rest = path.strip_prefix(relay_protocol::PREFIX).unwrap_or(path);
    rest.split('/').take(2).collect::<Vec<_>>().join("/")
}
