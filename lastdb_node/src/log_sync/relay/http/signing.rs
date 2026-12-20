use app_identity_crypto::{hex_lower, SigningKey};
use relay_protocol::{sign_request_headers_with_file, SignInput};

#[cfg(feature = "direct-r2-dev")]
pub(in crate::log_sync) fn sign_headers(
    key: &SigningKey,
    signer: &str,
    host: &str,
    database_id: &str,
    path: &str,
    body: &[u8],
) -> [(&'static str, String); 7] {
    with_file(key, signer, host, database_id, path, body, None)
}

pub(super) fn with_file(
    key: &SigningKey,
    signer: &str,
    host: &str,
    database_id: &str,
    path: &str,
    body: &[u8],
    file_name: Option<&str>,
) -> [(&'static str, String); 7] {
    let issued_at_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let nonce = hex_lower(&rand_32());
    sign_request_headers_with_file(
        key,
        &SignInput {
            signer,
            host,
            database_id,
            path,
            body,
            issued_at_secs,
            nonce: &nonce,
        },
        file_name,
    )
}

fn rand_32() -> [u8; 32] {
    use rand::RngCore;
    let mut out = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut out);
    out
}
