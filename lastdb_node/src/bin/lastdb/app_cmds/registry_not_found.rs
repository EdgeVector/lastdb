//! Registry HTTP 404 that names an app this account does not own.

/// The registry's typed answer for an app that is not this account's: HTTP 404 with the
/// code `app_not_found`. Returns the app id, the last segment of the request path.
pub(super) fn app_not_found<'a>(
    code: u16,
    bytes: &[u8],
    endpoint: &'a reqwest::Url,
) -> Option<&'a str> {
    let typed = code == 404
        && serde_json::from_slice::<lastdb_cloud_api::auth::CloudApiError>(bytes)
            .ok()
            .is_some_and(|body| body.code.as_deref() == Some("app_not_found"));
    if !typed {
        return None;
    }
    endpoint.path_segments()?.next_back()
}
