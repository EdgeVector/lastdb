//! The registry refusal that names an app this account does not own.

/// The registry's typed answer for an app that is not this account's: the refusal code
/// `app_not_found`. Returns the app id, the last segment of the request path.
pub(super) fn app_not_found<'a>(
    refusal: &lastdb_cloud_api::decode::CloudReplyError,
    endpoint: &'a reqwest::Url,
) -> Option<&'a str> {
    if refusal.code() != Some(lastdb_cloud_api::error::CloudErrorCode::AppNotFound) {
        return None;
    }
    endpoint.path_segments()?.next_back()
}
