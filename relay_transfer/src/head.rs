//! The head of an answer to a presigned GET.

use reqwest::header::CONTENT_RANGE;
use reqwest::StatusCode;

/// The head of an answer, as the downloader judges it.
pub(crate) struct Head {
    pub(crate) status: StatusCode,
    /// The answer came from the URL that was asked, so no redirect moved it.
    pub(crate) same_url: bool,
    pub(crate) content_range: String,
}

impl Head {
    pub(crate) fn of(response: &reqwest::Response, url: &str) -> Self {
        Self {
            status: response.status(),
            same_url: reqwest::Url::parse(url).ok().as_ref() == Some(response.url()),
            content_range: response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_owned(),
        }
    }
}

/// The first byte of a `Content-Range: bytes <start>-<end>/<total>` value.
pub(crate) fn range_start(value: &str) -> Option<u64> {
    let (start, _) = value.trim().strip_prefix("bytes ")?.split_once('-')?;
    start.trim().parse().ok()
}
