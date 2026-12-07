//! Canonical HTTP/HTTPS URL normalization and PROD endpoint/S3-bucket collision checks.

use reqwest::Url;

pub(super) fn parse_clean_http_url(raw: &str) -> Option<Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut url = Url::parse(trimmed).ok()?;
    if !matches!(url.scheme(), "https" | "http") {
        return None;
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    if host.is_empty() {
        return None;
    }
    if url.host_str() != Some(host.as_str()) {
        url.set_host(Some(&host)).ok()?;
    }
    Some(url)
}

pub(super) fn normalize_http_url(raw: &str) -> Option<String> {
    let url = parse_clean_http_url(raw)?;
    Some(url.as_str().trim_end_matches('/').to_owned())
}

pub(super) fn validate_https_dev_url(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if !trimmed
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        return Err("not_https");
    }
    let after = trimmed.get(8..).unwrap_or("");
    if after.is_empty() || after.starts_with('/') {
        return Err("missing_host");
    }
    let url = Url::parse(trimmed).map_err(|_| "invalid_url")?;
    if url.scheme() != "https" {
        return Err("not_https");
    }
    let Some(raw_host) = url.host_str() else {
        return Err("missing_host");
    };
    if raw_host.trim_end_matches('.').is_empty() {
        return Err("missing_host");
    }
    normalize_http_url(trimmed).ok_or("invalid_url")
}

pub(super) fn extract_s3_bucket(url: &Url) -> Option<String> {
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    let aws_rest = host.strip_suffix(".amazonaws.com")?;
    if aws_rest == "s3" || aws_rest.starts_with("s3.") || aws_rest.starts_with("s3-") {
        return url
            .path()
            .trim_start_matches('/')
            .split('/')
            .next()
            .filter(|seg| !seg.is_empty())
            .map(str::to_ascii_lowercase);
    }
    if let Some(bucket) = aws_rest.strip_suffix(".s3") {
        return (!bucket.is_empty()).then(|| bucket.to_owned());
    }
    if let Some((bucket, _)) = aws_rest.split_once(".s3.") {
        return (!bucket.is_empty()).then(|| bucket.to_owned());
    }
    if let Some((bucket, _)) = aws_rest.split_once(".s3-") {
        return (!bucket.is_empty()).then(|| bucket.to_owned());
    }
    None
}

pub(super) fn collides_with_prod_urls(candidate: &str, prod_urls: &[&str]) -> bool {
    let Some(cand_url) = parse_clean_http_url(candidate) else {
        return false;
    };
    let cand_norm = cand_url.as_str().trim_end_matches('/');
    let cand_bucket = extract_s3_bucket(&cand_url);

    for prod in prod_urls {
        let Some(prod_url) = parse_clean_http_url(prod) else {
            continue;
        };
        let prod_norm = prod_url.as_str().trim_end_matches('/');
        if cand_norm == prod_norm
            || cand_norm
                .strip_prefix(prod_norm)
                .is_some_and(|rest| rest.starts_with('/'))
            || prod_norm
                .strip_prefix(cand_norm)
                .is_some_and(|rest| rest.starts_with('/'))
        {
            return true;
        }
        let prod_bucket = extract_s3_bucket(&prod_url);
        if let (Some(cb), Some(pb)) = (&cand_bucket, &prod_bucket) {
            if cb == pb {
                return true;
            }
        }
        if prod_bucket.is_none()
            && cand_url.host_str() == prod_url.host_str()
            && cand_url.port_or_known_default() == prod_url.port_or_known_default()
        {
            return true;
        }
    }
    false
}
