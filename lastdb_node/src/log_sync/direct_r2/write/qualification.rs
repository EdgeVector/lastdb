//! The separate, operator-scoped qualification run must stay within its approved
//! destination. These checks are never used to select an upload URL for a node.

use super::{endpoint, DirectWriter, SigningKey, Upload, Url, WriteBegin, WriteCondition};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use std::collections::BTreeSet;

#[derive(Clone)]
pub(super) struct ProofScope(Url);

impl DirectWriter {
    pub(in crate::log_sync) fn for_proof(
        relay: &str,
        bucket: &str,
        signing_key: SigningKey,
    ) -> Result<Self, String> {
        let bucket = endpoint(bucket)?;
        if bucket.path().trim_matches('/').split('/').count() != 1
            || bucket.path().trim_matches('/').is_empty()
        {
            return Err("direct R2 proof requires one exact bucket path".into());
        }
        let mut writer = Self::new(relay, signing_key)?;
        writer.proof = Some(ProofScope(bucket));
        Ok(writer)
    }
}

impl ProofScope {
    pub(super) fn check(
        &self,
        upload: &Upload,
        begin: &WriteBegin,
        checksum: &[u8],
    ) -> Result<(), String> {
        let url = Url::parse(&upload.url).map_err(|_| "invalid direct R2 PUT target")?;
        let key = begin
            .target
            .key_at(&begin.owner_locator, begin.prefix.as_deref())?;
        let path = format!("{}/{}", self.0.path().trim_end_matches('/'), key.as_str());
        if url.origin() != self.0.origin() || url.path() != path {
            return Err("direct R2 lease points outside its exact object".into());
        }
        validate_lease(&url, upload, begin, &STANDARD.encode(checksum))
    }
}

pub(super) fn validate_lease(
    url: &Url,
    upload: &Upload,
    begin: &WriteBegin,
    checksum: &str,
) -> Result<(), String> {
    let mut header_names = BTreeSet::new();
    if !upload
        .headers
        .keys()
        .all(|name| header_names.insert(name.to_ascii_lowercase()))
    {
        return Err("direct R2 lease repeats a signed request header".into());
    }
    let header = |name: &str| {
        upload
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };
    let (condition, valid_condition) = match &begin.condition {
        WriteCondition::CreateOnly => (
            "if-none-match",
            header("if-none-match") == Some("*") && header("if-match").is_none(),
        ),
        WriteCondition::MatchEtag { etag } => (
            "if-match",
            header("if-match") == Some(etag.as_str()) && header("if-none-match").is_none(),
        ),
    };
    let mut signed = url
        .query_pairs()
        .filter(|(name, _)| name == "X-Amz-SignedHeaders");
    let (_, signed_headers) = signed
        .next()
        .ok_or("direct R2 lease has no signed header list")?;
    let bound = signed.next().is_none()
        && ["content-length", "x-amz-checksum-sha256", condition]
            .iter()
            .all(|name| signed_headers.split(';').any(|signed| signed == *name));
    if !bound
        || !valid_condition
        || header("content-length").and_then(|value| value.parse::<u64>().ok()) != Some(begin.bytes)
        || header("x-amz-checksum-sha256") != Some(checksum)
    {
        return Err(
            "direct R2 lease does not bind the requested length, digest and condition".into(),
        );
    }
    Ok(())
}
