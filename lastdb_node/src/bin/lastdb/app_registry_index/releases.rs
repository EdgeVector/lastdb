//! Versioned catalogues share the registry's pinned key and private-list boundary.

use std::path::Path;

use super::{fetch_url, registry_http_client, validate_channel, IndexLocation, ABSENT};

impl IndexLocation {
    pub(super) fn releases_address(&self, channel: &str, api: u32) -> String {
        let path = format!("{channel}/api/{api}/releases.json");
        match self {
            Self::Url { base, .. } => format!("{base}/{path}"),
            Self::Dir(dir) => dir.join(path).display().to_string(),
        }
    }

    pub(super) async fn fetch_releases(
        &self,
        channel: &str,
        api: u32,
    ) -> Result<(Vec<u8>, Vec<u8>), String> {
        validate_channel(channel)?;
        let address = self.releases_address(channel, api);
        let shown = format!("{} release history", self.describe_interface(channel, api));
        let signature = format!("{address}.sig");
        if matches!(self, Self::Dir(_)) {
            if !Path::new(&address).exists() {
                return Err(format!("{ABSENT}: {shown}"));
            }
            let bytes = std::fs::read(address).map_err(|e| format!("{shown}: {e}"))?;
            let signature =
                std::fs::read(signature).map_err(|e| format!("{shown} signature: {e}"))?;
            return Ok((bytes, signature));
        }
        if !address.starts_with("https://") {
            return Err("registry list URL must use HTTPS".into());
        }
        let client = registry_http_client()?;
        let bytes = fetch_url(client, &address, &shown).await?;
        let signature = fetch_url(client, &signature, &format!("{shown} signature"))
            .await
            .map_err(|e| e.replacen(ABSENT, "registry release signature is missing", 1))?;
        Ok((bytes, signature))
    }
}
