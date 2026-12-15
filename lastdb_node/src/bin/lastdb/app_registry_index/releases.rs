//! Versioned catalogues share the registry's pinned key and private-list boundary.

use std::path::Path;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_cloud_api::registry::{SignedInterfaceListEnvelope, MAX_SIGNED_INDEX_OBJECT_BYTES};

use super::{fetch_url_capped, registry_http_client, validate_channel, IndexLocation, ABSENT};

impl IndexLocation {
    pub(super) fn releases_address(&self, channel: &str, api: u32) -> Result<String, String> {
        let path = lastdb_cloud_api::registry::release_bundle_path(channel, api);
        match self {
            Self::Url { base, .. } => {
                let base = lastdb_node::profile::endpoints::registry_list_request_base(base)?;
                Ok(format!("{base}/{path}"))
            }
            Self::Dir(dir) => Ok(dir.join(path).display().to_string()),
        }
    }

    pub(super) async fn fetch_releases(
        &self,
        channel: &str,
        api: u32,
    ) -> Result<(Vec<u8>, Vec<u8>), String> {
        validate_channel(channel)?;
        let address = self.releases_address(channel, api)?;
        let shown = format!("{} release history", self.describe_interface(channel, api));
        let encoded = if matches!(self, Self::Dir(_)) {
            if !Path::new(&address).exists() {
                return Err(format!("{ABSENT}: {shown}"));
            }
            if std::fs::metadata(&address)
                .map_err(|e| format!("{shown}: {e}"))?
                .len()
                > MAX_SIGNED_INDEX_OBJECT_BYTES as u64
            {
                return Err("signed release catalogue exceeds 3 MiB".into());
            }
            std::fs::read(address).map_err(|e| format!("{shown}: {e}"))?
        } else {
            if !address.starts_with("https://") {
                return Err("registry list URL must use HTTPS".into());
            }
            fetch_url_capped(
                registry_http_client()?,
                &address,
                &shown,
                MAX_SIGNED_INDEX_OBJECT_BYTES as u64,
            )
            .await?
        };
        let bundle: SignedInterfaceListEnvelope = serde_json::from_slice(&encoded)
            .map_err(|e| format!("invalid signed release catalogue: {e}"))?;
        let bytes = BASE64
            .decode(bundle.payload)
            .map_err(|_| "release catalogue payload is not base64")?;
        let signature = serde_json::to_vec(&bundle.signature).map_err(|e| e.to_string())?;
        Ok((bytes, signature))
    }
}
