//! Explicit DEV enrollment of an embedded node. Keep the credential inside the home.
use super::Node;
use crate::cloud::{self, CLOUD_CREDENTIALS_FILE};
use crate::offline_home::Directory;
use crate::profile::endpoints::{cloud_api_url_for, Environment};
use lastdb_cloud_api::scalar::AccountId;
use std::sync::Arc;

impl Node {
    /// Register once, only on a node explicitly opened against the configured DEV origin.
    /// An existing connection must already belong to this identity and environment.
    ///
    /// # Errors
    ///
    /// Invalid configuration, mismatched credentials, registration or publication failure.
    pub fn connect_dev(&self) -> Result<(), String> {
        let env = Environment::Dev;
        let url = cloud_api_url_for(env);
        if url.is_empty() || self.relay_url() != Some(url) || !url.starts_with("https://") {
            return Err("open the node with the configured DEV relay".into());
        }
        let guard = self.write_host();
        let host = guard.as_ref().ok_or("the node is closed")?;
        let account =
            AccountId::try_from(host.user_hash.clone()).map_err(|_| "invalid node account")?;
        if let Some(saved) = cloud::load_verified_cloud_credentials(&host.home)? {
            return match saved.connection {
                Some(connection) if saved.env == env && connection.account_id == account => Ok(()),
                _ => Err("the existing connection does not match this DEV identity".into()),
            };
        }
        let directory = Directory::open(&host.home).map_err(|e| e.to_string())?;
        let device = registration_device(&directory)?;
        let pair = Arc::clone(&host.keypair);
        let (key, registered) = super::run_on_worker(self.runtime(), async move {
            cloud::register_native_device(env, &pair, &device).await
        })?;
        if registered != account.as_str() {
            return Err("registration identity mismatch".into());
        }
        let bytes = cloud::encode_connected_credentials(env, &account, key, None)?;
        directory
            .publish(CLOUD_CREDENTIALS_FILE, None, &bytes)
            .map_err(|_| "registered but could not save the connection".to_owned())
    }
}

fn registration_device(directory: &Directory) -> Result<String, String> {
    let name = disk_format::layout::NATIVE_BACKUP_DEVICE_ID_FILE;
    if let Some(bytes) = directory.read(name).map_err(|e| e.to_string())? {
        let text = std::str::from_utf8(&bytes).map_err(|_| "invalid registration device")?;
        let id = uuid::Uuid::parse_str(text).map_err(|_| "invalid registration device")?;
        if id.get_version() != Some(uuid::Version::Random) || id.to_string() != text {
            return Err("invalid registration device".into());
        }
        return Ok(text.to_owned());
    }
    let id = uuid::Uuid::new_v4().to_string();
    directory
        .publish(name, None, id.as_bytes())
        .map_err(|e| e.to_string())?;
    Ok(id)
}
