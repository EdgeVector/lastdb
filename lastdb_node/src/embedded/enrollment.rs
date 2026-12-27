//! Explicit enrollment of an embedded node on LastDB Cloud. Keep the credential inside the home.
use super::Node;
use crate::cloud::{self, CLOUD_CREDENTIALS_FILE};
use crate::offline_home::Directory;
use crate::profile::endpoints::{cloud_api_url_for, Environment};
use lastdb_cloud_api::scalar::AccountId;
use std::sync::Arc;

impl Node {
    /// Register once on the LastDB Cloud environment this node was explicitly opened against.
    /// This is the registration the `lastdb` command makes: the account is this identity,
    /// and what the account may do follows its plan. An existing connection must already
    /// belong to this identity and environment.
    ///
    /// # Errors
    ///
    /// The relay is not a LastDB Cloud origin, mismatched credentials, registration or
    /// publication failure.
    pub fn connect_cloud(&self) -> Result<(), String> {
        let env =
            cloud_environment(self.relay_url()).ok_or("open the node with a LastDB Cloud relay")?;
        self.connect(env)
    }

    /// [`Self::connect_cloud`], only on a node explicitly opened against the configured DEV
    /// origin. A direct-R2 home may omit the relay URL when the read origin already pinned DEV.
    ///
    /// # Errors
    ///
    /// Invalid configuration, mismatched credentials, registration or publication failure.
    pub fn connect_dev(&self) -> Result<(), String> {
        if cloud_environment(self.relay_url()) == Some(Environment::Dev) {
            return self.connect(Environment::Dev);
        }
        #[cfg(feature = "direct-r2-dev")]
        if self.with_host(|host| Ok(host.direct_r2))?
            && crate::profile::endpoints::Environment::from_env_or_pinned()
                == Some(Environment::Dev)
        {
            return self.connect(Environment::Dev);
        }
        Err("open the node with the configured DEV relay".into())
    }

    fn connect(&self, env: Environment) -> Result<(), String> {
        let guard = self.write_host();
        let host = guard.as_ref().ok_or("the node is closed")?;
        let account =
            AccountId::try_from(host.user_hash.clone()).map_err(|_| "invalid node account")?;
        if let Some(saved) = cloud::load_verified_cloud_credentials(&host.home)? {
            return match saved.connection {
                Some(connection) if saved.env == env && connection.account_id == account => Ok(()),
                _ => Err("the existing connection does not match this identity".into()),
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

/// The LastDB Cloud environment whose API origin is exactly `relay`. HTTPS only.
pub(super) fn cloud_environment(relay: Option<&str>) -> Option<Environment> {
    let relay = relay.filter(|url| url.starts_with("https://"))?;
    [Environment::Prod, Environment::Dev]
        .into_iter()
        .find(|env| cloud_api_url_for(*env) == relay)
}

fn registration_device(directory: &Directory) -> Result<String, String> {
    let name = disk_format::layout::NATIVE_BACKUP_DEVICE_FILE;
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
