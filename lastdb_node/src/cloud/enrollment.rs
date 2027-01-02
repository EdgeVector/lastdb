//! Home identity key loading, recovery-phrase derivation, environment pinning, and device enrollment.
use super::{load_saved_credentials, SavedConnection, SavedCredentials};
use crate::cloud_backup_client::{build_shared_http_client, https, read_bounded_bytes};
use crate::profile::endpoints::{self, cloud_api_url_for, Environment};
use crate::profile::user_hash_from_pubkey;
use app_identity_crypto::{valid_app_id, SigningKey};
use fold_db::security::Ed25519KeyPair;
use hkdf::Hkdf;
use lastdb_cloud_api::scalar::{AccountId, Id};
use rand::RngCore;
use sha2::Sha256;
use std::path::Path;
use std::time::Duration;
use zeroize::Zeroizing;

const JOIN_ROUTE_HEADER: &str = "X-LastDB-Join-Route";
const ORIGIN_APP_HEADER: &str = "X-LastDB-Origin-App";

pub struct VerifiedHomeCredentials {
    pub env: Environment,
    pub api_url: &'static str,
    pub api_key: Zeroizing<String>,
    pub(crate) connection: Option<SavedConnection>,
    pub expected_account_id: Option<String>,
}

impl VerifiedHomeCredentials {
    /// Register a native device for a home, sending pre-connect app attribution headers when an
    /// eligible public third-party app was installed before connecting to LastDB Cloud.
    pub async fn register_home_device(
        environment: Environment,
        keypair: &Ed25519KeyPair,
        device_id: &str,
        origin_app: Option<&str>,
    ) -> Result<(String, String), String> {
        register_device_with_origin(environment, keypair, device_id, origin_app).await
    }
}

fn load_home_account_id(home: &Path) -> Result<Option<String>, String> {
    load_home_keypair(home)?
        .map(|pair| user_hash_from_pubkey(&pair.public_key_base64()))
        .transpose()
}

pub fn load_verified_cloud_credentials(
    home: &Path,
) -> Result<Option<VerifiedHomeCredentials>, String> {
    let Some(creds) = load_saved_credentials(home)? else {
        return Ok(None);
    };
    let env = endpoints::environment_for_cloud_api_url(&creds.api_url)
        .ok_or("saved cloud credentials do not match a configured LastDB Cloud environment")?;
    let expected_account_id = load_home_account_id(home)?;
    if let Some(conn) = &creds.connection {
        if conn.environment != env.as_str() {
            return Err("saved cloud connection environment does not match credentials URL".into());
        }
        if let Some(expected) = &expected_account_id {
            if conn.account_id.as_str() != expected {
                return Err(
                    "saved cloud connection account does not match this home's identity.key".into(),
                );
            }
        }
    }
    Ok(Some(VerifiedHomeCredentials {
        env,
        api_url: cloud_api_url_for(env),
        api_key: creds.api_key,
        connection: creds.connection,
        expected_account_id,
    }))
}

/// Recover the stable, domain-separated publisher signing key for a LastDB account.
pub fn app_publisher_signing_key(home: &Path) -> Result<SigningKey, String> {
    let pair =
        load_home_keypair(home)?.ok_or("connect a native LastDB home before publishing an app")?;
    let account_seed = Zeroizing::new(pair.secret_key_bytes());
    let mut seed = Zeroizing::new([0; 32]);
    Hkdf::<Sha256>::new(None, account_seed.as_ref())
        .expand(disk_format::crypto::APP_PUBLISHER_KEY_INFO, seed.as_mut())
        .map_err(|_| "cannot derive the app publisher signing key")?;
    Ok(SigningKey::from_bytes(&seed))
}

/// The device id of a credentials-only home rebuilt from an identity seed. It is derived
/// from the seed, so every rebuild of one identity registers as the same device and LastDB Cloud
/// replaces that device's earlier key. A random id left one more live device key per rebuild.
pub fn recovery_device_id(identity_seed: &[u8; 32]) -> Result<String, String> {
    let mut bytes = [0; 16];
    Hkdf::<Sha256>::new(None, identity_seed)
        .expand(
            disk_format::crypto::CREDENTIALS_RECOVERY_DEVICE_ID_INFO,
            &mut bytes,
        )
        .map_err(|_| "cannot derive the recovery device ID")?;
    Ok(uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string())
}

fn load_home_keypair(home: &Path) -> Result<Option<Ed25519KeyPair>, String> {
    crate::offline_home::read_home_identity_seed(home)?
        .map(|seed| {
            Ed25519KeyPair::from_secret_key(seed.as_ref())
                .map_err(|_| "invalid home identity.key".into())
        })
        .transpose()
}

pub fn seed_from_phrase(words: &str) -> Result<[u8; 32], String> {
    portable_formats::recovery::seed(words)
        .map(|seed| *seed)
        .map_err(|_| "Invalid recovery phrase".to_string())
}

pub fn account_from_phrase(phrase: &str) -> Result<AccountId, String> {
    let seed = Zeroizing::new(seed_from_phrase(phrase).map_err(|_| "invalid recovery phrase")?);
    let pair =
        Ed25519KeyPair::from_secret_key(seed.as_ref()).map_err(|_| "invalid recovery identity")?;
    let hash = user_hash_from_pubkey(&pair.public_key_base64())?;
    AccountId::try_from(hash).map_err(|_| "invalid recovery account".into())
}

#[cfg(not(any(feature = "embedded", target_os = "ios")))]
fn credentials_environment(home: &Path) -> Option<Environment> {
    load_verified_cloud_credentials(home)
        .ok()
        .flatten()
        .map(|creds| creds.env)
}

/// Let usage events read the Cloud environment from saved credentials.
/// An embedded node has no usage sender, so this is a no-op there.
pub fn install_usage_credentials_resolver() {
    #[cfg(not(any(feature = "embedded", target_os = "ios")))]
    crate::usage::set_credentials_env_resolver(credentials_environment);
}

/// Pin the process environment from the home's verified LastDB Cloud credentials.
/// Also installs the usage-event credential resolver. `lastdbd` calls this before
/// its daily usage loop, which sends events for the life of the process.
pub fn pin_environment_from_home(home: &Path) {
    install_usage_credentials_resolver();
    let verified = match load_verified_cloud_credentials(home) {
        Ok(Some(c)) => c,
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(target: "lastdb_node::cloud", %error, "saved cloud credentials failed verification; the process environment does not follow the home");
            return;
        }
    };
    let cloud_env = verified.env;
    endpoints::set_home_environment(cloud_env);
    tracing::info!(target: "lastdb_node::cloud", %cloud_env, "process environment follows the home cloud environment");
}

fn build_register_body(
    environment: Environment,
    keypair: &Ed25519KeyPair,
    device_id: &str,
) -> Result<lastdb_cloud_api::auth::CliRegisterRequest, String> {
    let parsed =
        uuid::Uuid::parse_str(device_id).map_err(|_| "invalid native registration device ID")?;
    if parsed.get_version() != Some(uuid::Version::Random) {
        return Err("native registration requires a random UUIDv4 device ID".into());
    }
    let public_key = fold_db::hex::hex_lower(keypair.public_key_bytes());
    let timestamp = chrono::Utc::now().timestamp();
    let mut nonce = [0_u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut nonce);
    let nonce = fold_db::hex::hex_lower(nonce);
    let cloud_environment = match environment {
        Environment::Dev => lastdb_cloud_api::scalar::ShareEnvironment::Dev,
        Environment::Prod => lastdb_cloud_api::scalar::ShareEnvironment::Prod,
    };
    let message = lastdb_cloud_api::auth::register_message(
        &public_key,
        device_id,
        cloud_environment,
        timestamp,
        &nonce,
    );
    let signature = fold_db::security::KeyUtils::signature_to_base64(
        &keypair.sign(&lastdb_cloud_api::auth::register_signed_bytes(&message)),
    );
    Ok(lastdb_cloud_api::auth::CliRegisterRequest {
        public_key,
        device_id: device_id.to_owned(),
        environment: cloud_environment,
        timestamp,
        nonce,
        signature,
    })
}

pub async fn register_native_device(
    environment: Environment,
    keypair: &Ed25519KeyPair,
    device_id: &str,
) -> Result<(String, String), String> {
    register_device_with_origin(environment, keypair, device_id, None).await
}

async fn register_device_with_origin(
    environment: Environment,
    keypair: &Ed25519KeyPair,
    device_id: &str,
    origin_app: Option<&str>,
) -> Result<(String, String), String> {
    let body = build_register_body(environment, keypair, device_id)?;
    let idempotency_key = super::new_idempotency_key();
    let base = cloud_api_url_for(environment);
    if base.is_empty() {
        return Err(endpoints::dev_setting_not_configured(
            environment,
            "LastDB Cloud API URL",
        ));
    }
    let url = https(&format!(
        "{base}{}",
        lastdb_cloud_api::auth::CLI_REGISTER_PATH
    ))
    .map_err(|_| "Invalid LastDB Cloud API URL for register".to_owned())?;
    let expected = user_hash_from_pubkey(&keypair.public_key_base64())
        .map_err(|_| "Cannot derive native account identity".to_owned())?;
    let valid_origin = origin_app.map(str::trim).filter(|id| {
        valid_app_id(id)
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    });
    let mut req = build_shared_http_client()
        .map_err(|_| "cannot construct native registration client")?
        .post(url.clone())
        .timeout(Duration::from_secs(30))
        .header(
            lastdb_cloud_api::auth::IDEMPOTENCY_KEY_HEADER,
            idempotency_key,
        );
    req = if let Some(app_id) = valid_origin {
        req.header(JOIN_ROUTE_HEADER, "app")
            .header(ORIGIN_APP_HEADER, app_id)
    } else {
        req.header(JOIN_ROUTE_HEADER, "cli")
    };
    let resp = req.json(&body).send().await.map_err(|e| {
        format!(
            "native registration request failed: {}",
            crate::net_error::describe(&e, url.as_str())
        )
    })?;
    if resp.status().is_redirection() || resp.url() != &url {
        return Err("native registration redirected".into());
    }
    let status = resp.status().as_u16();
    let bytes = read_bounded_bytes(resp, lastdb_cloud_api::auth::MAX_AUTH_JSON_BYTES as u64)
        .await
        .map_err(|_| "cannot read native registration response")?;
    let parsed = lastdb_cloud_api::decode::decode_json_reply::<
        lastdb_cloud_api::route::CliRegisterRoute,
    >(status, &bytes)
    .map_err(|refusal| {
        super::describe_cloud_refusal(&format!("native registration ({environment})"), &refusal)
    })?;
    let nonempty = |raw: String, name: &str| {
        Some(raw)
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| format!("Register response missing nonempty {name}"))
    };
    let (api_key, account_id) = (
        nonempty(parsed.api_key, "api_key")?,
        nonempty(parsed.account_id, "account_id")?,
    );
    if !lastdb_cloud_api::auth::is_api_key(&api_key) {
        return Err("Register returned an invalid API key".into());
    }
    (account_id == expected)
        .then_some((api_key, account_id))
        .ok_or_else(|| "Register returned credentials for another signed account".into())
}

pub fn canonical_backup_endpoint(env: Environment) -> Result<String, String> {
    let url = cloud_api_url_for(env);
    if url.is_empty() {
        return Err(crate::profile::endpoints::dev_setting_not_configured(
            env,
            "LastDB Cloud API URL",
        ));
    }
    crate::cloud_backup_client::canonical_backup_endpoint(url).map_err(|e| e.to_string())
}

pub fn encode_connected_credentials(
    env: Environment,
    account_id: &AccountId,
    api_key: String,
    existing_home: Option<Id>,
) -> Result<Zeroizing<Vec<u8>>, String> {
    let endpoint = canonical_backup_endpoint(env)?;
    let source_home = if let Some(id) = existing_home {
        id
    } else {
        fresh_connection_home_id()?
    };
    let mut creds = SavedCredentials::new(cloud_api_url_for(env), api_key);
    creds.connection = Some(SavedConnection {
        account_id: account_id.clone(),
        source_home,
        environment: env.as_str().to_owned(),
        endpoint,
    });
    creds
        .to_json()
        .map_err(|_| "cannot encode cloud credentials".into())
}

fn fresh_connection_home_id() -> Result<Id, String> {
    for _ in 0..8 {
        let mut seed = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut seed);
        let key = app_identity_crypto::SigningKey::from_bytes(&seed);
        let hex = app_identity_crypto::hex_lower(&key.verifying_key().to_bytes());
        if let Ok(id) = Id::try_from(hex) {
            return Ok(id);
        }
    }
    Err("cannot name this home".to_owned())
}
