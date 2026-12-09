//! Delegated CI app publish keys (`lastdb app publish-key {create,list,revoke}`)
//! and single-token codec (`lastdb_pub_v1_...`).

use super::interface_publish::build_publish_payload;
use super::owner_app::record_published_location;
use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::publish_tarball::{sign_publish_payload, upload_source_tarball, TarballSigner};
use super::{print_pretty_json, PublishArgs, PublishKeyCommand};
use app_identity_crypto::{
    sign_delegation, valid_app_id, verify_delegation, PublisherDelegation, SigningKey,
};
use base64::engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD};
use base64::Engine as _;
use lastdb_node::cloud::{app_publisher_signing_key, is_valid_developer_key};
use lastdb_node::profile::endpoints::Environment;
use rand::rngs::OsRng;
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::{self, IsTerminal as _, Read};
use std::path::Path;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

pub(super) const PUBLISH_KEY_PREFIX: &str = "lastdb_pub_v1_";
pub(super) const PUBLISH_KEY_ENV: &str = "LASTDB_PUBLISH_KEY";
const MAX_PUBLISH_KEY_BYTES: u64 = 4096;

#[derive(Serialize, Deserialize, Zeroize, ZeroizeOnDrop)]
#[serde(deny_unknown_fields)]
struct PublishKeyTokenPayload {
    env: String,
    api_key: String,
    publisher_key: String,
    delegate_secret: String,
    root_sig: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    app_id: Option<String>,
}

/// Verified delegated CI publish credential decoded from a `lastdb_pub_v1_...` token.
pub(super) struct ParsedPublishKey {
    pub(super) env: Environment,
    pub(super) api_key: Zeroizing<String>,
    pub(super) publisher_key: String,
    pub(super) delegate_signing_key: SigningKey,
    pub(super) delegation: PublisherDelegation,
}

fn encode_publish_key(
    env: Environment,
    api_key: &str,
    publisher_key: &str,
    delegate_secret: &[u8; 32],
    delegation: &PublisherDelegation,
) -> Result<Zeroizing<String>, String> {
    let payload = PublishKeyTokenPayload {
        env: env.as_str().to_owned(),
        api_key: api_key.to_owned(),
        publisher_key: publisher_key.to_owned(),
        delegate_secret: BASE64.encode(delegate_secret),
        root_sig: delegation.root_sig.clone(),
        app_id: delegation.app_id.clone(),
    };
    let raw_json = Zeroizing::new(
        serde_json::to_vec(&payload).map_err(|_| "failed to serialize CI publish key")?,
    );
    let mut token = Zeroizing::new(String::with_capacity(
        PUBLISH_KEY_PREFIX.len() + raw_json.len().saturating_mul(4) / 3 + 4,
    ));
    token.push_str(PUBLISH_KEY_PREFIX);
    token.push_str(&URL_SAFE_NO_PAD.encode(&*raw_json));
    Ok(token)
}

fn parse_publish_key(raw: &str) -> Result<ParsedPublishKey, String> {
    let trimmed = raw.trim();
    if trimmed.len() as u64 > MAX_PUBLISH_KEY_BYTES {
        return Err("CI publish key exceeds size limit".into());
    }
    let encoded = trimmed
        .strip_prefix(PUBLISH_KEY_PREFIX)
        .ok_or("CI publish key must start with 'lastdb_pub_v1_'")?;
    let json_bytes = Zeroizing::new(
        URL_SAFE_NO_PAD
            .decode(encoded.as_bytes())
            .map_err(|_| "CI publish key is not valid base64url")?,
    );
    let payload: PublishKeyTokenPayload =
        serde_json::from_slice(&json_bytes).map_err(|_| "CI publish key payload is malformed")?;
    let env = Environment::try_from_str(&payload.env)
        .map_err(|_| "CI publish key names an unknown environment")?;
    if !is_valid_developer_key(&payload.api_key) {
        return Err("CI publish key contains an invalid LastDB Cloud API key".into());
    }
    let decoded_secret = Zeroizing::new(
        BASE64
            .decode(payload.delegate_secret.as_bytes())
            .map_err(|_| "CI publish key delegate secret is not valid base64")?,
    );
    let secret_bytes: Zeroizing<[u8; 32]> = decoded_secret
        .as_slice()
        .try_into()
        .map(Zeroizing::new)
        .map_err(|_| "CI publish key delegate secret must be 32 bytes")?;
    let delegate_signing_key = SigningKey::from_bytes(&secret_bytes);
    let delegate_key = BASE64.encode(delegate_signing_key.verifying_key().as_bytes());
    let delegation = PublisherDelegation {
        delegate_key,
        app_id: payload.app_id.clone(),
        root_sig: payload.root_sig.clone(),
    };
    verify_delegation(&payload.publisher_key, &delegation, None)
        .map_err(|e| format!("CI publish key delegation is invalid: {e}"))?;
    Ok(ParsedPublishKey {
        env,
        api_key: Zeroizing::new(payload.api_key.clone()),
        publisher_key: payload.publisher_key.clone(),
        delegate_signing_key,
        delegation,
    })
}

pub(super) fn load_publish_key(
    flag: Option<&str>,
) -> Result<Option<(ParsedPublishKey, &'static str)>, String> {
    if let Some(value) = flag {
        if value == "-" {
            let mut raw = Zeroizing::new(Vec::new());
            io::stdin()
                .lock()
                .take(MAX_PUBLISH_KEY_BYTES + 1)
                .read_to_end(&mut raw)
                .map_err(|_| "failed to read CI publish key from stdin")?;
            if raw.len() as u64 > MAX_PUBLISH_KEY_BYTES {
                return Err("CI publish key exceeds size limit".into());
            }
            let text = std::str::from_utf8(&raw)
                .map_err(|_| "CI publish key on stdin is not valid UTF-8")?;
            if text.trim().is_empty() {
                return Err("CI publish key on stdin is empty".into());
            }
            return Ok(Some((parse_publish_key(text)?, "--publish-key -")));
        }
        if value.trim().is_empty() {
            return Err("--publish-key must not be empty".into());
        }
        return Ok(Some((parse_publish_key(value)?, "--publish-key")));
    }
    if let Ok(env_val) = std::env::var(PUBLISH_KEY_ENV) {
        let raw = Zeroizing::new(env_val);
        if !raw.trim().is_empty() {
            return Ok(Some((parse_publish_key(&raw)?, PUBLISH_KEY_ENV)));
        }
    }
    Ok(None)
}

fn resolve_ci_publish_url(
    input: &PublishArgs,
    ci_key: &ParsedPublishKey,
) -> Result<String, String> {
    let auth = RegistryAuth {
        env: input.env.as_deref(),
        api_key: input.api_key.as_deref(),
        registry_url: input.registry_url.as_deref(),
    };
    if input.key_file.is_some() || publish_credentials::has_explicit_api_key(&auth) {
        return Err(
            "cannot combine LASTDB_PUBLISH_KEY/--publish-key with --key-file, --api-key, or LASTDB_CLOUD_API_KEY"
                .into(),
        );
    }
    if let Some(raw_env) = input.env.as_deref() {
        let flag_env = Environment::try_from_str(raw_env)
            .map_err(|_| "--env must be dev or prod".to_owned())?;
        if flag_env != ci_key.env {
            return Err(format!(
                "CI publish key belongs to {}, but --env targets {}",
                ci_key.env, flag_env
            ));
        }
    } else if let Some(explicit) = Environment::explicit_from_env() {
        if explicit != ci_key.env {
            return Err(format!(
                "CI publish key belongs to {}, but LASTDB_ENV targets {}",
                ci_key.env, explicit
            ));
        }
    }
    let url = publish_credentials::resolve_registry_url(&auth, ci_key.env)?;
    if let Some(url_env) = lastdb_node::profile::endpoints::environment_for_registry_api_url(&url)
        .filter(|&env| env != ci_key.env)
    {
        return Err(format!(
            "CI publish key belongs to {}, but registry URL belongs to {url_env}",
            ci_key.env
        ));
    }
    Ok(url)
}

pub(super) fn send_ci_publish(
    input: &PublishArgs,
    ci_key: &ParsedPublishKey,
    key_source: &str,
) -> Result<(Value, Option<String>), String> {
    let url = resolve_ci_publish_url(input, ci_key)?;
    let mut payload = build_publish_payload(None, input, Some(ci_key.env.as_str()))?;
    if let Some(scoped) = ci_key.delegation.app_id.as_deref() {
        let app_id = payload["app_id"].as_str().unwrap_or_default();
        if app_id != scoped {
            return Err(format!(
                "CI publish key is scoped to app '{scoped}' and cannot publish '{app_id}'"
            ));
        }
    }
    payload["publisher_delegation"] = json!(&ci_key.delegation);
    sign_publish_payload(
        &mut payload,
        &ci_key.publisher_key,
        &ci_key.delegate_signing_key,
    )?;
    let target = RegistryTarget {
        home_env: None,
        target_env: ci_key.env,
        url,
        native_registry: false,
    };
    let signer = TarballSigner {
        publisher_key: &ci_key.publisher_key,
        signing_key: &ci_key.delegate_signing_key,
        delegation: Some(&ci_key.delegation),
    };
    upload_source_tarball(
        &input.manifest,
        &target,
        ci_key.api_key.as_str(),
        key_source,
        &payload,
        &signer,
    )?;
    let mut response = crate::block_on(
        "app publish",
        publish_credentials::post_publish(
            &target.url,
            ci_key.api_key.as_str(),
            key_source,
            &payload,
        ),
    )?;
    let private_note = if response["status"].as_str() == Some("listed") {
        record_published_location(
            &target,
            ci_key.api_key.as_str(),
            key_source,
            &payload,
            &mut response,
        )?
    } else {
        None
    };
    Ok((response, private_note))
}

pub(super) fn run(home: &Path, action: PublishKeyCommand) -> Result<(), String> {
    match action {
        PublishKeyCommand::Create { app, json } => create_key(home, app.as_deref(), json),
        PublishKeyCommand::List { json } => list_keys(home, json),
        PublishKeyCommand::Revoke { prefix, json } => revoke_key(home, &prefix, json),
    }
}

fn create_key(home: &Path, app: Option<&str>, json: bool) -> Result<(), String> {
    if let Some(app_id) = app {
        if !valid_app_id(app_id) {
            return Err("invalid --app id".into());
        }
    }
    let root_key = app_publisher_signing_key(home)?;
    let publisher_key = BASE64.encode(root_key.verifying_key().as_bytes());
    let mut delegate_secret = Zeroizing::new([0u8; 32]);
    OsRng.fill_bytes(delegate_secret.as_mut());
    let delegate_signing = SigningKey::from_bytes(&delegate_secret);
    let delegation = sign_delegation(&root_key, &delegate_signing.verifying_key(), app)?;
    let issued =
        crate::cloud_cmds::issue_bound_developer_key(home, Some(&delegation.delegate_key), app)?;
    let token = encode_publish_key(
        issued.env,
        issued.raw.as_str(),
        &publisher_key,
        &delegate_secret,
        &delegation,
    )?;
    if json {
        print_pretty_json(&json!({
            "ok": true,
            "environment": issued.env.as_str(),
            "prefix": issued.prefix,
            "created_at": issued.created_at,
            "publisher_key": publisher_key,
            "delegate_key": delegation.delegate_key,
            "app_id": app,
            "publish_key": token.as_str(),
        }));
    } else {
        let piped = !io::stdout().is_terminal();
        println!(
            "{}{}",
            if piped { "" } else { "Publish key:   " },
            token.as_str()
        );
        let scope = app.unwrap_or("* (all apps on account)");
        let lines = [
            format!("Prefix:        {}", issued.prefix),
            format!("Environment:   {}", issued.env.as_str()),
            format!("Publisher key: {publisher_key}"),
            format!("Delegate key:  {}", delegation.delegate_key),
            format!("App scope:     {scope}"),
            format!("Created at:    {}", issued.created_at),
            format!(
                "Store Publish key in CI as {PUBLISH_KEY_ENV}; revoke anytime with: lastdb app publish-key revoke {}",
                issued.prefix
            ),
        ];
        for line in lines {
            if piped {
                eprintln!("{line}");
            } else {
                println!("{line}");
            }
        }
    }
    Ok(())
}

fn list_keys(home: &Path, json: bool) -> Result<(), String> {
    let (env, all_keys) = crate::cloud_cmds::list_developer_keys_for_home(home)?;
    let keys: Vec<_> = all_keys
        .into_iter()
        .filter(|row| row.delegate_key.is_some())
        .collect();
    if json {
        print_pretty_json(&json!({
            "ok": true,
            "environment": env.as_str(),
            "keys": keys,
        }));
        return Ok(());
    }
    if keys.is_empty() {
        println!("No delegated CI publish keys.");
        return Ok(());
    }
    for item in &keys {
        let state = if item.is_active { "active" } else { "revoked" };
        let used = item
            .last_used_at
            .map_or_else(|| "never".to_owned(), |ts| ts.to_string());
        let scope = item.app_id.as_deref().unwrap_or("*");
        let delegate = item.delegate_key.as_deref().unwrap_or("-");
        println!(
            "{}\t{state}\tapp={scope}\tdelegate={delegate}\tcreated_at={}\tlast_used_at={used}",
            item.prefix, item.created_at
        );
    }
    Ok(())
}

fn revoke_key(home: &Path, raw_prefix: &str, json: bool) -> Result<(), String> {
    let normalized = crate::cloud_cmds::normalize_developer_key_prefix(
        raw_prefix,
        "lastdb app publish-key list",
    )?;
    let (env, prefix, removed_saved_key) =
        crate::cloud_cmds::revoke_developer_key_for_home(home, &normalized)?;
    if json {
        print_pretty_json(&json!({
            "ok": true,
            "environment": env.as_str(),
            "prefix": prefix,
            "revoked": true,
            "removed_saved_key": removed_saved_key,
        }));
    } else {
        println!("Revoked CI publish key {prefix}.");
    }
    Ok(())
}
