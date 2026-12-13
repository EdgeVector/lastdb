//! Native backup home initialization, self-serve cloud enrollment, and existing connections.
use super::enrollment_home::{resolve_existing_home_path, FreshHome, PreparedHome, PENDING_FILE};
use super::{
    print_backup, print_connect_guidance, read_stdin_no_control, wake_and_check_restart,
    BackupConnectArgs, BackupInitArgs,
};
use lastdb_cloud_api::scalar::{AccountId, Id};
use fold_db::security::Ed25519KeyPair;
use lastdb_api::cli::cloud::{
    CloudBackupInitJson, CloudConnectExistingJson, CloudConnectJson, BACKUP_INIT_SCHEMA,
    CLOUD_CONNECT_SCHEMA,
};
use lastdb_node::cloud::{
    register_native_device, SavedConnection, SavedCredentials, CLOUD_CREDENTIALS_FILE,
};
use lastdb_node::host::{user_hash_from_pubkey, IDENTITY_KEY_FILE};
use lastdb_node::offline_home::Directory;
use lastdb_node::profile::endpoints::{cloud_api_url_for, Environment};
use rand::RngCore;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

pub(super) const PHRASE_FILE: &str = disk_format::layout::RECOVERY_PHRASE_FILE;

pub(super) fn run_init(data_dir: Option<&Path>, args: &BackupInitArgs) -> Result<(), String> {
    if data_dir.is_some() {
        return Err("native backup init uses --into without --data-dir".into());
    }
    let env = Environment::try_from_str(&args.env)
        .map_err(|_| "native backup init environment must be dev or prod")?;
    let into = lastdb_node::profile::paths::expand_tilde_path(&args.into)?;
    let phrase_out = lastdb_node::profile::paths::expand_tilde_path(&args.recovery_phrase_out)?;
    initialize(&into, &phrase_out, env, args.json)
}

fn resolve_connect_env(args: &BackupConnectArgs) -> Result<Environment, String> {
    let cli_env = match (args.dev, args.env.as_deref()) {
        (true, None) | (false, Some("dev")) => Some(Environment::Dev),
        (false, Some("prod")) => Some(Environment::Prod),
        (false, None) => None,
        _ => return Err("cloud connect requires --env <dev|prod> or --dev".into()),
    };
    if let Some(env) = cli_env.or_else(Environment::explicit_from_env) {
        return Ok(env);
    }
    if args.existing {
        return Err("existing connection requires --env <dev|prod> or LASTDB_ENV".into());
    }
    Ok(Environment::Prod)
}

pub(super) fn run_connect(
    data_dir: Option<PathBuf>,
    args: &BackupConnectArgs,
) -> Result<(), String> {
    let data_dir_explicit = data_dir.is_some();
    if args.existing {
        if !args.api_key_stdin || args.dev {
            return Err(
                "existing connection requires only an environment and API key stdin".into(),
            );
        }
        let env = resolve_connect_env(args)?;
        let home = lastdb_node::host::resolve_home(data_dir)?;
        return connect_existing(
            &home,
            data_dir_explicit,
            env,
            args.expected_user_hash.as_deref(),
            args.json,
        );
    }
    if args.api_key_stdin || args.expected_user_hash.is_some() {
        return Err("cloud connect requires --env <dev|prod> or --dev".into());
    }
    let env = resolve_connect_env(args)?;
    let home = lastdb_node::host::resolve_home(data_dir)?;
    connect(&home, data_dir_explicit, env, args.json)
}

fn initialize(
    destination: &Path,
    phrase_path: &Path,
    env: Environment,
    json: bool,
) -> Result<(), String> {
    if phrase_path != destination.join(PHRASE_FILE) {
        return Err("--recovery-phrase-out must name <into>/recovery-phrase.txt".into());
    }
    let target = FreshHome::preflight_empty(destination)?;
    let pair = Ed25519KeyPair::generate().map_err(|_| "cannot create fresh native identity")?;
    let seed = Zeroizing::new(pair.secret_key_bytes());
    let phrase = Zeroizing::new(
        bip39::Mnemonic::from_entropy(seed.as_ref())
            .map_err(|_| "cannot encode fresh native recovery phrase")?
            .to_string(),
    );
    let account = user_hash_from_pubkey(&pair.public_key_base64())?;
    let mut target = target.create()?;
    target.write(IDENTITY_KEY_FILE, seed.as_ref())?;
    target.write(PHRASE_FILE, phrase.as_bytes())?;
    target.commit()?;
    print_backup(
        &CloudBackupInitJson {
            schema: BACKUP_INIT_SCHEMA.to_owned(),
            ok: true,
            environment: env.as_str().to_owned(),
            account_id: account,
            home: destination.to_string_lossy().into_owned(),
            recovery_phrase_file: phrase_path.to_string_lossy().into_owned(),
            cloud_sync_off: true,
            local_store_opened: false,
            network_request: false,
            identity_seed_output: false,
            recovery_phrase_output: false,
        },
        json,
    )
}

pub(super) fn canonical_backup_endpoint(env: Environment) -> Result<String, String> {
    let url = cloud_api_url_for(env);
    if url.is_empty() {
        return Err(lastdb_node::profile::endpoints::dev_setting_not_configured(
            env,
            "LastDB Cloud API URL",
        ));
    }
    lastdb_node::cloud_backup_client::canonical_backup_endpoint(url).map_err(|e| e.to_string())
}

pub(super) fn encode_connected_credentials(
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

fn account_from_seed_bytes(seed: &[u8]) -> Result<(Ed25519KeyPair, AccountId), String> {
    let pair = Ed25519KeyPair::from_secret_key(seed).map_err(|_| "invalid native identity")?;
    let account_id = AccountId::try_from(user_hash_from_pubkey(&pair.public_key_base64())?)
        .map_err(|_| "invalid native account identity".to_owned())?;
    Ok((pair, account_id))
}

pub(super) fn daemon_socket(data_dir_explicit: bool, home: &Path) -> PathBuf {
    (!data_dir_explicit)
        .then(|| std::env::var_os(lastdb_api::limits::sockets::SOCKET_RULE.path_env))
        .flatten()
        .filter(|value| !value.is_empty())
        .and_then(|value| lastdb_node::profile::paths::expand_tilde_path(value).ok())
        .unwrap_or_else(|| lastdb_node::lastdb_uds::socket_path(home))
}

pub(super) fn poke_running_daemon(data_dir_explicit: bool, home: &Path) {
    let socket = daemon_socket(data_dir_explicit, home);
    let _ = crate::uds_client::Client::at(socket)
        .timeout(std::time::Duration::from_millis(500))
        .get::<lastdb_api::route::CloudWakeRoute>();
}

fn connect(
    home: &Path,
    data_dir_explicit: bool,
    env: Environment,
    json: bool,
) -> Result<(), String> {
    let resolved = resolve_existing_home_path(home)?;
    let home = resolved.as_path();
    let dir = PreparedHome::open(home)?;
    let seed = dir.seed()?;
    let (pair, account_id) = account_from_seed_bytes(seed.as_ref())?;
    let emit = |registered: bool, api_key: Option<Zeroizing<String>>| -> Result<(), String> {
        let restart_required = wake_and_check_restart(data_dir_explicit, home);
        lastdb_node::log_sync::request_wake(home);
        let payment = prod_payment_guidance(env, &account_id, api_key, json);
        let out = CloudConnectJson {
            schema: CLOUD_CONNECT_SCHEMA.to_owned(),
            ok: true,
            environment: env.as_str().to_owned(),
            account_id: account_id.as_str().to_owned(),
            home: home.to_string_lossy().into_owned(),
            credential_file: CLOUD_CREDENTIALS_FILE.to_owned(),
            cloud_sync_off: false,
            local_store_opened: false,
            local_store_read_only: false,
            database_writer_opened: false,
            registration_attempted: registered,
            credentials_saved: true,
            api_key_output: false,
            restored_home: false,
            automatic_backup_enabled: !restart_required,
            restart_required: restart_required.then_some(true),
            subscription_status: payment.subscription_status,
            payment_required: payment.payment_required,
            next_step: payment.next_step,
        };
        print_backup(&out, json)?;
        print_connect_guidance(restart_required, json);
        Ok(())
    };
    if dir.finish_saved_credentials(env, &account_id)? {
        let saved_key = lastdb_node::cloud::load_saved_credentials(home)
            .ok()
            .flatten()
            .map(|c| c.api_key);
        return emit(false, saved_key);
    }
    let device_id = dir.device_id()?;
    let fut = register_native_device(env, &pair, &device_id);
    let (api_key, user_hash) = crate::block_on("native enrollment", fut).map_err(|e| {
        if e.contains(lastdb_node::net_error::REQUEST_NOT_SENT) {
            // The request never left this machine, so nothing was registered.
            e
        } else {
            format!("{e}; registration may have committed; retry only by an explicit request")
        }
    })?;
    if user_hash != account_id.as_str()
        || dir.seed()?.as_ref() != seed.as_ref()
        || dir.device_id()? != device_id
    {
        return Err("native enrollment identity changed; registration may have committed".into());
    }
    let probe_key = Zeroizing::new(api_key.clone());
    let creds = encode_connected_credentials(env, &account_id, api_key, None)?;
    dir.write_new(PENDING_FILE, &creds)
        .and_then(|()| dir.publish())
        .map_err(|e| format!("{e}; registration may have committed; retain this home"))?;
    emit(true, Some(probe_key))
}

fn connect_existing(
    home: &Path,
    data_dir_explicit: bool,
    env: Environment,
    expected: Option<&str>,
    json: bool,
) -> Result<(), String> {
    let resolved = resolve_existing_home_path(home)?;
    let home = resolved.as_path();
    let expected = expected
        .map(|v| AccountId::try_from(v.to_owned()).map_err(|_| "invalid expected account identity"))
        .transpose()?;
    let api_key = read_stdin_no_control(4096, "existing account API key")?;
    let dir = Directory::open(home).map_err(|e| e.to_string())?;
    let seed = dir.identity_seed()?.ok_or("missing home identity")?;
    let (_, account_id) = account_from_seed_bytes(seed.as_ref())?;
    if expected.as_ref().is_some_and(|id| id != &account_id) {
        return Err("expected account identity does not match this home".into());
    }
    let (api_url, endpoint) = (cloud_api_url_for(env), canonical_backup_endpoint(env)?);
    let prev = dir
        .read(CLOUD_CREDENTIALS_FILE)
        .map_err(|e| e.to_string())?;
    let existing_home = if let Some(bytes) = &prev {
        let saved =
            SavedCredentials::parse(bytes).map_err(|_| "invalid source cloud credentials")?;
        if saved.api_url != api_url || saved.api_key.as_str() != api_key.as_str() {
            return Err("saved cloud credentials do not match this connection".into());
        }
        if let Some(conn) = &saved.connection {
            if conn.account_id != account_id
                || conn.environment != env.as_str()
                || conn.endpoint != endpoint
            {
                return Err("saved cloud connection does not match this account".into());
            }
        }
        saved.connection.map(|c| c.source_home)
    } else {
        None
    };
    let encoded =
        encode_connected_credentials(env, &account_id, api_key.as_str().to_owned(), existing_home)?;
    dir.publish(
        CLOUD_CREDENTIALS_FILE,
        prev.as_deref().map(Vec::as_slice),
        &encoded,
    )
    .map_err(|e| e.to_string())?;
    let restart_required = wake_and_check_restart(data_dir_explicit, home);
    lastdb_node::log_sync::request_wake(home);
    let payment = prod_payment_guidance(env, &account_id, Some(api_key), json);
    let out = CloudConnectExistingJson {
        ok: true,
        environment: env.as_str().to_owned(),
        account_id: account_id.as_str().to_owned(),
        credentials_saved: true,
        registration_attempted: false,
        automatic_backup_enabled: !restart_required,
        restart_required: restart_required.then_some(true),
        subscription_status: payment.subscription_status,
        payment_required: payment.payment_required,
        next_step: payment.next_step,
    };
    print_backup(&out, json)?;
    print_connect_guidance(restart_required, json);
    Ok(())
}

/// The payment fields of a connect output. All absent on a dev connection.
#[derive(Default)]
struct PaymentGuidance {
    subscription_status: Option<String>,
    payment_required: Option<bool>,
    next_step: Option<String>,
}

fn prod_payment_guidance(
    env: Environment,
    account_id: &AccountId,
    api_key: Option<Zeroizing<String>>,
    json: bool,
) -> PaymentGuidance {
    if env != Environment::Prod {
        return PaymentGuidance::default();
    }
    let status = api_key.and_then(|api_key| {
        let session = super::account::CloudSession {
            env,
            api_url: cloud_api_url_for(env),
            api_key,
            expected_account_id: Some(account_id.as_str().to_owned()),
        };
        let (code, body) = crate::block_on(
            "payment status",
            super::account::exchange(
                &session,
                reqwest::Method::GET,
                lastdb_cloud_api::auth::PAYMENTS_STATUS_PATH,
                None::<&()>,
            ),
        )
        .ok()?;
        if !(200..300).contains(&code) {
            return None;
        }
        let parsed: lastdb_cloud_api::auth::PaymentStatusResponse =
            serde_json::from_slice(&body).ok()?;
        if !parsed.ok {
            return None;
        }
        Some((parsed.status.trim().to_owned(), parsed.configured))
    });
    let (sub_status, payment_required) = status.map_or((None, true), |(sub, configured)| {
        let active = !configured || sub == lastdb_cloud_api::auth::PAYMENT_ACTIVE_STATUS;
        (Some(sub), !active)
    });
    if !json && payment_required {
        println!(
            "Note: {} before prod cloud writes can sync.",
            lastdb_node::cloud::PAYMENT_REQUIRED_MESSAGE
        );
    }
    PaymentGuidance {
        subscription_status: sub_status,
        payment_required: Some(payment_required),
        next_step: payment_required.then(|| {
            "run 'lastdb cloud payment checkout' to activate prod cloud writes".to_owned()
        }),
    }
}
