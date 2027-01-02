//! Native backup home initialization, self-serve cloud enrollment, and existing connections.
use super::enrollment_home::{resolve_existing_home_path, FreshHome, PreparedHome, PENDING_FILE};
use super::{
    print_backup, print_connect_guidance, read_stdin_no_control, wake_and_check_restart,
    BackupConnectArgs, BackupInitArgs,
};
use fold_db::security::Ed25519KeyPair;
use lastdb_api::cli::cloud::{
    CloudBackupInitJson, CloudConnectExistingJson, CloudConnectJson, BACKUP_INIT_SCHEMA,
    CLOUD_CONNECT_SCHEMA,
};
use lastdb_cloud_api::scalar::AccountId;
pub(super) use lastdb_node::cloud::{canonical_backup_endpoint, encode_connected_credentials};
use lastdb_node::cloud::{SavedCredentials, VerifiedHomeCredentials, CLOUD_CREDENTIALS_FILE};
use lastdb_node::host::{user_hash_from_pubkey, IDENTITY_KEY_FILE};
use lastdb_node::offline_home::Directory;
use lastdb_node::profile::endpoints::{cloud_api_url_for, Environment};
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
    let phrase = portable_formats::recovery::phrase(&seed);
    let account = user_hash_from_pubkey(&pair.public_key_base64())?;
    let mut target = target.create()?;
    target.write(IDENTITY_KEY_FILE, seed.as_ref())?;
    target.write(PHRASE_FILE, phrase.as_bytes())?;
    target.commit()?;
    print_backup(
        &CloudBackupInitJson {
            schema: BACKUP_INIT_SCHEMA.to_owned(),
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

pub(super) fn account_from_seed_bytes(seed: &[u8]) -> Result<(Ed25519KeyPair, AccountId), String> {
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
        let enabled = lastdb_node::cloud::sync_enabled(home);
        let restart_required = enabled && wake_and_check_restart(data_dir_explicit, home);
        lastdb_node::log_sync::request_wake(home);
        let payment = if enabled {
            prod_payment_guidance(env, &account_id, api_key, json)
        } else {
            PaymentGuidance::default()
        };
        let out = CloudConnectJson {
            schema: CLOUD_CONNECT_SCHEMA.to_owned(),
            environment: env.as_str().to_owned(),
            account_id: account_id.as_str().to_owned(),
            home: home.to_string_lossy().into_owned(),
            credential_file: CLOUD_CREDENTIALS_FILE.to_owned(),
            cloud_sync_off: !enabled,
            local_store_opened: false,
            local_store_read_only: false,
            database_writer_opened: false,
            registration_attempted: registered,
            credentials_saved: true,
            api_key_output: false,
            restored_home: false,
            automatic_backup_enabled: enabled && !restart_required,
            restart_required: restart_required.then_some(true),
            subscription_status: payment.subscription_status,
            payment_required: payment.payment_required,
            next_step: payment.next_step,
        };
        print_backup(&out, json)?;
        print_connect_guidance(restart_required, json);
        if !json && !enabled {
            println!("Cloud sync remains off. Resume with 'lastdb cloud sync on'.");
        }
        Ok(())
    };
    if dir.finish_saved_credentials(env, &account_id)? {
        let saved_key = lastdb_node::cloud::load_saved_credentials(home)
            .ok()
            .flatten()
            .map(|c| c.api_key);
        return emit(false, saved_key);
    }
    let pre_connect_origin = crate::origin_app::load_pre_connect_recorded(home);
    let device_id = dir.device_id()?;
    let fut = VerifiedHomeCredentials::register_home_device(
        env,
        &pair,
        &device_id,
        pre_connect_origin.as_deref(),
    );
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
    let session = super::account::CloudSession {
        env,
        api_url,
        api_key,
        expected_account_id: Some(account_id.as_str().to_owned()),
    };
    super::account::authenticated_account(&session)?;
    if dir.identity_seed()?.as_deref() != Some(&*seed) {
        return Err("home identity changed during cloud account verification".into());
    }
    let encoded = encode_connected_credentials(
        env,
        &account_id,
        session.api_key.as_str().to_owned(),
        existing_home,
    )?;
    dir.publish(
        CLOUD_CREDENTIALS_FILE,
        prev.as_deref().map(Vec::as_slice),
        &encoded,
    )
    .map_err(|e| e.to_string())?;
    let enabled = lastdb_node::cloud::sync_enabled(home);
    let restart_required = enabled && wake_and_check_restart(data_dir_explicit, home);
    lastdb_node::log_sync::request_wake(home);
    let payment = if enabled {
        prod_payment_guidance(env, &account_id, Some(session.api_key), json)
    } else {
        PaymentGuidance::default()
    };
    let out = CloudConnectExistingJson {
        environment: env.as_str().to_owned(),
        account_id: account_id.as_str().to_owned(),
        credentials_saved: true,
        registration_attempted: false,
        automatic_backup_enabled: enabled && !restart_required,
        restart_required: restart_required.then_some(true),
        subscription_status: payment.subscription_status,
        payment_required: payment.payment_required,
        next_step: payment.next_step,
    };
    print_backup(&out, json)?;
    print_connect_guidance(restart_required, json);
    if !json && !enabled {
        println!("Cloud sync remains off. Resume with 'lastdb cloud sync on'.");
    }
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
        let parsed = lastdb_cloud_api::decode::decode_json_reply::<
            lastdb_cloud_api::route::PaymentsStatusRoute,
        >(code, &body)
        .ok()?;
        Some((parsed.status, parsed.configured, parsed.payment_failed))
    });
    let (sub_status, payment_required, failed) =
        status.map_or((None, true, false), |(sub, configured, failed)| {
            let active = !configured || sub == lastdb_cloud_api::auth::SubscriptionStatus::Active;
            (Some(sub.as_str().to_owned()), !active || failed, failed)
        });
    let guidance = if failed || failed_payment(sub_status.as_deref()) {
        lastdb_node::cloud::PAYMENT_FAILED_MESSAGE
    } else {
        lastdb_node::cloud::PAYMENT_REQUIRED_MESSAGE
    };
    if !json && payment_required {
        println!("Note: {guidance}");
    }
    PaymentGuidance {
        subscription_status: sub_status,
        payment_required: Some(payment_required),
        next_step: payment_required.then(|| guidance.to_owned()),
    }
}

pub(super) fn failed_payment(status: Option<&str>) -> bool {
    matches!(status, Some("past_due" | "unpaid"))
}
