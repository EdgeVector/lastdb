//! `lastdb app rate <app> <1-5>`: this node's LastDB Cloud account rates an installed app.
//!
//! The registry keeps one rating for each account and app, and publishes only how many
//! ratings each star value has (`docs/privacy.md`). A later rating replaces the earlier one.
//! The command refuses an app that is not installed here; the registry cannot check that.

use std::path::Path;
use std::time::Duration;

use lastdb_api::cli::app::AppRateJson;
use lastdb_cloud_api::registry_rating::{
    AppRatingResponse, AppRatingStatement, KIND_APP_RATING, RATING_STATUS_STORED,
    REGISTRY_APP_RATINGS_PATH_TEMPLATE,
};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
use lastdb_node::profile::endpoints::environment_for_registry_index_url;

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index::{self as registry, dependency_state};
use crate::cli_defs::RateAppArgs;

pub(super) fn run(home: &Path, args: &RateAppArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    let installed = dependency_state::installed()?;
    let Some(receipt) = installed.get(&args.app_id) else {
        return Err(format!(
            "{} is not installed on this node; install it before you rate it",
            args.app_id
        ));
    };
    // The store lists public registry apps only, so only those have a rating.
    let env = environment_for_registry_index_url(&receipt.index)
        .filter(|_| crate::origin_app::is_public_registry_receipt(receipt))
        .ok_or_else(|| {
            format!(
                "{} was not installed from the public registry, so the store has no rating for it",
                args.app_id
            )
        })?;
    let auth = RegistryAuth {
        env: Some(env.as_str()),
        api_key: None,
        registry_url: None,
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let statement = AppRatingStatement {
        kind: KIND_APP_RATING.to_owned(),
        app_id: args.app_id.clone(),
        stars: args.stars,
        app_version: receipt.app_version.clone(),
        rated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    };
    // A temporary developer API key names the account, as it does for a publish. LastDB Cloud
    // issues one only to an account that pays or holds an App Registry alpha grant.
    let reply = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |credential, source| {
            crate::block_on(
                "app rate",
                post(&target.url, credential, source, &statement),
            )
        },
    )?;
    if reply.status != RATING_STATUS_STORED {
        return Err("registry did not confirm the rating".into());
    }
    if args.json {
        super::print_pretty_json(&AppRateJson {
            app_id: statement.app_id,
            app_version: statement.app_version,
            environment: target.target_env.as_str().to_owned(),
            stars: statement.stars,
            status: reply.status,
        });
    } else {
        println!(
            "Rated {} {} of 5. The store shows how many ratings an app has at each star value, \
             once it has enough of them, and never who gave them. Rate again to change it.",
            statement.app_id, statement.stars
        );
    }
    Ok(())
}

async fn post(
    url: &str,
    credential: &str,
    source: &str,
    statement: &AppRatingStatement,
) -> Result<AppRatingResponse, String> {
    let path = REGISTRY_APP_RATINGS_PATH_TEMPLATE.replace("{app_id}", &statement.app_id);
    let endpoint = reqwest::Url::parse(&format!("{}{path}", url.trim_end_matches('/')))
        .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let response = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .post(endpoint.clone())
        .timeout(Duration::from_secs(60))
        .bearer_auth(credential)
        .json(statement)
        .send()
        .await
        .map_err(net_error::context("registry rating request", &endpoint))?;
    publish_credentials::read_registry_json::<lastdb_cloud_api::route::RegistryRateRoute>(
        "registry rating",
        response,
        &endpoint,
        source,
        None,
    )
    .await
}
