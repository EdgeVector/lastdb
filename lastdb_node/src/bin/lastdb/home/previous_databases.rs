//! API 5 database identity and grants for the home copier.
use lastdb_api::route::{DatabasesListRoute, DatabasesRoute};
use lastdb_api::{
    AnyRole, DatabaseRowState, DatabasesListItem, DatabasesMay, DatabasesRequest, Error, ErrorCode,
    Method, NoRequest, PublishOutcome, PublishStatus, Role, Route, RouteInfo,
};
use serde::Deserialize;

use super::previous_read::PreviousEnvelope;
use crate::uds_client::Client;

// The API 5 database list names the remote owner and uses a different envelope.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousDatabases {
    ok: bool,
    #[serde(rename = "user_hash")]
    _user_hash: String,
    databases: Vec<PreviousDatabase>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviousDatabase {
    id: String,
    name: Option<String>,
    state: DatabaseRowState,
    publisher: Option<String>,
    default: Option<bool>,
    may: Option<DatabasesMay>,
    role: Option<Role>,
    #[serde(rename = "publish")]
    _publish: Option<PreviousPublish>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousPublish {
    pending: Option<u64>,
    last_attempt: Option<PreviousAttempt>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousAttempt {
    at: String,
    outcome: PublishOutcome,
    status: Option<PublishStatus>,
}

struct PreviousDatabaseList;

impl Route for PreviousDatabaseList {
    const METHOD: Method = DatabasesListRoute::METHOD;
    const PATH: &'static str = DatabasesListRoute::PATH;
    const INFO: RouteInfo = DatabasesListRoute::INFO;
    type Request = NoRequest;
    type Reply = PreviousDatabases;
}

pub(super) fn databases(client: &Client) -> Result<Vec<DatabasesListItem>, Error> {
    let old = client.get::<PreviousDatabaseList>()?;
    if !old.ok {
        return Err(Error::new(
            ErrorCode::Internal,
            "the API 5 database list was refused",
        ));
    }
    Ok(old
        .databases
        .into_iter()
        .map(|db| DatabasesListItem {
            id: db.id,
            name: db.name,
            state: db.state,
            owner: db.publisher,
            default: db.default,
            may: db.may,
            role: db.role,
            // Home copy uses identity and ownership, not publication progress.
            publish: None,
        })
        .collect())
}

// The API 5 grants response uses node keys for members. Check the whole
// envelope before interpreting a 409 as the documented no-account result.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousGrants {
    ok: bool,
    user_hash: String,
    database_id: String,
    members: Vec<PreviousMember>,
    any: Option<AnyRole>,
    any_until_ms: Option<u64>,
    any_period_ms: Option<u64>,
    any_renew_until_ms: Option<u64>,
    entry_hash: Option<String>,
    writer_seq: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreviousMember {
    node_key: String,
    role: Role,
    until_ms: u64,
    period_ms: Option<u64>,
    renew_until_ms: Option<u64>,
}

struct PreviousGrantsRoute;

impl Route for PreviousGrantsRoute {
    const METHOD: Method = DatabasesRoute::METHOD;
    const PATH: &'static str = DatabasesRoute::PATH;
    const INFO: RouteInfo = DatabasesRoute::INFO;
    type Request = DatabasesRequest;
    type Reply = Result<PreviousGrants, PreviousEnvelope>;

    fn decode_for(
        _request: &Self::Request,
        status: u16,
        payload: &[u8],
    ) -> Option<serde_json::Result<Self::Reply>> {
        if status == 200 {
            return Some(serde_json::from_slice(payload).map(Ok));
        }
        if status == 409 {
            let envelope = serde_json::from_slice::<PreviousEnvelope>(payload).ok()?;
            if envelope.error.code == ErrorCode::NoCloudAccount {
                return Some(Ok(Err(envelope)));
            }
        }
        None
    }
}

pub(super) fn grants(
    client: &Client,
    request: &DatabasesRequest,
    id: &str,
) -> Result<Vec<String>, Error> {
    let old = match client.call::<PreviousGrantsRoute>(request)? {
        Ok(grants) => grants,
        Err(envelope) => {
            let error = Error::from(envelope.error);
            return if error.code == ErrorCode::NoCloudAccount {
                Ok(Vec::new())
            } else {
                Err(error)
            };
        }
    };
    if !old.ok || old.database_id != id {
        return Err(Error::new(
            ErrorCode::Internal,
            "the API 5 grants do not match the database",
        ));
    }
    let mut members: Vec<String> = old.members.into_iter().map(|m| m.node_key).collect();
    if old.any.is_some() {
        members.push("any".into());
    }
    Ok(members)
}
