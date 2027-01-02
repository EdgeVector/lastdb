//! Compare a manifest's schemas with what the running node holds on its owner socket.

use std::path::Path;
use std::time::Duration;

use crate::app_registry_index as registry;

use super::ListedSchema;

fn read_held_schemas(
    home: &Path,
    node: &registry::RunningNode,
    app_id: &str,
    require_owner: bool,
) -> Result<Option<lastdb_api::SchemasListReply>, String> {
    let query = |sock: &Path| {
        crate::uds_client::Client::at(sock)
            .timeout(Duration::from_secs(30))
            .call::<lastdb_api::route::ListSchemasRoute>(&lastdb_api::ListSchemasQuery::default())
    };
    let wrap = |sock: &Path, err: &lastdb_api::Error| {
        format!(
            "publish reads the running node at {} to compare it with the manifest of app '{app_id}': {}",
            sock.display(),
            crate::uds_client::describe(err),
        )
    };
    if !node.app_socket {
        match query(&node.socket) {
            Ok(reply) => return Ok(Some(reply)),
            Err(e) if node.source == "socket" && crate::uds_client::is_app_socket_refusal(&e) => {}
            Err(e) => return Err(wrap(&node.socket, &e)),
        }
    }
    let checked = match node.matching_owner_socket(home) {
        Ok(owner_sock) => match query(&owner_sock) {
            Ok(reply) => return Ok(Some(reply)),
            Err(e) if !crate::uds_client::is_app_socket_refusal(&e) => {
                return Err(wrap(&owner_sock, &e));
            }
            Err(_) => owner_sock,
        },
        Err(checked) => checked,
    };
    if !require_owner {
        return Ok(None);
    }
    let err = lastdb_api::Error::new(
        lastdb_api::ErrorCode::PermissionDenied,
        format!(
            "{} is an app socket and the node's owner socket at {} is not reachable; pass --data-dir or point LASTDB_SOCKET_PATH at the owner socket",
            node.socket.display(),
            checked.display(),
        ),
    );
    Err(format!(
        "publish reads the running node to compare it with the manifest of app '{app_id}': {}",
        crate::uds_client::describe(&err),
    ))
}

/// Compare the manifest with what the running node holds for the app. The
/// manifest decides the listing, so a held schema whose identity differs is a
/// note: installing the new version updates it. A held schema that the
/// manifest does not list in any form is an error.
pub(super) fn held_schema_notes(
    home: &Path,
    node: &registry::RunningNode,
    app_id: &str,
    listed: &[ListedSchema],
    require_owner: bool,
) -> Result<Option<Vec<String>>, String> {
    let Some(reply) = read_held_schemas(home, node, app_id, require_owner)? else {
        return Ok(None);
    };
    let held: Vec<_> = reply
        .schemas
        .into_iter()
        .filter(|r| r.owner_app_id.as_deref() == Some(app_id))
        .map(|r| (r.name, r.descriptive_name, r.identity_hash))
        .collect();
    let (mut notes, mut unlisted) = (Vec::new(), Vec::new());
    for (h_name, h_desc, h_id) in &held {
        let hid = h_id.as_deref();
        let rel: Vec<_> = listed
            .iter()
            .filter(|l| {
                l.name == *h_name
                    || (hid.is_some() && l.identity.as_deref() == hid)
                    || (h_desc.is_some() && l.descriptive_name == *h_desc)
            })
            .collect();
        if rel
            .iter()
            .any(|l| hid.is_some() && l.identity.as_deref() == hid)
        {
            continue;
        }
        match rel.first() {
            Some(l) => notes.push(format!(
                "{}: the node holds an older definition; installing this version will update it",
                l.name
            )),
            None => unlisted.push(format!(
                "{h_name} (identity {}) is not listed",
                hid.unwrap_or("none")
            )),
        }
    }
    unlisted.is_empty().then_some(Some(notes)).ok_or_else(|| {
        format!(
            "the manifest must list every schema app '{app_id}' declares, exactly as declared; the running node holds: {}",
            unlisted.join("; ")
        )
    })
}
