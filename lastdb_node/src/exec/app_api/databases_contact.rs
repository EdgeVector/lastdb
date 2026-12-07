//! Attach the node's public share contact to `POST /v1/x/databases` `action = "list"`.

use serde_json::Value;

use crate::exec::reply::HostError;
use crate::host::Host;
use crate::lastdb_uds::uds_http::UdsResponse;
use crate::share_invitation;

pub(super) fn list_with_contact(
    raw_body: &[u8],
    bound: Option<&str>,
    host: &Host,
) -> Result<UdsResponse, HostError> {
    let mut body: Value = serde_json::from_slice(raw_body)
        .map_err(|_| HostError::internal("could not read the database list"))?;
    if let Some(bound) = bound {
        let rows = body["databases"]
            .as_array_mut()
            .ok_or_else(|| HostError::internal("the database list is incomplete"))?;
        rows.retain(|row| row["id"].as_str() == Some(bound));
        if let Some(row) = rows.first_mut() {
            row["default"] = Value::Bool(true);
        }
    }
    let contact = share_invitation::recipient(&host.home)
        .map_err(HostError::internal)?
        .contact();
    body["contact"] = Value::String(contact.encode());
    body["recipient_public_key"] = Value::String(contact.identity_public_key().as_str().to_owned());
    Ok(super::ok(&body))
}
