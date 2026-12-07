//! Public node share contact action of the `databases` extension.

use lastdb_api::DatabasesContactReply;
use serde_json::{Map, Value};

use super::databases::allow;
use super::ok;
use crate::exec::reply::HostError;
use crate::host::Host;
use crate::lastdb_uds::uds_http::UdsResponse;
use crate::share_invitation;

pub(super) fn run(body: &Map<String, Value>, host: &Host) -> Result<UdsResponse, HostError> {
    allow(body, &[])?;
    let recipient = share_invitation::recipient(&host.home).map_err(HostError::internal)?;
    let contact = recipient.contact();
    Ok(ok(&DatabasesContactReply {
        contact: contact.encode(),
        recipient_public_key: contact.identity_public_key().as_str().to_owned(),
    }))
}
