//! Attach the node's public share contact to `POST /v1/x/databases` `action = "list"`.

use lastdb_api::DatabasesListReply;

use crate::exec::reply::HostError;
use crate::host::Host;
use crate::share_invitation;

/// The owner's database list with the share contact. A bound app socket sees only its
/// database, as the default one.
pub(super) fn list_with_contact(
    mut reply: DatabasesListReply,
    bound: Option<&str>,
    host: &Host,
) -> Result<DatabasesListReply, HostError> {
    if let Some(bound) = bound {
        reply.databases.retain(|row| row.id == bound);
        if let Some(row) = reply.databases.first_mut() {
            row.default = Some(true);
        }
    }
    let contact = share_invitation::recipient(&host.home)
        .map_err(HostError::internal)?
        .contact();
    reply.contact = Some(contact.encode());
    reply.recipient_public_key = Some(contact.identity_public_key().as_str().to_owned());
    Ok(reply)
}
