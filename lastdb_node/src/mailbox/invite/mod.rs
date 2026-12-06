//! Invite create and redeem. Off unless [`super::MAILBOX_FLAG`] is `1`.
//!
//! Consent-code invites do not call this module. The grant ends at the token's
//! `ends_at_ms`. Nothing here revokes a grant.

mod join;
mod poll;
mod request;
mod store;
mod token;

pub use join::{open_join, open_request, seal_join, JoinMaterial};
pub use poll::{joiner_wait_secs, OWNER_POLL_SECS};
pub use request::{retry_decision, seal_request, RetryDecision};
pub use store::{
    finish_owner, list_open, load_grant, load_request, save_grant, save_owner, save_request,
    save_response, OpenInvite,
};
pub use token::{issue, parse_token, IssueInvite, IssuedInvite, REDEEM_COMMAND};
