//! Invite create and redeem. On unless mailbox is turned off.
//!
//! Consent-code invites do not call this module. The grant ends at the token's
//! `ends_at_ms`. Nothing here revokes a grant.

mod exchange;
mod join;
mod pending_upload;
mod poll;
mod preflight;
mod request;
mod store;
mod sweep;
mod token;

pub use exchange::{poll_join_response, spend_request, upload_owner_join, OwnerJoinUpload};
pub use join::{open_join, open_request, seal_join, JoinMaterial};
pub use pending_upload::{
    clear_owner_upload, clear_request_upload, load_owner_upload, load_request_upload,
    save_owner_upload, save_request_upload,
};
pub use poll::{joiner_wait_secs, OWNER_POLL_SECS};
pub use preflight::{preflight_join_target, JoinPreflight};
pub use request::{default_joiner_name, retry_decision, seal_request, RetryDecision};
pub use store::{
    finish_owner, finish_request, list_open, load_grant, load_owner_join, load_request,
    load_response, prepare_home_dirs, save_grant, save_owner, save_owner_join, save_request,
    save_response, OpenInvite,
};
pub use sweep::sweep_expired;
pub use token::{issue, parse_token, IssueInvite, IssuedInvite, REDEEM_COMMAND};
