//! Library surface of the minimal `lastdbd` daemon.

pub(crate) mod accepted_body;
pub(crate) mod author_identity;
pub mod cloud;
pub mod cloud_backup_client;
pub(crate) mod database_author;
pub(crate) mod database_birth;
pub(crate) mod device_identity;
pub mod embedded;
// The Unix socket server, its peer-credential gate, and the route table.
// An embedded node, and an iOS build of this library, has no owner socket.
#[cfg(not(any(feature = "embedded", target_os = "ios")))]
pub mod exec;
pub mod host;
pub(crate) mod in_process;
pub mod jobs;
#[cfg(not(any(feature = "embedded", target_os = "ios")))]
pub mod lastdb_uds;
pub mod log_sync;
pub mod mailbox;
pub mod offline_home;
pub(crate) mod owner_seal;
pub mod pairing;
pub(crate) mod pairing_stores;
pub(crate) mod personal_identity;
pub(crate) mod personal_seal;
pub mod prepare_stop;
pub mod profile;
pub mod share_invitation;
pub(crate) mod share_link;
pub mod shutdown;
pub mod snapshot_move;
pub mod soft_restart;
pub mod version;
