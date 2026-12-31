//! Classic hosted stream discovery (`x-lastdb-discovery: v1` on `log/streams`) is no
//! longer used by current clients (relay-removal phase 2c). Stream listing goes through
//! grant-admitted signed `log/streams`. Direct Sync homes use their own owner-inventory
//! / sealed discovery files instead. Hosted relays still answer the classic opt-in for
//! older clients until classic_relay_call `log/streams#discovery` reaches zero.

use super::RelayClient;

impl RelayClient {
    /// Kept as a no-op so refusal and reset paths stay uniform after classic discovery
    /// leases were removed from this client.
    pub(super) fn forget_discovery(&self, _database_id: &str) {}
}
