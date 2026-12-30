//! Ask the relay about the attachments that log files name while further files are fetched.

use std::sync::OnceLock;

use tokio::sync::Semaphore;

use crate::log_sync::personal::incoming::{check_log_file, Checked, CHECKS};
use crate::log_sync::personal::Ctx;
use crate::log_sync::relay::RelayClient;

/// The attachment relay of one pass over the writers of a database.
pub(super) struct Attachments<'a> {
    ctx: &'a Ctx<'a>,
    relay: &'a str,
    /// Made when the first file arrives: most passes find none.
    client: OnceLock<Result<RelayClient, String>>,
    /// Bounds the requests of all files together.
    asks: Semaphore,
}

impl<'a> Attachments<'a> {
    pub(super) fn new(ctx: &'a Ctx<'a>, relay: &'a str) -> Self {
        Self {
            ctx,
            relay,
            client: OnceLock::new(),
            asks: Semaphore::new(CHECKS),
        }
    }

    pub(super) fn client(&self) -> Result<&RelayClient, String> {
        self.client
            .get_or_init(|| RelayClient::for_host(self.ctx.host, self.relay))
            .as_ref()
            .map_err(Clone::clone)
    }

    /// The attachments of the log file `opened` that the relay holds. Any doubt leaves one out,
    /// and the apply of its entry asks again and decides.
    pub(super) async fn check(&self, opened: &[u8]) -> Checked {
        let Ok(client) = self.client() else {
            return Checked::default();
        };
        check_log_file(self.ctx, client, opened, &self.asks).await
    }
}
