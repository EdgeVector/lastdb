//! Relay and direct-R2 sync turns for an embedded node.

use std::sync::{Arc, PoisonError};

use super::{run_on_worker, Node};

impl Node {
    /// One sync turn, and no pause. When this build catches up in process and
    /// a database fell behind, that catch-up runs before this returns.
    ///
    /// # Errors
    ///
    /// The node is closed, or the in-process catch-up could not reopen the store.
    pub fn sync_tick(&self) -> Result<(), String> {
        #[cfg(feature = "embedded")]
        if self.with_host(|host| Ok(host.direct_r2))? {
            self.direct_turn()?;
            return Ok(());
        }
        self.with_host(|host| {
            let host = Arc::clone(host);
            run_on_worker(&self.rt, async move {
                crate::log_sync::sync_once(&host).await;
                Ok(())
            })
        })?;
        #[cfg(feature = "embedded")]
        {
            if crate::in_process::requested(&self.home) {
                self.catch_up_in_process()?;
            }
            self.move_to_direct()?;
        }
        Ok(())
    }

    /// One sync turn that skips the databases the relay reports unchanged (`log.changed`), and
    /// returns the ids of the databases whose turn ran: the ones that may have changed. On a
    /// relay that does not serve `log.changed` every database runs and is returned. An embedded
    /// build that fell behind catches up in this process before returning.
    ///
    /// # Errors
    ///
    /// The node is closed, or catch-up could not reopen the store.
    pub fn sync_changed(&self) -> Result<Vec<String>, String> {
        #[cfg(feature = "embedded")]
        if self.with_host(|host| Ok(host.direct_r2))? {
            return self.direct_turn();
        }
        let mut versions =
            std::mem::take(&mut *self.versions.lock().unwrap_or_else(PoisonError::into_inner));
        let ran = self.with_host(|host| {
            let host = Arc::clone(host);
            run_on_worker(&self.rt, async move {
                let ran = crate::log_sync::sync_changed(&host, &mut versions).await;
                Ok((ran, versions))
            })
        });
        let ran = match ran {
            Ok((ran, kept)) => {
                *self.versions.lock().unwrap_or_else(PoisonError::into_inner) = kept;
                ran
            }
            Err(err) => return Err(err),
        };
        #[cfg(feature = "embedded")]
        {
            if crate::in_process::requested(&self.home) {
                self.catch_up_in_process()?;
            }
            self.move_to_direct()?;
        }
        Ok(ran)
    }

    /// One Direct Sync turn. When it found that another copy of this home uploads to the same
    /// stream, this home changes to a new one and the turn runs again: its result is that of
    /// the new stream.
    #[cfg(feature = "embedded")]
    fn direct_turn(&self) -> Result<Vec<String>, String> {
        let ran = super::direct_r2::sync_tick(self);
        if !crate::in_process::requested(&self.home) {
            return ran;
        }
        // The drivers sign with the stream they were opened for.
        super::direct_r2::disconnect(&self.direct);
        self.catch_up_in_process()?;
        super::direct_r2::sync_tick(self)
    }
}
