//! The retry of a read that a still-filling alternate key refused.

use std::thread::sleep;
use std::time::Duration;

use lastdb_api::ReadResult;

use crate::error::{ApiError, Result};
use crate::results::ReadResultExt;

/// Run `op`; when the node refuses it because a key is still being filled
/// ([`crate::Error::is_key_filling`]), wait `Retry-After` seconds (one when the node sent none)
/// and run it again, up to `attempts` runs in all. Every other result, `Ok` or `Err`, returns at
/// once. The node already waited 10 seconds on each run, so 30 attempts wait about five minutes.
///
/// A failed read of a list is a [`ReadResult::Error`], not an `Err`: turn it into one with
/// [`ReadResultExt::into_records`] inside `op`.
///
/// # Errors
/// What `op` returns on its last run.
pub fn retry_key_filling<T>(attempts: u32, mut op: impl FnMut() -> Result<T>) -> Result<T> {
    let mut runs = 1;
    loop {
        match op() {
            Err(error) if error.is_key_filling() && runs < attempts => {
                runs += 1;
                let wait = error.api().and_then(|api| api.retry_after).unwrap_or(1);
                sleep(Duration::from_secs(wait));
            }
            other => return other,
        }
    }
}

/// The longest a `Retry-After` header is obeyed by [`retry_busy`].
const MAX_RETRY_AFTER: Duration = Duration::from_secs(10);

/// How [`retry_busy`] and the batch helpers try again: the runs in all (the first one included)
/// and the first wait. The wait doubles on each run, up to eight times the first wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    /// Runs in all. 0 and 1 both mean one run and no retry.
    pub attempts: u32,
    /// The wait after the first refused run. A `Retry-After` header of the node wins, up to 10 s.
    pub delay: Duration,
}

impl Retry {
    /// `attempts` runs, `delay` before the second.
    #[must_use]
    pub fn new(attempts: u32, delay: Duration) -> Self {
        Self { attempts, delay }
    }

    /// One run, no retry.
    pub const NONE: Self = Self {
        attempts: 1,
        delay: Duration::ZERO,
    };

    fn wait(self, run: u32, error: &crate::Error) -> Duration {
        match error.api().and_then(|api| api.retry_after) {
            Some(seconds) => Duration::from_secs(seconds).min(MAX_RETRY_AFTER),
            None => self
                .delay
                .saturating_mul(1u32 << run.saturating_sub(1).min(3)),
        }
    }
}

impl Default for Retry {
    /// Four runs, 50 ms before the second: what the first apps wrote by hand.
    fn default() -> Self {
        Self::new(4, Duration::from_millis(50))
    }
}

/// Run `op`; when the node refuses it as busy ([`crate::Error::is_busy`]: HTTP 503, or the code
/// `busy`, `upgrading` or `birth_pending`), wait and run it again, up to `retry.attempts` runs in
/// all. Every other result returns at once: a [`crate::Error::Conflict`], a refusal of another code,
/// and a transport failure (a timeout leaves the outcome of a write unknown, so it is never sent
/// again here). A `key_filling` refusal has its own budget: [`retry_key_filling`].
///
/// What is safe to run again. The node refuses a busy request before it changes anything, so
/// `op` can read, or write, again. A write list is `create`, `replace` and `delete` mutations that
/// each carry a condition (absent, or the revision read), so a second run that finds the first one
/// applied fails as a [`crate::Error::Conflict`] and never applies twice. A write that may become a
/// proposal (a member of a shared database) should send the same `Idempotency-Key` on every run.
///
/// One failed item of a read list is a [`ReadResult::Error`], not an `Err`. Pass the results
/// through [`fail_on_busy`] inside `op` to read the whole list again.
///
/// # Errors
/// What `op` returns on its last run.
pub fn retry_busy<T>(retry: Retry, mut op: impl FnMut() -> Result<T>) -> Result<T> {
    let mut run = 1;
    loop {
        match op() {
            Err(error) if error.is_busy() && run < retry.attempts => {
                sleep(retry.wait(run, &error));
                run += 1;
            }
            other => return other,
        }
    }
}

/// The results of a read list, or the first refusal as busy: `Err` for the first item that failed
/// with a busy code. Use it inside [`retry_busy`] so a busy item reads the list again.
///
/// # Errors
/// [`crate::Error::Api`] holding the first busy item.
pub fn fail_on_busy(results: Vec<ReadResult>) -> Result<Vec<ReadResult>> {
    let busy = results
        .iter()
        .find_map(|result| result.refusal().filter(ApiError::is_busy));
    match busy {
        Some(api) => Err(api.into()),
        None => Ok(results),
    }
}
