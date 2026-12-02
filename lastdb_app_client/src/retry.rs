//! The retry of a read that a still-filling alternate key refused.

use std::thread::sleep;
use std::time::Duration;

use crate::error::Result;

/// Run `op`; when the node refuses it because a key is still being filled
/// ([`crate::Error::is_key_filling`]), wait `Retry-After` seconds (one when the node sent none)
/// and run it again, up to `attempts` runs in all. Every other result, `Ok` or `Err`, returns at
/// once. The node already waited 10 seconds on each run, so 30 attempts wait about five minutes.
///
/// A failed read of a list is an [`crate::Answer::Error`], not an `Err`: turn it into one with
/// [`crate::Answer::into_records`] inside `op`.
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
