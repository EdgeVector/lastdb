//! Optional diagnostic clock and sink for generated homes.
//!
//! Product homes leave this unset. A caller that wants commit timing injects
//! an observer that owns the wall clock and the diagnostic stream.

/// Wall-clock source and diagnostic sink for one process.
///
/// Implementations must not abort a durable write when the stream is closed.
pub trait CommitTiming: Send + Sync {
    /// Wall-clock microseconds since the Unix epoch, or `None` when the clock failed.
    fn wall_micros(&self) -> Option<u128>;

    /// Record one diagnostic line. The line includes its trailing newline.
    fn emit(&self, line: &str);
}
