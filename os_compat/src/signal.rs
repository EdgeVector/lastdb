//! Signals that never arrive: nothing sends a browser worker a signal. The page stops the
//! node by calling it.

#[derive(Clone, Copy, Debug)]
pub struct SignalKind(());

impl SignalKind {
    #[must_use]
    pub fn terminate() -> Self {
        Self(())
    }
    #[must_use]
    pub fn interrupt() -> Self {
        Self(())
    }
}

#[derive(Debug)]
pub struct Signal(());

impl Signal {
    pub async fn recv(&mut self) -> Option<()> {
        std::future::pending().await
    }
}

/// # Errors
///
/// Never.
pub fn signal(_kind: SignalKind) -> std::io::Result<Signal> {
    Ok(Signal(()))
}
