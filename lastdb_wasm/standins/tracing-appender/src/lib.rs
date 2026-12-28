//! A stand-in for `tracing-appender`. The writer writes straight through, with no thread.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

pub mod non_blocking {
    pub use super::{NonBlocking, WorkerGuard};
}

/// Kept alive by the caller in the real crate to flush on exit. Nothing to flush here.
#[derive(Debug)]
pub struct WorkerGuard(());

#[derive(Clone)]
pub struct NonBlocking(Arc<Mutex<Box<dyn Write + Send>>>);

pub fn non_blocking<T: Write + Send + 'static>(writer: T) -> (NonBlocking, WorkerGuard) {
    (
        NonBlocking(Arc::new(Mutex::new(Box::new(writer)))),
        WorkerGuard(()),
    )
}

impl Write for NonBlocking {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.0.lock() {
            Ok(mut writer) => writer.write(buf),
            Err(_) => Ok(buf.len()),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self.0.lock() {
            Ok(mut writer) => writer.flush(),
            Err(_) => Ok(()),
        }
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for NonBlocking {
    type Writer = NonBlocking;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}
