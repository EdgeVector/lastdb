//! Where a download puts its bytes: a file the caller opened, or memory for a small blob.

use tokio::io::{AsyncSeekExt, AsyncWriteExt};

pub(crate) enum Sink<'a> {
    File(&'a mut tokio::fs::File),
    Memory(Vec<u8>),
}

impl Sink<'_> {
    pub(crate) async fn write(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        match self {
            Self::File(file) => file.write_all(chunk).await,
            Self::Memory(bytes) => {
                bytes.extend_from_slice(chunk);
                Ok(())
            }
        }
    }

    /// Drop every byte taken so far.
    pub(crate) async fn restart(&mut self) -> std::io::Result<()> {
        match self {
            Self::File(file) => {
                file.set_len(0).await?;
                file.seek(std::io::SeekFrom::Start(0)).await.map(|_| ())
            }
            Self::Memory(bytes) => {
                bytes.clear();
                Ok(())
            }
        }
    }

    pub(crate) async fn finish(&mut self) -> std::io::Result<()> {
        match self {
            Self::File(file) => file.sync_all().await,
            Self::Memory(_) => Ok(()),
        }
    }
}
