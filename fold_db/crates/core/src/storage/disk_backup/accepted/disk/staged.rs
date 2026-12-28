//! Encrypted transfer chunks held on disk between capture and the durable spool.

use os_compat::unix::fs::{FileExt, OpenOptionsExt};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// One unlinked private file containing consecutive sealed chunks.
#[derive(Clone)]
pub(in crate::storage) struct StagedChunk {
    file: Arc<File>,
    offset: u64,
    len: usize,
    digest: String,
}

pub(in crate::storage) struct Stager {
    file: Arc<File>,
    end: Mutex<u64>,
}

impl Stager {
    pub(in crate::storage) fn new(dir: &Path) -> io::Result<Self> {
        let path = dir.join(format!(".chunk-stage-{}", uuid::Uuid::new_v4()));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)?;
        std::fs::remove_file(&path)?;
        Ok(Self {
            file: Arc::new(file),
            end: Mutex::new(0),
        })
    }

    pub(in crate::storage) fn push(&self, sealed: &[u8]) -> io::Result<StagedChunk> {
        let mut end = self
            .end
            .lock()
            .map_err(|_| io::Error::other("chunk staging is unavailable"))?;
        self.file.write_all_at(sealed, *end)?;
        let chunk = StagedChunk {
            file: Arc::clone(&self.file),
            offset: *end,
            len: sealed.len(),
            digest: lastdb_model::hex::sha256_hex(sealed),
        };
        *end += sealed.len() as u64;
        Ok(chunk)
    }
}

impl StagedChunk {
    pub(in crate::storage) fn len(&self) -> usize {
        self.len
    }

    pub(in crate::storage) fn read(&self) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0u8; self.len];
        self.file.read_exact_at(&mut bytes, self.offset)?;
        if lastdb_model::hex::sha256_hex(&bytes) != self.digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a staged file chunk changed",
            ));
        }
        Ok(bytes)
    }
}
