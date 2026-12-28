//! Stream a chunked attachment into a private, unlinked file for export.

use os_compat::unix::fs::OpenOptionsExt;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use fold_db::record_value::FileMarker;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::UNAVAILABLE;

tokio::task_local! {
    static EXPORT: Arc<ExportStream>;
}

struct State {
    file: Option<File>,
    written: u64,
    whole: Sha256,
    verified: Option<FileMarker>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            file: None,
            written: 0,
            whole: Sha256::new(),
            verified: None,
        }
    }
}

/// A verified export held outside the process heap. The file is unlinked as
/// soon as it is created, so cancellation or a crash leaves no plaintext path.
pub(crate) struct ExportStream {
    home: PathBuf,
    state: Mutex<State>,
}

pub(super) fn current() -> Option<Arc<ExportStream>> {
    EXPORT.try_with(Arc::clone).ok()
}

impl ExportStream {
    pub(crate) fn new(home: &Path) -> Arc<Self> {
        Arc::new(Self {
            home: home.to_path_buf(),
            state: Mutex::new(State::default()),
        })
    }

    pub(crate) async fn scope<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        EXPORT.scope(Arc::clone(self), future).await
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| io::Error::other("file export state is unavailable"))
    }

    pub(super) fn home(&self) -> &Path {
        &self.home
    }

    pub(super) fn reset(&self) -> Result<(), String> {
        let mut state = self.lock().map_err(|_| UNAVAILABLE)?;
        *state = State::default();
        Ok(())
    }

    pub(super) fn finish(&self, marker: &FileMarker) -> Result<(), String> {
        let state = self.lock().map_err(|_| UNAVAILABLE)?;
        let digest = app_identity_crypto::hex_lower(&state.whole.clone().finalize());
        if state.written != marker.size_bytes || digest != marker.sha256 {
            return Err("the record file differs from its marker".into());
        }
        drop(state);
        self.mark(marker)
    }

    pub(super) fn mark(&self, marker: &FileMarker) -> Result<(), String> {
        self.lock().map_err(|_| UNAVAILABLE)?.verified = Some(marker.clone());
        Ok(())
    }

    pub(crate) fn matches(&self, marker: &FileMarker, size: u64) -> bool {
        marker.size_bytes == size
            && marker.has_valid_hash()
            && self
                .lock()
                .is_ok_and(|state| state.verified.as_ref() == Some(marker))
    }

    /// Return the verified contents for copying into the caller's destination.
    pub(crate) fn reader(&self) -> Result<File, String> {
        let state = self.lock().map_err(|_| UNAVAILABLE)?;
        if state.verified.is_none() {
            return Err(UNAVAILABLE.into());
        }
        let mut file = state
            .file
            .as_ref()
            .ok_or(UNAVAILABLE)?
            .try_clone()
            .map_err(|_| UNAVAILABLE)?;
        file.seek(SeekFrom::Start(0)).map_err(|_| UNAVAILABLE)?;
        Ok(file)
    }

    fn append(&self, bytes: &[u8]) -> io::Result<()> {
        let mut state = self.lock()?;
        if state.file.is_none() {
            state.file = Some(anonymous(&self.home)?);
        }
        let file = state
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("file export is unavailable"))?;
        file.write_all(bytes)?;
        state.whole.update(bytes);
        state.written = state.written.saturating_add(bytes.len() as u64);
        Ok(())
    }
}

impl Write for &ExportStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.append(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn anonymous(home: &Path) -> io::Result<File> {
    let path = home.join(format!(".lastdb-export-{}.tmp", uuid::Uuid::new_v4()));
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

pub(super) fn active(marker: &FileMarker) -> Option<Arc<ExportStream>> {
    (marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES)
        .then(current)
        .flatten()
}

pub(super) async fn verify_linked(path: PathBuf, marker: FileMarker) -> Result<bool, String> {
    tokio::task::spawn_blocking(move || verify(&path, &marker).unwrap_or(false))
        .await
        .map_err(|_| UNAVAILABLE.into())
}

fn verify(path: &Path, marker: &FileMarker) -> io::Result<bool> {
    if std::fs::canonicalize(path).ok().as_deref() != Some(path) {
        return Ok(false);
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() != marker.size_bytes {
        return Ok(false);
    }
    let mut reader = file.take(marker.size_bytes.saturating_add(1));
    let mut buffer = Zeroizing::new(vec![0u8; 64 * 1024]);
    let mut whole = Sha256::new();
    let mut total = 0u64;
    loop {
        match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                total += n as u64;
                whole.update(buffer.get(..n).unwrap_or_default());
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(total == marker.size_bytes
        && app_identity_crypto::hex_lower(&whole.finalize()) == marker.sha256)
}

pub(super) async fn owned(
    stream: &ExportStream,
    store: &fold_db::fold_db_core::FoldDB,
    schema: &str,
    key: &fold_db::schema::types::KeyValue,
    marker: &FileMarker,
) -> Result<bool, String> {
    let mut writer = stream;
    let found = store
        .stream_owned_file_chunks(schema, key, marker, &mut writer)
        .await
        .map_err(|_| UNAVAILABLE)?;
    if found {
        stream.finish(marker)?;
    } else {
        stream.reset()?;
    }
    Ok(found)
}
