//! Disk format v2 engine ([`disk_run`]): immutable, sorted, encrypted run files and `CURRENT`.

// One `fcntl` call needs `unsafe` (`durability::barrier`); nothing else may use it.
#![deny(unsafe_code)]
#![deny(missing_docs)]

// The browser build has no Unix: see `os_compat`.
#[cfg(not(unix))]
extern crate os_compat_rustix as rustix;

use std::fmt;

mod commit_timing;
pub mod disk_run;
pub mod space;

pub use commit_timing::CommitTiming;

/// Result alias for Last Store operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by the disk format v2 engine ([`crate::disk_run`]).
#[derive(Debug)]
pub enum Error {
    /// Underlying filesystem or IO failure.
    Io(std::io::Error),
    /// On-disk format is truncated or inconsistent.
    Corrupt(String),
    /// AEAD authentication failed while decrypting a frame.
    AeadAuthFail,
    /// Invalid configuration or caller input.
    Config(String),
    /// Another owner currently holds the home lock.
    HomeBusy(String),
    /// A disk-run call exhausted its explicit work or memory budget.
    ReadBudgetExceeded,
    /// A mutation cannot reserve its bounded write resources.
    WriteCapacity(String),
    /// The bytes are of a later version than this build reads: not damage.
    NeedsNewer(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io: {e}"),
            Self::Corrupt(s) => write!(f, "corrupt: {s}"),
            Self::AeadAuthFail => f.write_str("aead authentication failed"),
            Self::Config(s) => write!(f, "config: {s}"),
            Self::HomeBusy(s) => write!(f, "home busy: {s}"),
            Self::ReadBudgetExceeded => f.write_str("read resource limit exceeded"),
            Self::WriteCapacity(s) => write!(f, "write capacity unavailable: {s}"),
            Self::NeedsNewer(s) => write!(f, "this store needs a newer LastDB: {s}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// Make every write that a home under `path` finished before this call survive a power cut.
///
/// A commit writes in order but does not wait for the drive to empty its own cache (see
/// `durability`). Call this before anything that leaves the machine depends on those writes,
/// for example before the entries that name them are sent. On macOS it is `F_FULLFSYNC`, which
/// empties the whole drive cache. Elsewhere each ordered write already reached stable storage,
/// so it syncs the folder only.
pub fn flush_drive(path: &std::path::Path) -> Result<()> {
    let folder = std::fs::File::open(path)?;
    #[cfg(target_os = "macos")]
    rustix::fs::fcntl_fullfsync(&folder).map_err(std::io::Error::from)?;
    #[cfg(not(target_os = "macos"))]
    folder.sync_all()?;
    Ok(())
}

/// Create a private file (mode 0600) holding `bytes`, as ordered writes of the file and of its
/// folder entry (see `durability`). An existing file is an error. A failed write removes it.
pub fn write_new_file_ordered(path: &std::path::Path, bytes: &[u8]) -> Result<()> {
    use os_compat::unix::fs::OpenOptionsExt;
    use std::io::Write;
    let parent = path
        .parent()
        .ok_or_else(|| Error::Config("a file needs a folder".into()))?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)
        .map_err(Error::from)
        .and_then(|()| durability::sync_dirty_file(&file))
        .and_then(|()| durability::sync_directory(parent))
        .inspect_err(|_| drop(std::fs::remove_file(path)))
}

/// Ordered writes. A write that returns has reached the drive, and the drive keeps it before
/// every later write, so a crash of the process or of the system loses nothing and a power cut
/// can only lose the newest writes, never one without the writes before it. A write does not
/// wait for the drive to empty its cache; [`flush_drive`] does that.
pub(crate) mod durability {
    use crate::Result;
    use std::fs::File;
    use std::path::Path;

    pub(crate) fn sync_dirty_file(file: &File) -> Result<()> {
        #[cfg(target_os = "macos")]
        barrier(file)?;
        #[cfg(not(target_os = "macos"))]
        file.sync_data()?;
        Ok(())
    }

    pub(crate) fn sync_directory(dir: &Path) -> Result<()> {
        let f = File::open(dir)?;
        #[cfg(target_os = "macos")]
        return sync_dirty_file(&f);
        #[cfg(not(target_os = "macos"))]
        Ok(f.sync_all()?)
    }

    /// `F_BARRIERFSYNC`: the file's data reaches the drive, ordered before later writes. A file
    /// system that does not support it gets the full flush instead.
    #[cfg(target_os = "macos")]
    #[allow(unsafe_code)]
    fn barrier(file: &File) -> std::io::Result<()> {
        use std::os::fd::AsRawFd;
        // SAFETY: `fcntl` with `F_BARRIERFSYNC` takes no argument and reads no memory; the
        // descriptor stays open for the call because `file` is borrowed.
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) };
        if rc != -1 {
            return Ok(());
        }
        rustix::fs::fcntl_fullfsync(file).map_err(std::io::Error::from)
    }
}

pub(crate) mod frame {
    use crate::{Error, Result};
    use aes_gcm::aead::{AeadInPlace, KeyInit};
    use aes_gcm::{Aes256Gcm, Nonce, Tag};
    use std::io;
    use uuid::Uuid;
    use zeroize::{Zeroize, Zeroizing};

    const MAGIC: [u8; 4] = disk_format::binary::FRAME_MAGIC;
    const VERSION: u8 = disk_format::binary::FRAME_VERSION;
    const FLAG_ZSTD: u8 = disk_format::binary::FRAME_FLAG_ZSTD;
    const LEN_BYTES: usize = disk_format::binary::FRAME_LEN_BYTES;
    const HEADER_SIZE: usize = disk_format::binary::FRAME_HEADER_SIZE;
    const TAG_SIZE: usize = disk_format::binary::FRAME_TAG_SIZE;
    pub(crate) const MAX_DECOMPRESSED_FRAME_BYTES: usize =
        disk_format::binary::FRAME_MAX_DECOMPRESSED_BYTES;
    pub(crate) const MIN_ENCODED_LEN: usize = disk_format::binary::FRAME_MIN_ENCODED_LEN;

    pub(crate) type DecodeCtx<'a> = (Option<(Uuid, &'a Aes256Gcm)>, Option<&'a mut DecodeScratch>);

    fn corrupt(msg: &str) -> Error {
        Error::Corrupt(msg.into())
    }

    /// The key of one block: `derive(store key, "store.block", chunk id)`.
    fn chunk_key(data_key: &[u8; 32], chunk_uuid: Uuid) -> Result<Zeroizing<[u8; 32]>> {
        Ok(unified_crypto::derive(
            data_key,
            disk_format::crypto::STORE_BLOCK_LABEL,
            chunk_uuid.as_bytes(),
        ))
    }

    fn nonce_for(counter: u64) -> [u8; 12] {
        let mut nonce = [0u8; 12];
        nonce[4..].copy_from_slice(&counter.to_be_bytes());
        nonce
    }

    fn decode_header(bytes: &[u8; HEADER_SIZE]) -> Result<(Uuid, u64, usize, u8)> {
        if bytes[..4] != MAGIC {
            return Err(Error::AeadAuthFail);
        }
        // S3: another block version or an unknown flag is a later layout, not damage.
        if bytes[4] != VERSION || bytes[5] & !FLAG_ZSTD != 0 {
            return Err(Error::NeedsNewer(format!(
                "a block has version {} and flags {:#04x}",
                bytes[4], bytes[5]
            )));
        }
        // Reserved bytes are zero; a reader requires it.
        if bytes[6..16] != [0; 10] {
            return Err(corrupt("reserved block header bytes are not zero"));
        }
        let counter = u64::from_be_bytes(bytes[16..24].try_into().unwrap());
        let len = usize::try_from(u64::from_be_bytes(bytes[24..32].try_into().unwrap()))
            .map_err(|_| corrupt("frame payload length too large"))?;
        let id =
            Uuid::from_slice(&bytes[32..48]).map_err(|e| Error::Corrupt(format!("uuid: {e}")))?;
        Ok((id, counter, len, bytes[5]))
    }

    /// Encoded length of the frame whose header starts `bytes`, or `None` when `bytes` is shorter
    /// than a frame header or does not start with valid header magic, version, and flags.
    pub(crate) fn encoded_len(bytes: &[u8]) -> Option<usize> {
        let (_, _, len, _) = decode_header(bytes.first_chunk::<HEADER_SIZE>()?).ok()?;
        len.checked_add(HEADER_SIZE + TAG_SIZE)
    }

    #[derive(Default)]
    pub(crate) struct DecodeScratch(Option<zstd::bulk::Decompressor<'static>>);

    pub(crate) fn new_cipher(data_key: &[u8; 32], chunk: Uuid) -> Result<Aes256Gcm> {
        Aes256Gcm::new_from_slice(&*chunk_key(data_key, chunk)?)
            .map_err(|_| Error::Config("invalid aead key".into()))
    }

    pub(crate) fn encode_frame(
        key: &[u8; 32],
        id: Uuid,
        ctr: u64,
        payload: &[u8],
    ) -> Result<Vec<u8>> {
        let cipher = new_cipher(key, id)?;
        // Leave room for the authenticated header and tag in the final buffer.
        // Keep the same compression threshold and encoded length on disk.
        let compressed = if (256..=MAX_DECOMPRESSED_FRAME_BYTES).contains(&payload.len()) {
            let bytes = Zeroizing::new(
                zstd::bulk::compress(payload, 3)
                    .map_err(|e| Error::Config(format!("zstd: {e}")))?,
            );
            let saved = payload.len().saturating_sub(bytes.len() + LEN_BYTES);
            (saved >= 64 && saved * 10 >= payload.len()).then_some(bytes)
        } else {
            None
        };
        let (flag, len) = compressed
            .as_ref()
            .map_or((0, payload.len()), |v| (FLAG_ZSTD, LEN_BYTES + v.len()));
        let mut frame = Vec::with_capacity(HEADER_SIZE + len + TAG_SIZE);
        frame.resize(HEADER_SIZE, 0);
        if let Some(bytes) = compressed {
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
            frame.extend_from_slice(&bytes);
        } else {
            frame.extend_from_slice(payload);
        }
        let (header, stored) = frame.split_at_mut(HEADER_SIZE);
        let nonce = nonce_for(ctr);
        header[..4].copy_from_slice(&MAGIC);
        header[4] = VERSION;
        header[5] = flag;
        header[16..24].copy_from_slice(&ctr.to_be_bytes());
        header[24..32].copy_from_slice(&(stored.len() as u64).to_be_bytes());
        header[32..48].copy_from_slice(id.as_bytes());
        let Ok(tag) = cipher.encrypt_in_place_detached(Nonce::from_slice(&nonce), header, stored)
        else {
            stored.zeroize();
            return Err(Error::AeadAuthFail);
        };
        frame.extend_from_slice(&tag);
        Ok(frame)
    }

    pub(crate) fn decode_frame(
        key: &[u8; 32],
        frame: &[u8],
        max_plain_bytes: usize,
        (prepared, scratch): DecodeCtx<'_>,
    ) -> Result<(Uuid, u64, Vec<u8>)> {
        let Some((header, rest)) = frame.split_first_chunk::<HEADER_SIZE>() else {
            return Err(corrupt("frame too short"));
        };
        let (uuid, counter, len, flags) = decode_header(header)?;
        if len.checked_add(TAG_SIZE) != Some(rest.len())
            || len > max_plain_bytes.saturating_add(LEN_BYTES)
        {
            return Err(corrupt("frame length or block limit"));
        }
        let owned_cipher;
        let cipher = match prepared.filter(|(id, _)| *id == uuid) {
            Some((_, cipher)) => cipher,
            None => {
                owned_cipher = new_cipher(key, uuid)?;
                &owned_cipher
            }
        };
        let (mut payload, nonce, tag) = (
            rest[..len].to_vec(),
            nonce_for(counter),
            Tag::from_slice(&rest[len..]),
        );
        if cipher
            .decrypt_in_place_detached(Nonce::from_slice(&nonce), header, &mut payload, tag)
            .is_err()
        {
            payload.zeroize();
            return Err(Error::AeadAuthFail);
        }
        if flags & FLAG_ZSTD == 0 {
            if payload.len() <= max_plain_bytes {
                return Ok((uuid, counter, payload));
            }
            payload.zeroize();
            return Err(corrupt("decoded frame exceeds block limit"));
        }
        let payload = Zeroizing::new(payload);
        let raw_len = payload
            .first_chunk::<LEN_BYTES>()
            .map(|s| u64::from_be_bytes(*s));
        let expected = raw_len
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= max_plain_bytes.min(MAX_DECOMPRESSED_FRAME_BYTES))
            .ok_or_else(|| corrupt("decompressed frame exceeds limit"))?;
        let (body, zerr) = (&payload[LEN_BYTES..], |e: io::Error| {
            Error::Corrupt(format!("zstd: {e}"))
        });
        let mut decoded = match scratch {
            Some(sc) => {
                sc.0.get_or_insert(zstd::bulk::Decompressor::new().map_err(zerr)?)
                    .decompress(body, expected)
            }
            None => zstd::bulk::decompress(body, expected),
        }
        .map_err(zerr)?;
        if decoded.len() == expected {
            Ok((uuid, counter, decoded))
        } else {
            decoded.zeroize();
            Err(corrupt("decompressed len mismatch"))
        }
    }
}
