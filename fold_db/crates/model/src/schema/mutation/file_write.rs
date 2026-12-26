//! Sealed capability tokens for record file writes.

use crate::record_value::{FileChunks, FileMarker};
use disk_format::dto_store_replay::ReplayStampRow;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Default)]
pub struct FileWriteIssuer {
    identity: Arc<()>,
}

struct Issued<T> {
    issuer: Arc<()>,
    marker: FileMarker,
    data: T,
    chunks: Option<FileChunks>,
}

impl<T: PartialEq> PartialEq for Issued<T> {
    fn eq(&self, o: &Self) -> bool {
        Arc::ptr_eq(&self.issuer, &o.issuer)
            && self.marker == o.marker
            && self.data == o.data
            && self.chunks == o.chunks
    }
}

#[derive(Clone, PartialEq)]
pub struct SealedRecordFile {
    inner: Arc<Issued<Vec<u8>>>,
}

impl SealedRecordFile {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }
}

/// Native sealed rows for a chunked record file (`fb:…:cNNNN` in index order).
#[derive(Clone, PartialEq)]
pub struct SealedChunkedFile {
    inner: Arc<Issued<(FileChunks, Vec<Vec<u8>>)>>,
}

impl SealedChunkedFile {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }

    #[must_use]
    pub fn chunks(&self) -> &FileChunks {
        &self.inner.data.0
    }
}

#[derive(Clone, PartialEq)]
pub struct LocalFileReference {
    inner: Arc<Issued<PathBuf>>,
}

impl LocalFileReference {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.inner.data
    }

    /// Chunk map when this linked file is stored as native 16 MiB rows.
    #[must_use]
    pub fn chunks(&self) -> Option<&FileChunks> {
        self.inner.chunks.as_ref()
    }
}

/// A verified log entry whose attachment is fetched on first use. This
/// capability stays in memory and can only be admitted by its issuing store.
#[derive(Clone, PartialEq)]
pub struct DeferredRecordFile {
    inner: Arc<Issued<(String, String, u64)>>,
}

impl DeferredRecordFile {
    #[must_use]
    pub fn marker(&self) -> &FileMarker {
        &self.inner.marker
    }

    /// The ordering timestamp can be clamped during replay. The signed
    /// position remains the same.
    #[must_use]
    pub fn matches_position(&self, stamp: &ReplayStampRow) -> bool {
        let (signer, stream, seq) = &self.inner.data;
        signer == &stamp.signer && stream == &stamp.stream && *seq == stamp.seq
    }
}

impl FileWriteIssuer {
    #[must_use]
    pub fn issue(&self, marker: FileMarker, data: Vec<u8>) -> FileWrite {
        FileWrite::Put(SealedRecordFile {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data,
                chunks: None,
            }),
        })
    }

    #[must_use]
    pub fn issue_local(
        &self,
        marker: FileMarker,
        data: PathBuf,
        chunks: Option<FileChunks>,
    ) -> FileWrite {
        FileWrite::LocalPath(LocalFileReference {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data,
                chunks,
            }),
        })
    }

    #[must_use]
    pub fn issue_deferred(&self, marker: FileMarker, stamp: &ReplayStampRow) -> FileWrite {
        FileWrite::Deferred(DeferredRecordFile {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data: (stamp.signer.clone(), stamp.stream.clone(), stamp.seq),
                chunks: None,
            }),
        })
    }

    /// Issue sealed native chunk rows for a well-formed chunk map.
    #[must_use]
    pub fn issue_chunks(
        &self,
        marker: FileMarker,
        map: FileChunks,
        rows: Vec<Vec<u8>>,
    ) -> FileWrite {
        FileWrite::Chunks(SealedChunkedFile {
            inner: Arc::new(Issued {
                issuer: Arc::clone(&self.identity),
                marker,
                data: (map.clone(), rows),
                chunks: Some(map),
            }),
        })
    }

    #[must_use]
    pub fn admit_deferred(&self, file: &DeferredRecordFile) -> bool {
        Arc::ptr_eq(&self.identity, &file.inner.issuer)
    }

    #[must_use]
    pub fn admit(&self, file: SealedRecordFile) -> Option<Vec<u8>> {
        Arc::ptr_eq(&self.identity, &file.inner.issuer)
            .then(|| Arc::try_unwrap(file.inner).map_or_else(|p| p.data.clone(), |p| p.data))
    }

    #[must_use]
    pub fn admit_chunks(&self, file: SealedChunkedFile) -> Option<(FileChunks, Vec<Vec<u8>>)> {
        Arc::ptr_eq(&self.identity, &file.inner.issuer).then(|| {
            Arc::try_unwrap(file.inner)
                .map_or_else(|p| (p.data.0.clone(), p.data.1.clone()), |p| p.data)
        })
    }

    #[must_use]
    pub fn admit_local<'a>(&self, file: &'a LocalFileReference) -> Option<&'a Path> {
        Arc::ptr_eq(&self.identity, &file.inner.issuer).then_some(file.path())
    }
}

#[derive(Clone, PartialEq)]
pub enum FileWrite {
    Put(SealedRecordFile),
    /// Sealed native chunk rows for a file above one run value.
    Chunks(SealedChunkedFile),
    LocalPath(LocalFileReference),
    Deferred(DeferredRecordFile),
    /// Reserved for a confirmed missing file, preserving its record marker.
    Missing,
    Clear,
}

impl FileWrite {
    #[must_use]
    pub fn row_len(&self) -> usize {
        self.sealed_row().map_or(0, <[u8]>::len)
    }

    #[must_use]
    pub fn sealed_row(&self) -> Option<&[u8]> {
        match self {
            Self::Put(file) => Some(&file.inner.data),
            Self::Chunks(_)
            | Self::LocalPath(_)
            | Self::Deferred(_)
            | Self::Missing
            | Self::Clear => None,
        }
    }

    #[must_use]
    pub fn local_reference(&self) -> Option<&LocalFileReference> {
        match self {
            Self::LocalPath(file) => Some(file),
            Self::Put(_) | Self::Chunks(_) | Self::Deferred(_) | Self::Missing | Self::Clear => {
                None
            }
        }
    }

    #[must_use]
    pub fn chunked(&self) -> Option<&SealedChunkedFile> {
        match self {
            Self::Chunks(file) => Some(file),
            _ => None,
        }
    }
}

impl fmt::Debug for FileWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Put(file) => f
                .debug_struct("Put")
                .field("marker", file.marker())
                .field("row_bytes", &self.row_len())
                .finish(),
            Self::Chunks(file) => f
                .debug_struct("Chunks")
                .field("marker", file.marker())
                .field("chunks", &file.chunks().chunks.len())
                .finish(),
            Self::LocalPath(file) => f
                .debug_struct("LocalPath")
                .field("marker", file.marker())
                .finish_non_exhaustive(),
            Self::Deferred(_) => f.write_str("Deferred"),
            Self::Missing => f.write_str("Missing"),
            Self::Clear => f.write_str("Clear"),
        }
    }
}
