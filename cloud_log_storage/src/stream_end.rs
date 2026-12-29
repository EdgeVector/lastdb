//! The end file of a stream: the number of the last log file that the service gave its writer
//! an upload URL for.
//!
//! The service writes it before it hands out the URL, so it is never behind a stored file. The
//! last file it names may still be on its way. It lies beside the files of its stream and goes
//! with them, so a stream that had files and has no end file has moved to another prefix.
//! The number only bounds a read. The signed chain says what the files hold.

use serde::{Deserialize, Serialize};

use super::{hex, BundleIndex, ObjectKey};

/// The largest end file a reader accepts.
pub const STREAM_END_LIMIT: usize = 128;

/// The content of an end file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamEnd {
    pub last_bundle_index: BundleIndex,
    /// The log goes on under another prefix. The directory names it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub moved: bool,
}

/// The key of the end file beside the log file at `bundle`. `None` for any other object.
#[must_use]
pub fn stream_end_key(bundle: &str) -> Option<String> {
    let (files, index) = bundle.rsplit_once('/')?;
    index.parse().ok().and_then(BundleIndex::new)?;
    let (folder, stream) = files.rsplit_once('/')?;
    let root = folder.strip_suffix("/published")?;
    Some(format!("{root}/end/{}", hex(stream).ok()?))
}

impl ObjectKey {
    /// The end file of the stream that this log file belongs to. `None` for any other object.
    #[must_use]
    pub fn stream_end(&self) -> Option<Self> {
        stream_end_key(&self.0).map(Self)
    }
}
