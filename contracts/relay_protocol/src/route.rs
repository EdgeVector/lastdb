//! Route paths and the error statuses of each route.

use crate::{relay_path, Route};

impl Route {
    /// Every route, in the order the OpenAPI document lists them.
    pub const ALL: [Self; 16] = [
        Self::AccountDatabases,
        Self::LogAppend,
        Self::LogRead,
        Self::LogStreams,
        Self::LogTrim,
        Self::BlobPut,
        Self::BlobGet,
        Self::BlobList,
        Self::BlobDrop,
        Self::AttachmentPut,
        Self::AttachmentGet,
        Self::AttachmentList,
        Self::AttachmentDrop,
        Self::DatabaseNamed,
        Self::DatabaseReset,
        Self::LogChanged,
    ];

    /// The path, which is also the path the signature covers.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::AccountDatabases => relay_path!("account/databases"),
            Self::LogAppend => relay_path!("log/append"),
            Self::LogRead => relay_path!("log/read"),
            Self::LogStreams => relay_path!("log/streams"),
            Self::LogTrim => relay_path!("log/trim"),
            Self::BlobPut => relay_path!("blob/put"),
            Self::BlobGet => relay_path!("blob/get"),
            Self::BlobList => relay_path!("blob/list"),
            Self::BlobDrop => relay_path!("blob/drop"),
            Self::AttachmentPut => relay_path!("attachment/put"),
            Self::AttachmentGet => relay_path!("attachment/get"),
            Self::AttachmentList => relay_path!("attachment/list"),
            Self::AttachmentDrop => relay_path!("attachment/drop"),
            Self::DatabaseNamed => relay_path!("database/named"),
            Self::DatabaseReset => relay_path!("database/reset"),
            Self::LogChanged => relay_path!("log/changed"),
        }
    }

    /// The route for a path, if it is one.
    #[must_use]
    pub fn from_path(path: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|route| route.path() == path)
    }

    /// The error statuses this route answers, beside 200. Each carries an [`crate::ErrorAnswer`].
    #[must_use]
    pub const fn error_statuses(self) -> &'static [u16] {
        match self {
            Self::LogAppend
            | Self::BlobPut
            | Self::BlobDrop
            | Self::AttachmentPut
            | Self::AttachmentDrop => &[400, 401, 403, 404, 409, 426, 429, 500],
            Self::LogRead => &[400, 401, 403, 404, 410, 426, 429, 500],
            Self::LogStreams
            | Self::BlobList
            | Self::AttachmentList
            | Self::DatabaseNamed
            | Self::LogChanged => &[400, 401, 403, 426, 429, 500],
            Self::LogTrim | Self::BlobGet | Self::AttachmentGet => {
                &[400, 401, 403, 404, 426, 429, 500]
            }
            Self::AccountDatabases | Self::DatabaseReset => &[400, 401, 403, 409, 426, 429, 500],
        }
    }
}
