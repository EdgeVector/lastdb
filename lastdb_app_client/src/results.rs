//! Reading one [`ReadResult`] of a read list as a page or as an [`Error`].

use lastdb_api::{ReadKeysPage, ReadRecordsPage, ReadResult};

use crate::error::{ApiError, Error, Result};

/// A failed read of a list answers inside HTTP 200, so its refusal carries status 200.
const ITEM_STATUS: u16 = 200;

/// The page or the refusal of one read. A failed read is a [`ReadResult::Error`], not an
/// `Err`: the list answers 200 and the other reads in it are good.
pub trait ReadResultExt {
    /// The refusal of this read, when it failed (status 200, no `Retry-After`).
    fn refusal(&self) -> Option<ApiError>;

    /// The page of records, or the failure of the read.
    ///
    /// # Errors
    /// The node's refusal of this read, or [`Error::Unexpected`] for a page of keys.
    fn into_records(self) -> Result<ReadRecordsPage>;

    /// The page of keys, or the failure of the read.
    ///
    /// # Errors
    /// The node's refusal of this read, or [`Error::Unexpected`] for a page of records.
    fn into_keys(self) -> Result<ReadKeysPage>;
}

impl ReadResultExt for ReadResult {
    fn refusal(&self) -> Option<ApiError> {
        match self {
            Self::Error(envelope) => Some(item_refusal(envelope.error.clone())),
            _ => None,
        }
    }

    fn into_records(self) -> Result<ReadRecordsPage> {
        match self {
            Self::Records(page) => Ok(page),
            Self::Error(envelope) => Err(item_refusal(envelope.error).into()),
            Self::Keys(_) => Err(Error::Unexpected("a page of keys, not records".into())),
        }
    }

    fn into_keys(self) -> Result<ReadKeysPage> {
        match self {
            Self::Keys(page) => Ok(page),
            Self::Error(envelope) => Err(item_refusal(envelope.error).into()),
            Self::Records(_) => Err(Error::Unexpected("a page of records, not keys".into())),
        }
    }
}

fn item_refusal(error: lastdb_api::Error) -> ApiError {
    ApiError {
        status: ITEM_STATUS,
        error,
        retry_after: None,
    }
}
