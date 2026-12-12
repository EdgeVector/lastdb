//! The item results a client may send again one by one.

use crate::error::ErrorEnvelope;
use crate::read::ReadResult;

/// A reply list item that is either one item's answer or one item's refusal. A client of a
/// route with [`RouteInfo::item_retry`] reads the refusal to send that item again.
pub trait ItemResult {
    /// The refusal of this item, when the item failed.
    fn item_error(&self) -> Option<&ErrorEnvelope>;
}

impl ItemResult for ReadResult {
    fn item_error(&self) -> Option<&ErrorEnvelope> {
        match self {
            Self::Error(envelope) => Some(envelope),
            Self::Records(_) | Self::Keys(_) => None,
        }
    }
}
