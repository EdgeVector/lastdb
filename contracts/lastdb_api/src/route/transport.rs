//! Socket, method and body rules shared by the typed routes.

/// HTTP method of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    Get,
    Post,
}

impl Method {
    /// The method as HTTP spells it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

/// The socket that serves a route. The owner socket also serves every app route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Surface {
    /// The app socket (`apps.sock`) and the owner socket.
    App,
    /// The owner socket (`owner.sock`) only.
    Owner,
}

impl Surface {
    /// Payment failures concern owner account operations only.
    #[must_use]
    pub const fn allows_error(self, code: crate::ErrorCode) -> bool {
        !matches!((self, code), (Self::App, crate::ErrorCode::PaymentRequired))
    }
}

/// How a route carries its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Body {
    /// A required JSON body of the request type.
    Json,
    /// An optional JSON body of the request type. An empty body is the type's default.
    OptionalJson,
    /// Query parameters named by the fields of the request type. No body.
    Query,
    /// No body and no query parameters. The request type is [`NoRequest`].
    None,
}

impl crate::ReadRequest {
    pub(super) fn matches_reply(&self, reply: &crate::ReadReply) -> bool {
        !self.reads.is_empty() && reply.results.len() == self.reads.len()
    }
}

impl crate::WriteItem {
    /// Proposals cannot link or clear a file.
    #[must_use]
    pub fn has_file_change(&self) -> bool {
        match self {
            Self::Create(m) => m.file.is_some() || m.inline_file.is_some(),
            Self::Replace(m) => !m.file.is_absent() || !m.inline_file.is_absent(),
            Self::Delete(_) => false,
        }
    }
}

impl crate::WriteRequest {
    pub(super) fn matches_reply(&self, reply: &crate::WriteReply) -> bool {
        match reply {
            crate::WriteReply::Applied(result) => {
                result.written > 0
                    && result.written == self.mutations.len()
                    && result.revisions.len() == result.written
            }
            crate::WriteReply::Pending(pending) => {
                pending.submission_sequence > 0
                    && matches!(self.mutations.as_slice(), [item] if !item.has_file_change())
            }
        }
    }
}
