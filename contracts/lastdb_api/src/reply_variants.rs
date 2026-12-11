//! Each action reply converts into the reply union of its route, so a server handler answers
//! with the route's reply type (`Route::Reply`) and a wrong action reply does not compile.

use crate::databases_reply::{
    DatabasesBootstrapRelayReply, DatabasesDatabaseReply, DatabasesGrantReply,
    DatabasesGrantsReply, DatabasesHeadsReply, DatabasesListReply, DatabasesRelaysReply,
    DatabasesReply, DatabasesShareLinkReply, DatabasesStatusReply,
};
use crate::mailbox::{
    MailboxFetchReply, MailboxIdentityReply, MailboxOpenReply, MailboxRegisterVoucherReply,
    MailboxReply, MailboxSealReply, MailboxSignReply, MailboxUploadReply, MailboxVerifyReply,
};
use crate::owner::AppDeclareSchemaReply;
use crate::sdk_routes::SchemasListReply;

macro_rules! reply_variants {
    ($union:ident { $( $variant:ident($ty:ty) ),+ $(,)? }) => {
        $(
            impl From<$ty> for $union {
                fn from(reply: $ty) -> Self {
                    Self::$variant(reply)
                }
            }
        )+
    };
}

reply_variants!(DatabasesReply {
    List(DatabasesListReply),
    Database(DatabasesDatabaseReply),
    Schemas(SchemasListReply),
    Declare(AppDeclareSchemaReply),
    Grant(DatabasesGrantReply),
    Grants(DatabasesGrantsReply),
    Heads(DatabasesHeadsReply),
    Relays(DatabasesRelaysReply),
    BootstrapRelay(DatabasesBootstrapRelayReply),
    ShareLink(DatabasesShareLinkReply),
    Status(DatabasesStatusReply),
});

reply_variants!(MailboxReply {
    Identity(MailboxIdentityReply),
    Sign(MailboxSignReply),
    Verify(MailboxVerifyReply),
    Seal(MailboxSealReply),
    Open(MailboxOpenReply),
    RegisterVoucher(MailboxRegisterVoucherReply),
    Upload(MailboxUploadReply),
    Fetch(MailboxFetchReply),
});
