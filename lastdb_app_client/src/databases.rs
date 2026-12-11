//! `POST /v1/x/databases` ([`DatabasesRoute`]) on [`Client`]: one action per call. Each action
//! is a contract request struct, and the reply is the reply type the contract gives that action
//! ([`lastdb_api::ActionRequest::Reply`]).

use lastdb_api::limits::headers::IDEMPOTENCY_KEY;
use lastdb_api::route::DatabasesRoute;
use lastdb_api::{
    ActionRequest, AppDeclareSchemaReply, DatabasesAcceptLinkRequest, DatabasesBootstrapRelayReply,
    DatabasesBootstrapRelayRequest, DatabasesCreateRequest, DatabasesDatabaseReply,
    DatabasesDeclareRequest, DatabasesGrantReply, DatabasesGrantRequest, DatabasesGrantsReply,
    DatabasesGrantsRequest, DatabasesHeadsReply, DatabasesHeadsRequest, DatabasesListReply,
    DatabasesListRequest, DatabasesPublicationStatusRequest, DatabasesRelaysReply,
    DatabasesRelaysRequest, DatabasesRemoveMemberRequest, DatabasesSchemasRequest,
    DatabasesShareLinkReply, DatabasesShareLinkRequest, DatabasesStatusReply,
    DatabasesWriteStatusRequest, SchemasListReply,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::client::Client;
use crate::error::Result;

/// One action of the `/v1/x/databases` request union. Only the contract's databases action
/// structs implement it, so a mailbox action cannot be sent here.
pub trait DatabasesAction: ActionRequest + Serialize {}

macro_rules! databases_actions {
    ($($request:ty),+ $(,)?) => {
        $( impl DatabasesAction for $request {} )+
    };
}

databases_actions!(
    DatabasesListRequest,
    DatabasesCreateRequest,
    DatabasesAcceptLinkRequest,
    DatabasesSchemasRequest,
    DatabasesDeclareRequest,
    DatabasesGrantRequest,
    DatabasesRemoveMemberRequest,
    DatabasesGrantsRequest,
    DatabasesHeadsRequest,
    DatabasesRelaysRequest,
    DatabasesBootstrapRelayRequest,
    DatabasesShareLinkRequest,
    DatabasesWriteStatusRequest,
    DatabasesPublicationStatusRequest,
);

impl Client {
    /// Send one databases action, with an optional `Idempotency-Key` header (read by `create`
    /// and `grant`), and parse the reply type of that action.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or a reply that is not the action's reply type.
    pub fn databases<A>(&self, request: &A, idempotency_key: Option<&str>) -> Result<A::Reply>
    where
        A: DatabasesAction,
        A::Reply: DeserializeOwned,
    {
        let headers: Vec<(&str, String)> = idempotency_key
            .map(|key| (IDEMPOTENCY_KEY, key.to_owned()))
            .into_iter()
            .collect();
        self.call_action::<DatabasesRoute, A>(request, &headers)
    }

    /// `action = "list"`: the databases of this node.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn list_databases(&self) -> Result<DatabasesListReply> {
        self.databases(&DatabasesListRequest::default(), None)
    }

    /// `action = "create"`: create or join an owned database. Pass `idempotency_key`
    /// (1..=128 visible ASCII bytes) to derive a retry-stable database id.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn create_database(
        &self,
        request: &DatabasesCreateRequest,
        idempotency_key: Option<&str>,
    ) -> Result<DatabasesDatabaseReply> {
        self.databases(request, idempotency_key)
    }

    /// `action = "accept"`: register a shared database from a share link.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn accept_database(
        &self,
        request: &DatabasesAcceptLinkRequest,
    ) -> Result<DatabasesDatabaseReply> {
        self.databases(request, None)
    }

    /// `action = "schemas"`: the schemas of a database, the app-socket twin of the owner
    /// route `GET /api/schemas`. `DatabasesSchemasRequest::default()` lists the default
    /// database.
    ///
    /// # Errors
    /// As [`Client::databases`]; an unknown database is `not_found`.
    pub fn list_schemas(&self, request: &DatabasesSchemasRequest) -> Result<SchemasListReply> {
        self.databases(request, None)
    }

    /// `action = "declare_schema"`: declare an app-owned schema.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn declare_schema(
        &self,
        request: &DatabasesDeclareRequest,
    ) -> Result<AppDeclareSchemaReply> {
        self.databases(request, None)
    }

    /// `action = "grant"`: grant a role on a shared database.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn grant_member(&self, request: &DatabasesGrantRequest) -> Result<DatabasesGrantReply> {
        self.databases(request, None)
    }

    /// `action = "grant"` with an optional `Idempotency-Key` header binding one durable grant
    /// acknowledgement across retries.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn grant_member_with_idempotency_key(
        &self,
        request: &DatabasesGrantRequest,
        idempotency_key: Option<&str>,
    ) -> Result<DatabasesGrantReply> {
        self.databases(request, idempotency_key)
    }

    /// `action = "remove_member"`: stop renewing a member's grant.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn remove_member(
        &self,
        request: &DatabasesRemoveMemberRequest,
    ) -> Result<DatabasesGrantReply> {
        self.databases(request, None)
    }

    /// `action = "grants"`: the active grants of a database.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn list_grants(&self, request: &DatabasesGrantsRequest) -> Result<DatabasesGrantsReply> {
        self.databases(request, None)
    }

    /// `action = "heads"`: the device stream heads of a database.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn list_heads(&self, request: &DatabasesHeadsRequest) -> Result<DatabasesHeadsReply> {
        self.databases(request, None)
    }

    /// `action = "relays"`: the relay URLs of a database.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn list_relays(&self, request: &DatabasesRelaysRequest) -> Result<DatabasesRelaysReply> {
        self.databases(request, None)
    }

    /// `action = "bootstrap_relay"`: the bootstrap relay URL.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn bootstrap_relay(
        &self,
        request: &DatabasesBootstrapRelayRequest,
    ) -> Result<DatabasesBootstrapRelayReply> {
        self.databases(request, None)
    }

    /// `action = "share_link"`: mint a share link for a database.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn share_link(
        &self,
        request: &DatabasesShareLinkRequest,
    ) -> Result<DatabasesShareLinkReply> {
        self.databases(request, None)
    }

    /// `action = "write_status"`: what became of a pending write.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn write_status(
        &self,
        request: &DatabasesWriteStatusRequest,
    ) -> Result<DatabasesStatusReply> {
        self.databases(request, None)
    }

    /// `action = "publication_status"`: whether an exact grant authored on this device has been
    /// durably acknowledged by the relay.
    ///
    /// # Errors
    /// As [`Client::databases`].
    pub fn publication_status(
        &self,
        request: &DatabasesPublicationStatusRequest,
    ) -> Result<DatabasesGrantReply> {
        self.databases(request, None)
    }
}
