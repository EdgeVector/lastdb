//! Typed `POST /v1/x/databases` helpers on [`Client`].

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::client::Client;
use crate::contract::{
    DatabasesAcceptLinkRequest, DatabasesBootstrapRelayReply, DatabasesBootstrapRelayRequest,
    DatabasesCreateRequest, DatabasesDatabaseReply, DatabasesDeclareReply, DatabasesDeclareRequest,
    DatabasesGrantReply, DatabasesGrantRequest, DatabasesGrantsReply, DatabasesGrantsRequest,
    DatabasesHeadsReply, DatabasesHeadsRequest, DatabasesListReply, DatabasesListRequest,
    DatabasesPublicationStatusRequest, DatabasesRelaysReply, DatabasesRelaysRequest,
    DatabasesRemoveMemberRequest, DatabasesRequest, DatabasesSchemasReply, DatabasesSchemasRequest,
    DatabasesShareLinkReply, DatabasesShareLinkRequest, DatabasesStatusReply,
    DatabasesWriteStatusRequest,
};
use crate::error::{Error, Result};

impl Client {
    /// Send a typed `POST /v1/x/databases` request with an optional `Idempotency-Key` header
    /// (used by `action: "create"` and `action: "grant"`).
    ///
    /// # Errors
    /// A serialization error, transport failure, or the node's refusal.
    pub fn databases_request(
        &self,
        request: &DatabasesRequest,
        idempotency_key: Option<&str>,
    ) -> Result<Value> {
        let body = serde_json::to_value(request)
            .map_err(|error| Error::Request(format!("the databases request: {error}")))?;
        self.databases_with_idempotency_key(&body, idempotency_key)
    }

    /// `POST /v1/x/databases` (`action = "list"`): list registered databases.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn list_databases(&self) -> Result<DatabasesListReply> {
        self.typed_databases(&DatabasesRequest::List(DatabasesListRequest {}), None)
    }

    /// `POST /v1/x/databases` (`action = "create"`): create or join an owned database.
    /// Pass `idempotency_key` (1..=128 visible ASCII bytes) to derive a retry-stable database ID.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn create_database(
        &self,
        request: &DatabasesCreateRequest,
        idempotency_key: Option<&str>,
    ) -> Result<DatabasesDatabaseReply> {
        self.typed_databases(&DatabasesRequest::Create(request.clone()), idempotency_key)
    }

    /// `POST /v1/x/databases` (`action = "accept"`): register a shared database from a share link.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn accept_database(
        &self,
        request: &DatabasesAcceptLinkRequest,
    ) -> Result<DatabasesDatabaseReply> {
        self.typed_databases(&DatabasesRequest::Accept(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "schemas"`): list loaded schemas as the raw contract reply.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn schemas_database(
        &self,
        request: &DatabasesSchemasRequest,
    ) -> Result<DatabasesSchemasReply> {
        self.typed_databases(&DatabasesRequest::Schemas(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "declare_schema"`): declare an app-owned schema.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn declare_schema(
        &self,
        request: &DatabasesDeclareRequest,
    ) -> Result<DatabasesDeclareReply> {
        self.typed_databases(&DatabasesRequest::DeclareSchema(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "grant"`): grant a role on a shared database.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn grant_member(&self, request: &DatabasesGrantRequest) -> Result<DatabasesGrantReply> {
        self.grant_member_with_idempotency_key(request, None)
    }

    /// `POST /v1/x/databases` (`action = "grant"`) with an optional `Idempotency-Key` header
    /// binding one durable grant acknowledgement across retries.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn grant_member_with_idempotency_key(
        &self,
        request: &DatabasesGrantRequest,
        idempotency_key: Option<&str>,
    ) -> Result<DatabasesGrantReply> {
        self.typed_databases(&DatabasesRequest::Grant(request.clone()), idempotency_key)
    }

    /// `POST /v1/x/databases` (`action = "remove_member"`): revoke a member's grant.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn remove_member(
        &self,
        request: &DatabasesRemoveMemberRequest,
    ) -> Result<DatabasesGrantReply> {
        self.typed_databases(&DatabasesRequest::RemoveMember(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "grants"`): list active grants on a database.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn list_grants(&self, request: &DatabasesGrantsRequest) -> Result<DatabasesGrantsReply> {
        self.typed_databases(&DatabasesRequest::Grants(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "heads"`): list device stream heads on a database.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn list_heads(&self, request: &DatabasesHeadsRequest) -> Result<DatabasesHeadsReply> {
        self.typed_databases(&DatabasesRequest::Heads(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "relays"`): list relay URLs of a database.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn list_relays(&self, request: &DatabasesRelaysRequest) -> Result<DatabasesRelaysReply> {
        self.typed_databases(&DatabasesRequest::Relays(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "bootstrap_relay"`): read the bootstrap relay URL.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn bootstrap_relay(
        &self,
        request: &DatabasesBootstrapRelayRequest,
    ) -> Result<DatabasesBootstrapRelayReply> {
        self.typed_databases(&DatabasesRequest::BootstrapRelay(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "share_link"`): mint a share link for a database.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn share_link(
        &self,
        request: &DatabasesShareLinkRequest,
    ) -> Result<DatabasesShareLinkReply> {
        self.typed_databases(&DatabasesRequest::ShareLink(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "write_status"`): poll a pending proposal's status.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn write_status(
        &self,
        request: &DatabasesWriteStatusRequest,
    ) -> Result<DatabasesStatusReply> {
        self.typed_databases(&DatabasesRequest::WriteStatus(request.clone()), None)
    }

    /// `POST /v1/x/databases` (`action = "publication_status"`): check whether an exact grant
    /// authored on this device has been durably acknowledged by the relay.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or an unexpected reply shape.
    pub fn publication_status(
        &self,
        request: &DatabasesPublicationStatusRequest,
    ) -> Result<DatabasesGrantReply> {
        self.typed_databases(&DatabasesRequest::PublicationStatus(request.clone()), None)
    }

    fn typed_databases<R: DeserializeOwned>(
        &self,
        request: &DatabasesRequest,
        idempotency_key: Option<&str>,
    ) -> Result<R> {
        let value = self.databases_request(request, idempotency_key)?;
        serde_json::from_value(value)
            .map_err(|error| Error::Unexpected(format!("the databases reply: {error}")))
    }
}
