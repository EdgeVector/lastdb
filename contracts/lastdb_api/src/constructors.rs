//! One constructor for each type a client sends. Every contract type is `#[non_exhaustive]`
//! outside this workspace, so a struct literal does not build one: `new` takes the fields a
//! request must carry, and the caller sets an optional field on the value it returns.
//! A literal tag (`op`, `action`, `keys_only`) is set by `new`.
// lint:file-size-ok one flat constructor per request type, no logic

#[allow(clippy::wildcard_imports)]
use crate::*;

impl crate::sdk_routes::AcceptDatabaseLinkRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(link: String) -> Self {
        Self { link, name: None }
    }
}

impl crate::app_bind::AppBindExtensionRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(app: String) -> Self {
        Self {
            app,
            database: None,
            launcher_dir: None,
        }
    }
}

impl crate::owner::AppBindRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(app: String) -> Self {
        Self {
            app,
            database: None,
        }
    }
}

impl crate::owner::AppDeclareSchemaRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(app_id: String, schema: DatabasesSchema) -> Self {
        Self {
            database: None,
            app_id,
            schema,
            intent: None,
            retention: None,
        }
    }
}

impl crate::owner::AppRegisterAccess {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            read: <AppRegisterNameList>::default(),
            write: <AppRegisterNameList>::default(),
            extensions: std::collections::BTreeSet::new(),
        }
    }
}

impl crate::owner::AppRegisterRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(app: String, app_api_version: u32) -> Self {
        Self {
            app,
            app_api_version,
            access: <AppRegisterAccess>::default(),
            data: None,
        }
    }
}

impl crate::owner::AppUnregisterRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(app: String) -> Self {
        Self { app }
    }
}

impl crate::route::BackupSnapshotQuery {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            nonce: None,
            sweep: None,
        }
    }
}

impl crate::owner_admin::BackupSnapshotRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            sweep: false,
            erase_old_backup: false,
            erase_relay_copy: false,
        }
    }
}

impl crate::changes::ChangesRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            after: None,
            limit: None,
            schemas: None,
            refresh: None,
        }
    }
}

impl crate::sdk_routes::CreateDatabaseRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(name: String) -> Self {
        Self {
            name,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesAcceptLinkRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(link: String) -> Self {
        Self {
            action: crate::databases_req::ActionAccept,
            link,
            name: None,
        }
    }
}

impl crate::databases_req::DatabasesBootstrapRelayRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionBootstrapRelay,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesCreateRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(name: String) -> Self {
        Self {
            action: crate::databases_req::ActionCreate,
            name,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesDeclareRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: DatabasesSchema) -> Self {
        Self {
            action: crate::databases_req::ActionDeclareSchema,
            database: None,
            schema,
            intent: None,
            retention: None,
            app_id: None,
        }
    }
}

impl crate::databases_req::DatabasesGrantRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(grantee: GranteeSelector, role: Role) -> Self {
        Self {
            action: crate::databases_req::ActionGrant,
            database: None,
            grantee,
            role,
            until_ms: None,
            period_ms: None,
            renew_until_ms: None,
        }
    }
}

impl crate::databases_req::DatabasesGrantsRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionGrants,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesHeadsRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionHeads,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesListRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionList,
        }
    }
}

impl crate::databases_req::DatabasesPublicationStatusRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(entry_id: String, seq: u64) -> Self {
        Self {
            action: crate::databases_req::ActionPublicationStatus,
            database: None,
            entry_id,
            seq,
        }
    }
}

impl crate::databases_req::DatabasesRelaysRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionRelays,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesRemoveMemberRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(grantee: GranteeSelector) -> Self {
        Self {
            action: crate::databases_req::ActionRemoveMember,
            database: None,
            grantee,
        }
    }
}

impl crate::databases_req::DatabasesRetention {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(ttl_ms: u64) -> Self {
        Self {
            ttl_ms,
            confirm_expire_existing: None,
        }
    }
}

impl crate::schema_def::DatabasesSchema {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(name: String, record_keys: SchemaRecordKeys) -> Self {
        Self {
            name,
            descriptive_name: None,
            purpose_statement: None,
            record_keys,
            file_required: false,
            fields: std::collections::BTreeMap::new(),
        }
    }
}

impl crate::schema_def::DeclaredField {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(field_type: SchemaFieldValueType) -> Self {
        Self {
            field_type,
            key: None,
            description: None,
            classifications: Vec::new(),
            interest_category: None,
            version: None,
        }
    }
}

impl crate::databases_req::DatabasesSchemasRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionSchemas,
            database: None,
            include_full: None,
            include_definition_ids: None,
        }
    }
}

impl crate::databases_req::DatabasesShareLinkRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::databases_req::ActionShareLink,
            database: None,
        }
    }
}

impl crate::databases_req::DatabasesWriteStatusRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(mutation_id: String) -> Self {
        Self {
            action: crate::databases_req::ActionWriteStatus,
            database: None,
            mutation_id,
        }
    }
}

impl crate::owner_admin::DatabaseScopeRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self { database: None }
    }
}

impl crate::route::DatabaseScopeQuery {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self { database: None }
    }
}

impl crate::owner_admin::DbAlternateKeysRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(action: DbAlternateKeysAction) -> Self {
        Self {
            database: None,
            action,
            schema: None,
        }
    }
}

impl crate::owner_admin::DbCleanupRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            request_id: None,
        }
    }
}

impl crate::owner_admin::DbStorageRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            inventory: false,
        }
    }
}

impl crate::owner_admin::DbSchemaRetentionRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(action: DbSchemaRetentionAction, schema: String) -> Self {
        Self {
            database: None,
            action,
            schema,
            ttl_ms: None,
            hash_partitions: Vec::new(),
            confirm_expire_existing: false,
            cursor: None,
            limit: None,
        }
    }
}

impl crate::route::DeleteLedgerQuery {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            limit: None,
        }
    }
}

impl crate::owner::DropSchemaByName {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: String) -> Self {
        Self {
            database: None,
            schema,
            must_exist: false,
        }
    }
}

impl crate::owner::DropSchemasOfApp {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(owner_app: String) -> Self {
        Self {
            database: None,
            owner_app,
            must_exist: false,
        }
    }
}

impl crate::write::FileLink {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(path: String) -> Self {
        Self {
            path,
            name: None,
            media_type: None,
        }
    }
}

impl crate::types::KeyInput {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(hash: String) -> Self {
        Self { hash, range: None }
    }
}

impl crate::route::ListSchemasQuery {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            database: None,
            include_full: None,
            include_definition_ids: None,
            include_definitions: None,
        }
    }
}

impl crate::mailbox::MailboxFetchRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(kind: MailboxKind, address: String) -> Self {
        Self {
            action: crate::mailbox::MailboxActionFetch,
            kind,
            address,
            environment: None,
        }
    }
}

impl crate::mailbox::MailboxHeader {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(kind: MailboxKind, address: String, issued_at_ms: String) -> Self {
        Self {
            version: crate::mailbox::MailboxHeaderVersion,
            kind,
            address,
            issued_at_ms,
        }
    }
}

impl crate::mailbox::MailboxIdentityRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            action: crate::mailbox::MailboxActionIdentity,
        }
    }
}

impl crate::mailbox::MailboxOpenRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(object: String) -> Self {
        Self {
            action: crate::mailbox::MailboxActionOpen,
            object,
        }
    }
}

impl crate::mailbox::MailboxRegisterVoucherRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(voucher_hash: String, address: String, ends_at_ms: u64) -> Self {
        Self {
            action: crate::mailbox::MailboxActionRegisterVoucher,
            voucher_hash,
            address,
            ends_at_ms,
            environment: None,
        }
    }
}

impl crate::mailbox::MailboxSealRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(header: MailboxHeader, recipient_key: String, plaintext: String) -> Self {
        Self {
            action: crate::mailbox::MailboxActionSeal,
            header,
            recipient_key,
            plaintext,
        }
    }
}

impl crate::mailbox::MailboxSignRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(purpose: String, payload: crate::AnyJson) -> Self {
        Self {
            action: crate::mailbox::MailboxActionSign,
            purpose,
            payload,
        }
    }
}

impl crate::mailbox::MailboxUploadRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(object: String) -> Self {
        Self {
            action: crate::mailbox::MailboxActionUpload,
            object,
            voucher: None,
            environment: None,
        }
    }
}

impl crate::mailbox::MailboxVerifyRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(purpose: String, statement: String) -> Self {
        Self {
            action: crate::mailbox::MailboxActionVerify,
            purpose,
            statement,
        }
    }
}

impl crate::owner::PrepareStopRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new() -> Self {
        Self {
            upload: false,
            deadline_ms: <u64>::default(),
            hold_ms: <u64>::default(),
        }
    }
}

impl crate::range::RangeAll {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(hash: String) -> Self {
        Self {
            kind: crate::range::RangeKindAll,
            hash,
        }
    }
}

impl crate::range::RangeBounds {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(hash: String, start: String, end: String) -> Self {
        Self {
            kind: crate::range::RangeKindBounds,
            hash,
            start,
            end,
        }
    }
}

impl crate::range::RangeFieldFrom {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(start: Vec<OrderValue>) -> Self {
        Self {
            kind: crate::range::RangeKindFieldFrom,
            hash: None,
            start,
            end: None,
        }
    }
}

impl crate::range::RangeFieldPrefix {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(prefix: Vec<OrderValue>) -> Self {
        Self {
            kind: crate::range::RangeKindFieldPrefix,
            hash: None,
            prefix,
        }
    }
}

impl crate::range::RangeFieldUntil {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(end: Vec<OrderValue>) -> Self {
        Self {
            kind: crate::range::RangeKindFieldUntil,
            hash: None,
            end,
        }
    }
}

impl crate::range::RangePrefix {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(hash: String, prefix: String) -> Self {
        Self {
            kind: crate::range::RangeKindPrefix,
            hash,
            prefix,
        }
    }
}

impl crate::read::ReadByKey {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: SchemaName, key: KeyInput) -> Self {
        Self {
            kind: crate::read::ReadKindKey,
            database: None,
            schema,
            key,
            via: None,
            limit: None,
            cursor: None,
            keys_only: None,
            file: None,
            file_dir: None,
        }
    }
}

impl crate::read::ReadByRange {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: SchemaName, range: Range) -> Self {
        Self {
            kind: crate::read::ReadKindRange,
            database: None,
            schema,
            range,
            via: None,
            limit: None,
            cursor: None,
            keys_only: None,
            file: None,
            file_dir: None,
        }
    }
}

impl crate::read::ReadKeyList {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: SchemaName) -> Self {
        Self {
            kind: crate::read::ReadKindKeyList,
            database: None,
            schema,
            limit: None,
            cursor: None,
        }
    }
}

impl crate::read::ReadRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(reads: Vec<ReadItem>) -> Self {
        Self { reads }
    }
}

impl crate::schema_parts::SchemaOrderBy {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(order_by: Vec<SchemaOrderPart>) -> Self {
        Self { order_by }
    }
}

impl crate::schema_parts::SchemaOrderedField {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(field: String) -> Self {
        Self {
            field,
            order: <SchemaFieldOrder>::default(),
        }
    }
}

impl crate::schema_parts::SchemaRecordKeyDefinition {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(kind: SchemaRecordKeyKind) -> Self {
        Self {
            kind,
            range_type: None,
        }
    }
}

impl crate::schema_parts::SchemaRecordKeys {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(primary: SchemaRecordKeyDefinition) -> Self {
        Self { primary }
    }
}

impl crate::owner::SeedSystemSchemaRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: DatabasesSchema) -> Self {
        Self {
            database: None,
            schema,
            isolated_copy: false,
        }
    }
}

impl crate::write::WriteCreate {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: SchemaName, key: KeyInput, record: FieldValues) -> Self {
        Self {
            schema,
            op: crate::write::OpCreate,
            key,
            record,
            file: None,
            inline_file: None,
        }
    }
}

impl crate::write::WriteDelete {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: SchemaName, key: KeyInput, revision: String) -> Self {
        Self {
            schema,
            op: crate::write::OpDelete,
            key,
            revision,
        }
    }
}

impl crate::write::WriteReplace {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(schema: SchemaName, key: KeyInput, record: FieldValues, revision: String) -> Self {
        Self {
            schema,
            op: crate::write::OpReplace,
            key,
            record,
            revision,
            file: <FilePatch>::default(),
            inline_file: <FilePatch>::default(),
        }
    }
}

impl crate::write::WriteRequest {
    /// The value with the required fields; every optional field is absent.
    #[must_use]
    pub fn new(mutations: Vec<WriteItem>) -> Self {
        Self {
            database: None,
            mutations,
        }
    }
}

impl crate::transfers::TransfersProgressRequest {
    /// A request that lists every active transfer.
    #[must_use]
    pub fn new() -> Self {
        Self { sha: None }
    }
}

impl crate::transfers::FileTransferProgress {
    /// A transferring row with the required counters; chunk counters are absent.
    #[must_use]
    pub fn new(
        sha: String,
        direction: crate::transfers::TransferDirection,
        bytes_done: u64,
        bytes_total: u64,
    ) -> Self {
        Self {
            sha,
            direction,
            bytes_done,
            bytes_total,
            chunks_done: None,
            chunks_total: None,
            state: crate::transfers::TransferState::Transferring,
        }
    }
}

impl crate::transfers::TransfersProgressReply {
    /// A reply that lists the given transfers.
    #[must_use]
    pub fn new(transfers: Vec<crate::transfers::FileTransferProgress>) -> Self {
        Self { transfers }
    }
}
