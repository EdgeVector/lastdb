//! Database list, schema catalog, primary keys, declare, and membership reads.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use lastdb_api::databases_req::ActionGrants;
use lastdb_api::limits::headers::IDEMPOTENCY_KEY;
use lastdb_api::limits::{READS_PER_REQUEST, READ_PAGE_CAP};
use lastdb_api::read::{ReadByKey, ReadItem, ReadKeyList, ReadResult};
use lastdb_api::route::{
    AppsDeclareSchemaRoute, DatabasesCreateRoute, DatabasesListRoute, DatabasesRoute,
    ListSchemasRoute, ReadRoute, VersionRoute, WriteRoute,
};
use lastdb_api::write::{OpCreate, WriteCreate, WriteItem, WriteReply, WriteRequest};
use lastdb_api::Route;
use lastdb_api::{
    AppDeclareSchemaRequest, CreateDatabaseRequest, DatabaseName, DatabaseSelector,
    DatabasesGrantsRequest, DatabasesListItem, DatabasesReply, DatabasesRequest, DatabasesSchema,
    DeclaredField, ErrorCode, Key, KeyInput, ListSchemasQuery, SchemaDefinition, SchemaFieldKey,
    SchemaListRow, SchemaName, SchemaRecordKeyKind, VersionReply,
};

use crate::uds_client::{describe, Client};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AppNamespace {
    first_current: u32,
    current: String,
    legacy: String,
    list_builds: Vec<String>,
    pascal_map_builds: Vec<String>,
}

/// One primary key as `(hash, range)`.
pub(super) type RecordKey = (String, Option<String>);

pub(super) const WRITE_BATCH: usize = 100;
pub(super) const WRITE_BYTES: usize = 2_000_000;
pub(super) const READ_OUTER: usize = 10 * READS_PER_REQUEST;

/// The version belongs to this copy operation and this socket only.
pub(super) struct Endpoint {
    path: PathBuf,
    namespace: AppNamespace,
    pub(super) version: VersionReply,
}

impl Endpoint {
    // Owner versions restarted at 1. Two pre-freeze nightlies also shared
    // app API 6 with the current build before the catalog and route change.
    fn previous_catalog(&self) -> bool {
        self.version.app_api_version < 6
            || self.namespace.list_builds.contains(&self.version.build)
            || self
                .namespace
                .pascal_map_builds
                .contains(&self.version.build)
    }

    pub(super) fn connect(path: &Path) -> Result<Self, String> {
        let version = Client::at(path)
            .any_build()
            .timeout(lastdb_node::lastdb_uds::admin_handler_timeout())
            .get::<VersionRoute>()
            .map_err(|error| format!("{}: {}", VersionRoute::PATH, describe(&error)))?;
        Ok(Self {
            namespace: serde_json::from_str(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../scripts/app_namespace.json"
            )))
            .map_err(|error| format!("app namespace: {error}"))?,
            path: path.to_owned(),
            version,
        })
    }
}

pub(super) fn client(socket: &Endpoint) -> Client {
    let client = Client::at(&socket.path)
        .any_build()
        .timeout(lastdb_node::lastdb_uds::admin_handler_timeout());
    if socket.version.app_api_version < socket.namespace.first_current {
        client.legacy_app_routes(&socket.namespace.current, &socket.namespace.legacy)
    } else {
        client
    }
}

pub(super) fn database_rows(socket: &Endpoint) -> Result<Vec<DatabasesListItem>, String> {
    if socket.version.app_api_version == 5 {
        return super::previous_read::databases(&client(socket))
            .map_err(|error| format!("{}: {}", DatabasesListRoute::PATH, describe(&error)));
    }
    Ok(client(socket)
        .get::<DatabasesListRoute>()
        .map_err(|error| format!("{}: {}", DatabasesListRoute::PATH, describe(&error)))?
        .databases)
}

/// `(default, owned non-default, joined)`. A joined row names its publisher.
pub(super) fn split_databases(
    rows: &[DatabasesListItem],
) -> (
    Option<&DatabasesListItem>,
    Vec<&DatabasesListItem>,
    Vec<&DatabasesListItem>,
) {
    let default = rows.iter().find(|row| row.default == Some(true));
    let owned = rows
        .iter()
        .filter(|row| row.default != Some(true) && row.owner.is_none())
        .collect();
    let joined = rows
        .iter()
        .filter(|row| row.default != Some(true) && row.owner.is_some())
        .collect();
    (default, owned, joined)
}

pub(super) fn catalog(
    socket: &Endpoint,
    database: Option<&str>,
) -> Result<BTreeMap<String, SchemaListRow>, String> {
    let (client, database) = match database {
        Some(db) if socket.previous_catalog() => (client(socket).previous_database_path(db), None),
        db => (client(socket), db.map(str::to_owned)),
    };
    let query = ListSchemasQuery {
        database,
        include_full: Some(true),
        include_definition_ids: Some(true),
        include_definitions: Some(true),
    };
    let reply = if socket.previous_catalog() {
        client.call::<super::previous_catalog::PreviousCatalog>(&query)
    } else {
        client.call::<ListSchemasRoute>(&query)
    }
    .map_err(|error| format!("schemas: {}", describe(&error)))?;
    let mut out = BTreeMap::new();
    for row in reply.schemas {
        if matches!(row.definition, Some(Some(_))) {
            out.insert(row.name.clone(), row);
        }
    }
    Ok(out)
}

pub(super) fn field_keys_of(row: &SchemaListRow) -> Option<&BTreeMap<String, SchemaFieldKey>> {
    row.field_keys.as_ref().and_then(|inner| inner.as_ref())
}

pub(super) fn keys_of(
    socket: &Endpoint,
    schema: &str,
    database: Option<&str>,
) -> Result<Vec<RecordKey>, String> {
    let mut found = Vec::new();
    let mut cursor = None;
    loop {
        let item = ReadItem::KeyList(ReadKeyList {
            kind: lastdb_api::ReadKindKeyList,
            database: database.map(|db| DatabaseName(db.to_owned())),
            schema: SchemaName(schema.to_owned()),
            limit: Some(READ_PAGE_CAP),
            cursor,
        });
        let page = read_keys_page(socket, item, schema)?;
        for key in page.keys {
            found.push(record_key(&key));
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(found),
        }
    }
}

fn read_keys_page(
    socket: &Endpoint,
    item: ReadItem,
    schema: &str,
) -> Result<lastdb_api::read::ReadKeysPage, String> {
    let reply = read(socket, &lastdb_api::read::ReadRequest { reads: vec![item] })
        .map_err(|error| format!("{schema}: {}", describe(&error)))?;
    match reply.results.into_iter().next() {
        Some(ReadResult::Keys(page)) => Ok(page),
        Some(ReadResult::Error(envelope)) => {
            Err(format!("{schema}: {}", describe(&envelope.error)))
        }
        _ => Err(format!("{schema}: the key listing reply has no keys page")),
    }
}

/// Read through the source daemon's contract. API 5 has untagged read items and replies.
pub(super) fn read(
    socket: &Endpoint,
    request: &lastdb_api::ReadRequest,
) -> Result<lastdb_api::ReadReply, lastdb_api::Error> {
    let client = client(socket);
    if socket.version.app_api_version == 5 {
        super::previous_read::read(&client, request)
    } else {
        client.call::<ReadRoute>(request)
    }
}

pub(super) fn record_key(key: &Key) -> RecordKey {
    (
        key.hash.clone().unwrap_or_default(),
        key.range.clone().filter(|range| !range.is_empty()),
    )
}

pub(super) fn key_input(key: &RecordKey) -> KeyInput {
    KeyInput {
        hash: key.0.clone(),
        range: key.1.clone(),
    }
}

pub(super) fn members_of(socket: &Endpoint, database_id: &str) -> Result<Vec<String>, String> {
    let request = DatabasesRequest::Grants(DatabasesGrantsRequest {
        action: ActionGrants,
        database: Some(DatabaseSelector(database_id.to_owned())),
    });
    if socket.version.app_api_version == 5 {
        return super::previous_read::grants(&client(socket), &request, database_id)
            .map_err(|error| describe(&error));
    }
    let reply = match client(socket).call::<DatabasesRoute>(&request) {
        Ok(reply) => reply,
        Err(error) if error.code == ErrorCode::NoCloudAccount => return Ok(Vec::new()),
        Err(error) => return Err(describe(&error)),
    };
    let DatabasesReply::Grants(grants) = reply else {
        return Err("the grants reply is not a grants body".into());
    };
    let mut found: Vec<String> = grants.members.into_iter().map(|m| m.signer).collect();
    if grants.any.is_some() {
        found.push("any".into());
    }
    Ok(found)
}

pub(super) fn create_database(
    socket: &Endpoint,
    name: &str,
    idempotency: &str,
) -> Result<String, String> {
    let request = CreateDatabaseRequest {
        name: name.to_owned(),
        database: None,
    };
    let reply = client(socket)
        .header(IDEMPOTENCY_KEY, idempotency.to_owned())
        .call::<DatabasesCreateRoute>(&request)
        .map_err(|error| describe(&error))?;
    Ok(reply.database.id)
}

pub(super) fn declare_schema(
    socket: &Endpoint,
    database: Option<&str>,
    schema_name: &str,
    definition: &SchemaDefinition,
) -> Result<(), String> {
    let app_id = schema_name
        .split_once('/')
        .map_or_else(|| schema_name.to_owned(), |(app, _)| app.to_owned());
    let (client, database) = match database {
        Some(db) if socket.previous_catalog() => (client(socket).previous_database_path(db), None),
        db => (client(socket), db.map(str::to_owned)),
    };
    let request = AppDeclareSchemaRequest {
        database: database.map(DatabaseName),
        app_id,
        schema: to_declared(definition)?,
        intent: None,
        retention: None,
    };
    client
        .call::<AppsDeclareSchemaRoute>(&request)
        .map(|_| ())
        .map_err(|error| describe(&error))
}

/// The declaration that recreates a stored definition: each typed field with its key mark,
/// description, classifications, interest category and version. The schema id depends only
/// on the name, the primary key, the field types and file_required, so it does not move.
fn to_declared(definition: &SchemaDefinition) -> Result<DatabasesSchema, String> {
    let record_keys = definition
        .record_keys
        .clone()
        .ok_or_else(|| "the definition has no record_keys".to_owned())?;
    if record_keys.primary.kind == SchemaRecordKeyKind::Unknown {
        return Err(
            "the primary key kind cannot be declared; a declaration is hash or hash_range"
                .to_owned(),
        );
    }
    let fields = definition
        .field_types
        .iter()
        .map(|(name, field_type)| {
            let field = DeclaredField {
                field_type: field_type.clone(),
                key: definition.field_keys.get(name).cloned(),
                description: definition.field_descriptions.get(name).cloned(),
                classifications: definition
                    .field_classifications
                    .get(name)
                    .cloned()
                    .unwrap_or_default(),
                interest_category: definition.field_interest_categories.get(name).cloned(),
                version: definition.field_versions.get(name).copied(),
            };
            (name.clone(), field)
        })
        .collect();
    Ok(DatabasesSchema {
        name: definition.name.clone(),
        descriptive_name: definition.descriptive_name.clone(),
        purpose_statement: definition.purpose_statement.clone(),
        record_keys,
        file_required: definition.file_required,
        fields,
    })
}

pub(super) fn read_by_keys(
    _socket: &Endpoint,
    schema: &str,
    keys: &[RecordKey],
    database: Option<&str>,
    file_dir: Option<&Path>,
) -> Result<Vec<ReadItem>, String> {
    Ok(keys
        .iter()
        .map(|key| {
            ReadItem::ByKey(ReadByKey {
                kind: lastdb_api::ReadKindKey,
                database: database.map(|db| DatabaseName(db.to_owned())),
                schema: SchemaName(schema.to_owned()),
                key: key_input(key),
                via: None,
                limit: None,
                cursor: None,
                keys_only: None,
                file: file_dir.map(|_| true),
                file_dir: file_dir.map(|path| path.display().to_string()),
            })
        })
        .collect())
}

pub(super) fn write_mutations(
    socket: &Endpoint,
    database: Option<&str>,
    mutations: Vec<WriteItem>,
) -> Result<(), String> {
    if mutations.is_empty() {
        return Ok(());
    }
    let timeout = lastdb_node::lastdb_uds::handler_timeout()
        .saturating_add(Duration::from_secs(20))
        .max(lastdb_node::lastdb_uds::admin_handler_timeout());
    let reply = Client::at(&socket.path)
        .timeout(timeout)
        .call::<WriteRoute>(&WriteRequest {
            database: database.map(|db| DatabaseName(db.to_owned())),
            mutations,
        })
        .map_err(|error| {
            format!(
                "{}: {}",
                <WriteRoute as lastdb_api::Route>::PATH,
                describe(&error)
            )
        })?;
    match reply {
        WriteReply::Applied(_) => Ok(()),
        WriteReply::Pending(pending) => Err(format!(
            "{} became a proposal ({}); home copy needs an applied write",
            <WriteRoute as lastdb_api::Route>::PATH,
            pending.mutation_id
        )),
    }
}

pub(super) fn create_mutation(
    schema: &str,
    key: &RecordKey,
    record: lastdb_api::FieldValues,
    file: Option<lastdb_api::write::FileLink>,
    inline_file: Option<lastdb_api::write::FileLink>,
) -> WriteItem {
    WriteItem::Create(WriteCreate {
        schema: SchemaName(schema.to_owned()),
        op: OpCreate,
        key: key_input(key),
        record,
        file,
        inline_file,
    })
}
