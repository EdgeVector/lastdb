//! Every row and file a node stores, with the type of its bytes: the one list the manifest's
//! `stored` and `schemas` sections are built from.
//!
//! A stored type reaches the manifest only through this list, and
//! `scripts/lints/disk_manifest.py` refuses a type of a `dto_*` module that the manifest does
//! not hold. So a stored type cannot exist without a place here.
//!
//! An entry is one of three kinds:
//!
//! - `own`: the bytes are a type of this contract (its schema is in `schemas`);
//! - `foreign`: the bytes are a value of another contract, kept as that contract writes it;
//! - `plain`: the bytes are not a typed value (text, a marker, raw bytes); the entry says what.
//!
//! Roots: `home` is the LastDB home, `log-sync` is `<home>/log-sync/<database id>`, `data` is
//! `<home>/databases/<database id>/data`, `apps` is the apps root, `state` is
//! `$XDG_STATE_HOME/lastdb-app-registry`, and a `kv:<collection>` root is a key of that
//! collection in the `records` store of a database.

use schemars::{Schema, SchemaGenerator};
use serde_json::{json, Map, Value};

use crate::{
    dto_home as home, dto_ops as ops, dto_schema, dto_share as share, dto_store as store,
    dto_store_replay as replay, dto_sync as sync, dto_upgrade as upgrade,
};

enum Kind {
    Own(fn(&mut SchemaGenerator) -> Schema),
    Foreign(&'static str),
    Plain,
}

struct Stored {
    root: &'static str,
    at: &'static str,
    encoding: &'static str,
    kind: Kind,
}

macro_rules! own {
    ($root:literal, $at:literal, $encoding:literal, $ty:ty) => {
        Stored {
            root: $root,
            at: $at,
            encoding: $encoding,
            kind: Kind::Own(|generator| generator.subschema_for::<$ty>()),
        }
    };
}

macro_rules! foreign {
    ($root:literal, $at:literal, $encoding:literal, $ty:literal) => {
        Stored {
            root: $root,
            at: $at,
            encoding: $encoding,
            kind: Kind::Foreign($ty),
        }
    };
}

macro_rules! plain {
    ($root:literal, $at:literal, $encoding:literal) => {
        Stored {
            root: $root,
            at: $at,
            encoding: $encoding,
            kind: Kind::Plain,
        }
    };
}

#[rustfmt::skip]
const HOME: &[Stored] = &[
    plain!("home", "identity.key", "32 raw bytes: the Ed25519 seed of the node"),
    plain!("home", "lastdbd.lock", "empty lock file"),
    plain!("home", ".metadata_never_index", "empty marker"),
    own!("home", ".shutdown_flush_ready", "json", ops::ShutdownFlushReceipt),
    plain!("home", "last_boot_error.txt", "text"),
    own!("home", "cloud-credentials.json", "json", home::SavedCloudCredentialsFile),
    plain!("home", "developer-api-key", "text"),
    own!("home", "origin-app.json", "json", home::OriginAppFile),
    own!("home", "app-grants.json", "json", home::AppGrantsCatalogFile),
    plain!("home", "telemetry-opt-in", "marker: the bytes `1\\n`"),
    plain!("home", "recovery-phrase.txt", "text"),
    plain!("home", ".native_backup_device_id", "text: a UUID"),
    plain!("home", ".native_backup_enrollment.lock", "empty lock file"),
    plain!("home", ".native_backup_credentials.pending", "bytes of a pending credentials file"),
    own!("home", ".native_backup_registration.json", "json", home::NativeBackupRegistrationFile),
    plain!("home", "mailbox-disabled", "marker"),
    own!("home", "databases/registry.json", "json", home::DatabaseRegistryFile),
    plain!("home", "databases/<id>/data.restore/moving", "marker"),
    plain!("home", "databases/<id>/.signed-initial-snapshot{,-staging}/*", "a copy of the snapshot files of `data`, and `source-frontier` (text: one number)"),
    own!("home", "databases/<id>/.signed-initial-snapshot{,-staging}/local-file-refs.enc", "sealed json", ops::LocalFileRefsCatalogFile),
    plain!("home", "log-sync/device-id", "text: 64 lowercase hex characters"),
    plain!("home", "log-sync/disabled", "marker"),
    plain!("home", "log-sync/wake", "marker"),
    own!("home", "log-sync/pairing-session", "json", home::PairingSessionFile),
    plain!("home", "log-sync/pairing-new-stores", "text: one database id per line"),
    own!("home", "ops-history/ops-<unix_secs>.jsonl", "json lines", ops::OpsHistorySample),
    plain!("home", "logs/*", "text: daemon logs"),
    foreign!("home", "programs/<version>/release.json", "json", "lastdb_cloud_api::node_release::Release"),
    own!("home", "upgrade/config.toml", "text: key = value lines", ops::UpgradeConfigFile),
    own!("home", "upgrade/history.jsonl", "json lines", ops::UpgradeHistoryEntry),
    plain!("home", "upgrade/lock", "empty lock file"),
    plain!("home", "upgrade/install-id", "text"),
    plain!("home", "upgrade/rejected", "text: one version per line"),
    plain!("home", "upgrade/setup-pending", "marker"),
    foreign!("home", "upgrade/list-cache/*", "json", "the signed node release list of lastdb_cloud_api"),
    plain!("home", "upgrade/job-definition.before-adopt", "bytes of the service job definition"),
    own!("home", "upgrade/handoff.json", "json", upgrade::UpgradeHandoff),
    plain!("home", "telemetry/*", "text: the install id, the off marker and the last daily stamp"),
];

#[rustfmt::skip]
const LOG_SYNC: &[Stored] = &[
    own!("log-sync", "creation.json", "json", sync::CreationMaterialFile),
    own!("log-sync", "cloud-usage.json", "json", sync::CloudUsageFile),
    plain!("log-sync", "incoming/*", "bytes of a snapshot file or sealed file that is not checked yet"),
    own!("log-sync", "snapshot-last.json", "json", sync::SnapshotLastFile),
    own!("log-sync", "snapshot-known.json", "json", sync::SnapshotKnownFile),
    plain!("log-sync", "snapshot-request", "text: the request nonce"),
    own!("log-sync", "snapshot-result", "json", sync::AsyncOpResultFile),
    own!("log-sync", "snapshot-error", "json", sync::AsyncOpErrorFile),
    plain!("log-sync", "snapshot-unverified", "marker: the byte `1`"),
    plain!("log-sync", "snapshot-erase", "text: the request nonce"),
    own!("log-sync", "sweep-due.json", "json", sync::SweepDueFile),
    own!("log-sync", "sweep-last.json", "json", sync::SweepLastFile),
    own!("log-sync", "sweep-named.json", "json", sync::SweepNamedFile),
    plain!("log-sync", "reclaim-request", "text: the request nonce"),
    own!("log-sync", "reclaim-result", "json", sync::AsyncOpResultFile),
    own!("log-sync", "reclaim-error", "json", sync::AsyncOpErrorFile),
    own!("log-sync", "restore-pending", "json", sync::CatchUpMarkFile),
    foreign!("log-sync", "restore-own/<seq:020>.entry", "bytes: the frame of a signed entry", "mutation_log::SignedEntry"),
    plain!("log-sync", "restore-own/<seq:020>.bin", "bytes of a sealed file"),
];

#[rustfmt::skip]
const DATA: &[Stored] = &[
    plain!("data", "layout", "bytes: versions.LAYOUT_BYTES (the snapshot layout; in every snapshot)"),
    plain!("data", "home-format", "text: versions::HomeMarker, `writer=<n>` and `min_reader=<n>` lines, later `name=value` lines ignored (local to the home; never in a snapshot)"),
    plain!("data", "laststore-run-initializing", "marker"),
    plain!("data", "records, blobs", "the stores: the binary formats of `binary_formats`"),
    own!("data", "records/CAS_DELETE", "authenticated checkpoint around json", ops::CasDeleteIntentFile),
    own!("data", "records/NODE_CLEANUP", "authenticated checkpoint around json", ops::NodeCleanupFile),
    plain!("data", "records/accepted-files/*", "bytes of a sealed file"),
    own!("data", "local-file-refs.enc", "sealed json", ops::LocalFileRefsCatalogFile),
];

#[rustfmt::skip]
const APPS: &[Stored] = &[
    own!("apps", "private-lists.json", "json", home::PrivateListsFile),
    plain!("apps", "private-lists.lock", "empty lock file"),
    own!("apps", "dependency-transaction.json", "json array", home::DependencyTransactionEntryFile),
    plain!("apps", "dependency-install.lock", "empty lock file"),
    plain!("apps", "<app_id>/install.lock", "empty lock file"),
    plain!("apps", "<app_id>/rejected-source", "text: a source SHA"),
    plain!("apps", "<app_id>/last-checked", "text: a time stamp"),
    plain!("apps", "<app_id>/last-steps.log", "text"),
    foreign!("apps", "<app_id>/versions/<sha>-<ts>/lastdb-app-install.json", "json", "portable_formats::install_receipt::InstallReceipt"),
    own!("apps", "<app_id>/versions/<sha>-<ts>/.lastdb-tarball-manifest.json", "json", home::TarballManifestFile),
    own!("apps", "<app_id>/versions/<sha>-<ts>/agent-skills.json", "json", home::AgentSkillsFile),
    own!("state", "<api>.json", "json", home::StoredRegistryListFile),
    foreign!("state", "<api>.revocations.json", "json", "the signed app revocations of app_identity_crypto"),
    foreign!("state", "<api>.rotations.json", "json", "the signed app key rotations of app_identity_crypto"),
];

#[rustfmt::skip]
const KV_RECORDS: &[Stored] = &[
    plain!("kv:records", "layout:keys", "bytes: versions.KEY_FORMAT_VALUE"),
    own!("kv:records", "rk:<space_id>:<key>", "json", store::StoredRecordRow),
    own!("kv:records", "ak:<field_key_id>:<value>:<primary>", "json", store::AlternateEntryRow),
    own!("kv:records", "ak:<ALTERNATE_KEY_WORK_ID>:<field_key_id>\\0", "json", replay::KeyWorkRow),
    own!("kv:records", "ad:<record_key>", "json", store::AppliedDeleteRow),
    own!("kv:records", "fi:<record_key>", "json", store::InlineFileRow),
    own!("kv:records", "dellog\\0<ts_nanos:020>:<uuid>", "json", store::RecordDeleteLedgerRow),
    plain!("kv:cas_blobs", "fb:<space_id>:<sha256(record_key)>:<stream>:<seq:020>", "bytes of a sealed file"),
    plain!("kv:cas_blobs", "fb:<space_id>:<sha256(record_key)>:<stream>:<seq:020>:cNNNN", "bytes of one sealed 16 MiB record-file chunk"),
    own!("kv:schemas", "<schema name>", "json", dto_schema::SchemaRow),
    own!("kv:schema_states", "<schema name>", "json", replay::SchemaStateRow),
    own!("kv:schema_states", "\\0retention_policy\\0<schema>", "json", store::SchemaRetentionPolicyRow),
    own!("kv:schema_states", "\\0retention_hash_partition\\0...", "json", replay::SchemaRetentionHashPartitionRow),
    own!("kv:schema_states", "\\0retention_age\\0..., \\0retention_age_latest\\0...", "json", replay::SchemaRetentionAgeRow),
    own!("kv:accepted_state", "state", "json", store::SpoolStateRow),
    own!("kv:accepted_entries", "<sequence:020>", "framed: binary_formats.SPOOL_ENTRY_HEADER_LEN_BYTES, then json", store::SpoolEntryMetaRow),
    foreign!("kv:accepted_entries", "<sequence:020> (after the header)", "bytes: the frame of a signed entry", "mutation_log::SignedEntry"),
    own!("signed entry", "the sealed body of a record or schema entry", "json", store::AcceptedBodyRow<'static>),
];

#[rustfmt::skip]
const KV_METADATA: &[Stored] = &[
    plain!("kv:metadata", "__content_key_proof_v1", "sealed bytes: crypto_domains.CONTENT_KEY_PROOF_VALUE"),
    own!("kv:metadata", "signed-replay-{winner,file-winner,inline-winner,delete-winner,drop-winner}:...", "json", replay::ReplayStampRow),
    own!("kv:metadata", "signed-replay-winner:schema-fields:<sha256(schema)>", "json", replay::SchemaReplayFieldWinnersRow),
    own!("kv:metadata", "signed-replay-fields:record:<hash>", "json", replay::SavedReplayFieldsRow),
    plain!("kv:metadata", "signed-replay-fields:schema:<space>:<digest>", "empty value"),
    own!("kv:metadata", "signed-replay-created:...", "json", replay::ReplayCreationRow),
    plain!("kv:metadata", "signed-replay-drop:schema:<sha256>", "text: <id hex>:<digest hex>"),
    own!("kv:metadata", "signed-replay-chain:<device>", "json", sync::LocalEntryFile),
    own!("kv:metadata", "signed-replay-head:<stream>", "json", store::ReplayStreamHeadRow),
    plain!("kv:metadata", "signed-replay-receipt:<mutation id hex>", "32 raw bytes: a digest"),
    foreign!("kv:metadata", "signed-log:share/cited/creation", "bytes: the frame of a signed entry", "mutation_log::SignedEntry"),
    own!("kv:metadata", "signed-log:share/heads", "json array", share::ShareHeadRow),
    own!("kv:metadata", "signed-log:share/cited/<hash>, signed-log:share/grant/<grantee>/<hash>", "json", replay::ShareStubRow),
    plain!("kv:metadata", "signed-log:share/decided/<proposal hash>", "text: kv.SHARE_DECIDED_PUBLISHED or kv.SHARE_DECIDED_NOT_ACCEPTED"),
    foreign!("kv:metadata", "signed-log:share/inbox/<lamport:020>/<hash>", "bytes: the frame of a signed entry", "mutation_log::SignedEntry"),
    own!("kv:metadata", "signed-log:share/mine/<mutation id>", "json", replay::ShareMineRow),
    foreign!("kv:metadata", "signed-log:share/held/<signer>:<stream>", "bytes: the frame of a signed entry", "mutation_log::SignedEntry"),
    foreign!("kv:metadata", "signed-log:share/versions/<signer>:<stream>", "2 bytes: the highest needs read, a protocol feature level, u16 big-endian", "mutation_log::FeatureLevel"),
    foreign!("kv:metadata", "signed-log:data/retained/<entry id>", "bytes: the frame of a signed entry with additive sealed-content members", "mutation_log::SignedEntry"),
    own!("kv:metadata", "signed-log:operation/grant/<sha256(scope)>", "json", share::GrantOperationRow),
    own!("kv:metadata", "mutation_author_clock:<stream>", "json", store::AuthorClockRow),
    own!("kv:metadata", "changes:<stream>:<seq>", "json", store::ChangeFeedRow),
    own!("kv:metadata", "portable-local-author", "json", store::LocalAuthorRow),
];

/// Values a build exchanges with the next build during an upgrade. They are not kept in a
/// home; they carry their own handoff version (`versions.UPGRADE_HANDOFF_VERSION`).
#[rustfmt::skip]
const HANDOFF: &[Stored] = &[
    own!("upgrade step", "stdout of `lastdb upgrade step probe`", "json", upgrade::UpgradeProbe),
    own!("upgrade step", "stdout of a step", "json", upgrade::UpgradeStepReply),
    own!("upgrade step", "the hashed part of the sample record", "json", upgrade::UpgradeRecordStored),
];

fn type_name(schema: &Schema) -> Value {
    let value = schema.clone().to_value();
    let name = value
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|target| target.rsplit('/').next())
        .unwrap_or("(inline)");
    Value::from(name)
}

/// The `stored` and `schemas` sections of the manifest.
pub(crate) fn sections() -> (Value, Value) {
    let mut generator = SchemaGenerator::default();
    let mut stored = Vec::new();
    for entry in [HOME, LOG_SYNC, DATA, APPS, KV_RECORDS, KV_METADATA, HANDOFF]
        .into_iter()
        .flatten()
    {
        let mut row = Map::new();
        row.insert("root".into(), Value::from(entry.root));
        row.insert("at".into(), Value::from(entry.at));
        row.insert("encoding".into(), Value::from(entry.encoding));
        match entry.kind {
            Kind::Own(schema) => row.insert("type".into(), type_name(&schema(&mut generator))),
            Kind::Foreign(name) => row.insert("foreign".into(), Value::from(name)),
            Kind::Plain => None,
        };
        stored.push(Value::Object(row));
    }
    check_row_kinds();
    let mut schemas = generator.definitions().clone();
    for schema in schemas.values_mut() {
        flatten_string_enum(schema);
        normalize(schema);
    }
    (json!(stored), Value::Object(schemas))
}

// A reader-only catch-all produces a oneOf with one string enum. Keep
// the writer vocabulary in its original form, including every variant.
fn flatten_string_enum(value: &mut Value) {
    let Some(schema) = value.as_object_mut() else {
        return;
    };
    let Some(Value::Array(branches)) = schema.get("oneOf") else {
        return;
    };
    let [Value::Object(fields)] = branches.as_slice() else {
        return;
    };
    if fields.len() == 2
        && fields.contains_key("enum")
        && fields.get("type").and_then(Value::as_str) == Some("string")
    {
        let fields = fields.clone();
        schema.remove("oneOf");
        schema.extend(fields);
    }
}

/// Every kv row of this list has exactly one kind in `snapshot::ROW_KINDS`, and every kind
/// there is a kv row of this list. A row without a group, or a group without a row, stops the
/// manifest.
fn check_row_kinds() {
    let rows: Vec<(&str, &str)> = [KV_RECORDS, KV_METADATA]
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            entry
                .root
                .strip_prefix("kv:")
                .map(|collection| (collection, entry.at))
        })
        .collect();
    for (collection, at) in &rows {
        let kinds = crate::snapshot::ROW_KINDS
            .iter()
            .filter(|kind| kind.collection == *collection && kind.at == *at)
            .count();
        assert!(
            kinds == 1,
            "the kv row {collection} {at} has {kinds} kinds in snapshot::ROW_KINDS"
        );
    }
    for kind in crate::snapshot::ROW_KINDS {
        assert!(
            rows.contains(&(kind.collection, kind.at)),
            "snapshot::ROW_KINDS names {} {}, which is no kv row of stored.rs",
            kind.collection,
            kind.at
        );
    }
}

/// Point every `$ref` at the manifest's `schemas` section.
fn normalize(value: &mut Value) {
    match value {
        Value::Object(members) => {
            if let Some(Value::String(target)) = members.get_mut("$ref") {
                if let Some(name) = target.strip_prefix("#/$defs/") {
                    *target = format!("#/schemas/{name}");
                }
            }
            for child in members.values_mut() {
                normalize(child);
            }
        }
        Value::Array(items) => {
            for child in items {
                normalize(child);
            }
        }
        _ => {}
    }
}
