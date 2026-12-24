# Glossary of the sync protocol

<!-- Written by scripts/lints/glossary_names.py --write-docs from contracts/glossary.toml. Do not edit. -->

The words of the LastDB sync protocol: the relay, the signed log, the stored sync rows and their drivers. CI (`glossary names`) refuses a retired name in the protocol code.

## Words

| Word | Meaning |
|---|---|
| `signer` | The node key that signs a frame. The first 32 bytes of every frame. |
| `owner` | The node key that created a database. It signs the creation, grants, heads and snapshots. |
| `member` | A node key that holds a grant in a database, or the owner. |
| `grantee` | The node key a grant names; 32 zero bytes is the public grantee (anyone). |
| `device` | One installed LastDB node. Never a protocol field: a device writes on its own stream. |
| `database` | A named set of schemas; on the wire, its 32-byte database id. |
| `change` | One signed write to a database's log: the content of one frame. |
| `frame` | The exact signed bytes of one change: format byte, signer, signature, label and header, then body. |
| `format` | The first byte of a frame: 0x01 is Ed25519 + SHA-256 + the frame layout. Another value is not understood and applied nowhere. |
| `entry` | A frame as a node or relay stores and sends it, with its position in a stream. |
| `entry_id` | SHA-256 of the frame bytes. It names one entry. |
| `label` | The kind of a frame (`log.create`, `log.grant`, `log.data`, `log.proposal`, `log.heads`, `log.snapshot`); the signature covers it. |
| `body` | The bytes of a frame after its header; the label says how to read them. |
| `stream` | The 32-byte id of one chain of entries of one signer; each device writes on its own stream. |
| `seq` | The position of an entry in its stream, from 1. Prefixed (first_, last_, head_, from_) only where two positions meet in one object. |
| `prev` | The entry id of seq - 1 in the same stream; zero at seq 1. |
| `time_ms` | The order value of a frame in milliseconds. |
| `seen` | The entry ids a frame cites, ascending and distinct, at most 64. |
| `needs` | The protocol feature level a frame needs (u16): the highest level of the features it uses, from the one feature table. Not a LastDB release. |
| `feature level` | One number per addition to the protocol, from 1. A build reads every level up to its own; a frame that needs a higher one is kept and paused at. |
| `head` | The last entry of a stream without a gap: its seq and entry id. |
| `creation` | The first entry of a database (`log.create`), signed by the owner on the creation stream; its entry id names the database's history. |
| `grant` | An entry (`log.grant`) that gives a grantee a role until a time. |
| `role` | What a grant allows: read, submit (propose) or write. |
| `proposal` | A change a member with the submit role seals to the owner (`log.proposal`); the owner accepts it with a data entry. |
| `pause` | A node stops applying a stream at an entry it cannot understand, keeps the bytes and resumes after an upgrade. |
| `snapshot` | A full copy of a database's store, named by a `log.snapshot` entry that lists the positions it covers. |
| `position` | A place in a stream: signer, stream, seq, entry id and time. |
| `manifest` | The list of the blobs of one snapshot; itself a blob. |
| `blob` | Encrypted bytes stored by the relay apart from the log: a file, a segment or a snapshot part. |
| `blob_id` | SHA-256 of the stored bytes of a blob. It names one blob. |
| `segment` | A blob that holds a run of entries of one stream, from first_seq to last_seq. |
| `trim` | The relay removes the entries a snapshot covers, below a seq of a stream. |
| `drop` | The relay deletes blobs that no entry or snapshot names any more. |
| `sweep` | The node job that, after a snapshot, trims the log and drops the blobs it no longer needs. |
| `reset` | The owner starts a database's history again from a snapshot; the relay keeps the heads it held. |
| `relay` | The service that stores and serves entries and blobs over /relay/v5 (LastDB Cloud, or the reference relay). |
| `LastDB Cloud` | The hosted relay and backup service. |

## Retired names

| Retired | Use |
|---|---|
| `writer_key` | signer |
| `node_key` | signer (the key of a frame) or owner (the key that created the database) |
| `device_id` | stream |
| `writer_seq` | seq |
| `entry_hash` | entry_id |
| `last_hash` | last_entry_id |
| `head_hash` | head_entry_id |
| `lamport` | time |
| `order` | time |
| `X-LastDB-Node-Key` | X-LastDB-Signer |
| `X-LastDB-Device-Id` | nothing: a relay request names no stream |
| `X-LastDB-Stream` | nothing: a relay request names no stream |
| `publisher` | owner |
| `birth` | creation |
| `frozen` | paused |
| `freeze` | pause |
| `frontier` | head |
| `sha256` | blob_id |
| `prev_hash` | prev |
| `seen_heads` | seen |
| `seen_lamports` | seen |
| `authored_at_ms` | time |
| `reclaim` | sweep |
| `snapshot_seq` | seq |
| `through_seq` | seq |
| `own_seq` | seq |
| `sequence` | seq |
| `seconds` | ms (every time or duration in the app and owner API ends in _ms; sub-millisecond latency counters end in _ns or _micros) |
| `issued_at` | issued_at_secs |

## Exceptions

| File | Name | Reason |
|---|---|---|
| `contracts/mutation_log/src/ids.rs` | `node_key` | `NodeKey` is the type of every node's public key (signer, owner, grantee, member); the retired name is the field, not the type. |
| `scripts/operations/personal_proof_deployed.py` | `node_key` | A summary key (`publisher_node_key`) that lastdb-infra scripts/ops/audit_relay_storage.py reads. |
| `scripts/operations/personal_proof_deployed.py` | `device_id` | A summary key (`streams[].device_id`) that lastdb-infra scripts/ops/audit_relay_storage.py reads. |
| `scripts/operations/personal_proof_deployed.py` | `head_hash` | A summary key (`streams[].head_hash`) that lastdb-infra scripts/ops/audit_relay_storage.py reads. |
| `scripts/operations/personal_proof_keys.py` | `order` | The sort order of an alternate-key read (`largest_first`): a data word, not a time. |
| `contracts/disk_format/src/crypto.rs` | `device_id` | The constant of a frozen identity label (APP_PUBLISHER_KEY_INFO, CREDENTIALS_RECOVERY_DEVICE_ID_INFO; contracts/labels.toml frozen): its name follows the label bytes, which stay as they are. |
| `contracts/disk_format/src/crypto.rs` | `publisher` | The constant of a frozen identity label (APP_PUBLISHER_KEY_INFO, CREDENTIALS_RECOVERY_DEVICE_ID_INFO; contracts/labels.toml frozen): its name follows the label bytes, which stay as they are. |
| `contracts/disk_format/src/dto_store.rs` | `sha256` | `FileMarkerRow.sha256` is a member inside the signed body of a frame (the `inline_file.marker` section of an accepted body) and of the app API file marker; a signed input keeps its name. |
| `contracts/disk_format/src/dto_store_replay.rs` | `order` | `OrderedFieldRow.order` mirrors the `order` member of a schema document, which is the hashed input of the schema id (SCHEMA_ID_DOMAIN); a hashed identity input keeps its name. |
| `contracts/lastdb_api/src/cli/app.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `contracts/lastdb_api/src/cli/app_outputs.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `contracts/lastdb_api/src/cli/developer.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/advisor/search_filter.rs` | `publisher` | The `publisher:` token of `lastdb app search` names the App Registry publisher: the account or source owner that signs an app listing. It is not the owner of a database. |
| `contracts/lastdb_api/src/schema_parts.rs` | `order` | The sort direction of an ordered field (`ascending` or `descending`): a data word, not a time. |
| `lastdb_node/src/bin/lastdb/app_cmds/dependency_install.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/lifecycle.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/publish_credentials.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/publish_key.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/publish_plan.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/publish_tarball.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_cmds/publish_tarball.rs` | `sha256` | The tarball digest of a registry listing (`tarball_sha256` of the signed registry payload). |
| `lastdb_node/src/bin/lastdb/app_cmds/status_table.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_registry_index/dependency_transaction.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/app_registry_index/transition.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/cli_defs.rs` | `frozen` | The frozen CLI contract (`lastdb_api::cli`): `frozen` names the fixed command set, not a pause. |
| `lastdb_node/src/bin/lastdb/cli_defs/app.rs` | `publisher` | The App Registry publisher: the key that signs an app listing (`publisher_key` of the signed registry documents). It is not the owner of a database, and the signed registry format keeps it. |
| `lastdb_node/src/bin/lastdb/cli_defs/frozen.rs` | `frozen` | The frozen CLI contract (`lastdb_api::cli`): `frozen` names the fixed command set, not a pause. |
| `lastdb_node/src/bin/lastdb/cloud_cmds/enrollment_home.rs` | `device_id` | The LastDB Cloud enrollment device id (a UUID of the cloud account API), not a sync stream. |
| `lastdb_node/src/bin/lastdb/home/previous_read.rs` | `sha256` | API 5 inline file replies carry this immutable historical digest name. The home copier translates it to the current blob ID. |
| `lastdb_node/src/bin/lastdb/home/previous_databases.rs` | `publisher` | API 5 database list rows use this field for the remote owner. The home copier uses it to exclude joined databases. |
| `lastdb_node/src/bin/lastdb/home/previous_databases.rs` | `node_key` | API 5 grants name the member with this field. The home copier reads it to preserve the membership guard. |
| `lastdb_node/src/bin/lastdb/home/previous_databases.rs` | `entry_hash` | API 5 grants replies include this historical signed entry field. |
| `lastdb_node/src/bin/lastdb/home/previous_databases.rs` | `writer_seq` | API 5 grants replies include this historical signed entry position. |
