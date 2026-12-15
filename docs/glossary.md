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
| `seconds` | secs (every time or duration ends in _ms or _secs) |
| `issued_at` | issued_at_secs |

## Exceptions

| File | Name | Reason |
|---|---|---|
| `contracts/mutation_log/src/ids.rs` | `node_key` | `NodeKey` is the type of every node's public key (signer, owner, grantee, member); the retired name is the field, not the type. |
| `scripts/operations/personal_proof_deployed.py` | `node_key` | A summary key (`publisher_node_key`) that lastdb-infra scripts/ops/audit_relay_storage.py reads. |
| `scripts/operations/personal_proof_deployed.py` | `device_id` | A summary key (`streams[].device_id`) that lastdb-infra scripts/ops/audit_relay_storage.py reads. |
| `scripts/operations/personal_proof_deployed.py` | `head_hash` | A summary key (`streams[].head_hash`) that lastdb-infra scripts/ops/audit_relay_storage.py reads. |
| `scripts/operations/shared_proof_permission.py` | `entry_hash` | A field of the app-facing databases API (grant reply, publication status); apps read it, so it keeps its name. |
| `scripts/operations/shared_proof_permission.py` | `writer_seq` | A field of the app-facing databases API (grant reply, publication status); apps read it, so it keeps its name. |
| `scripts/operations/shared_proof_permission.py` | `node_key` | `members[].node_key` of the app-facing databases API; apps read it, so it keeps its name. |
| `scripts/operations/shared_proof_multi_writer.py` | `node_key` | `members[].node_key` of the app-facing databases API; apps read it, so it keeps its name. |
| `scripts/operations/personal_proof_by_id.py` | `node_key` | `members[].node_key` of the app-facing databases API; apps read it, so it keeps its name. |
| `scripts/operations/personal_proof_keys.py` | `order` | The sort order of an alternate-key read (`largest_first`): a data word, not a time. |
| `scripts/operations/shared_proof_admin.py` | `seconds` | `ttl_seconds` of the schema retention policy in the app and owner API: a data word, out of the sync scope. |
| `contracts/disk_format/src/crypto.rs` | `device_id` | A key label that LastDB Cloud holds (registry publisher key, recovery device id); it waits for a decision (pre-freeze #7, contracts/labels.toml legacy). |
| `contracts/disk_format/src/dto_home.rs` | `device_id` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_home.rs` | `sha256` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_ops.rs` | `frontier` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_ops.rs` | `sha256` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_share.rs` | `device_id` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_share.rs` | `writer_seq` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_share.rs` | `entry_hash` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store.rs` | `sequence` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store.rs` | `authored_at_ms` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store.rs` | `sha256` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `writer_key` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `writer_seq` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `entry_hash` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `lamport` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `node_key` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `device_id` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `publisher` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `authored_at_ms` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_replay.rs` | `order` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `device_id` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `writer_key` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `writer_seq` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `frontier` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `sequence` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `order` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `frozen` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/dto_store_spool.rs` | `seconds` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/layout.rs` | `device_id` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/disk_format/src/layout.rs` | `frontier` | A stored member of the home not yet renamed (pre-freeze #7); it is renamed with a home format bump. |
| `contracts/encrypted_mailbox/src/accept.rs` | `publisher` | The encrypted mailbox and its LastDB Cloud route name the app publisher and the node key; they move with the mailbox owner (pre-freeze #7, not yet renamed). |
| `contracts/encrypted_mailbox/src/deliver.rs` | `publisher` | The encrypted mailbox and its LastDB Cloud route name the app publisher and the node key; they move with the mailbox owner (pre-freeze #7, not yet renamed). |
| `contracts/encrypted_mailbox/src/signed.rs` | `node_key` | The encrypted mailbox and its LastDB Cloud route name the app publisher and the node key; they move with the mailbox owner (pre-freeze #7, not yet renamed). |
| `contracts/disk_format/src/crypto.rs` | `publisher` | A key label that LastDB Cloud holds (registry publisher key, recovery device id); it waits for a decision (pre-freeze #7, contracts/labels.toml legacy). |
