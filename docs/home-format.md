# The format 44 home

> **Non-normative guide.** The canonical machine-checked disk format contract lives
> in [`contracts/disk_format/`](../contracts/disk_format/) (versions, binary headers,
> crypto domains, layout paths, snapshot whitelist, KV collections/prefixes, and
> persisted JSON DTOs), with its generated snapshot at
> [`contracts/snapshots/disk-format.manifest.json`](../contracts/snapshots/disk-format.manifest.json).
> When this guide and `contracts/disk_format` differ, `contracts/disk_format` wins.

This page describes the home of a LastDB node as it is on disk: the files, the
rows inside the store, and which of them travel in a snapshot. It describes
what is built. It is not a design for work in progress.

Written 2026-11-24, brought to format 16 on 2026-12-01 from main `7827da87e` (one folder shape, one registry,
one read key, restore by id), and to format 17 on 2026-12-11 (strict readers: every file and row of the home
is read in the one form this build writes, with no reader of an older form), and to format 18 on 2026-12-12
(the disk contract is closed: every stored type refuses an unknown member, a member is required or absent and
never `null` or defaulted, every stored file and row has a `contracts/disk_format` type, and the manifest is
built from those types and constants), and to format 19 on 2026-12-13 (the unused
`job-definition.before-adopt` name, written only by the deleted `lastdb service adopt`, left the contract). Format 20 (2026-12-13) rejects explicit `null` for a snapshot manifest version.
Formats 21 to 23 (2026-12-14) are the unified protocol: 21 stores and sends signed entries as frames, 22 keeps
the frame a build does not understand (`signed-log:share/held/*`), and 23 adds two LastDB versions to the signed
header of a frame and the row of the versions read on each stream (`signed-log:share/versions/*`).
Format 24 (2026-12-15) writes the same bytes as 23; the contract gained the snapshot tables
(`contracts/disk_format/src/snapshot.rs`: the group of every kind of row and what a reader does with
something unknown at each level) and the field offsets of the store descriptor.
Format 25 (2026-12-15) gives the store files the snapshot names of step 7: the marker `layout` (`lastdb-store 1\n`)
names the snapshot layout and no longer the home format, which moved to the local file `home-format`
(`format=25\n`, never in a snapshot); folders `records/` and `blobs/`, descriptor `store`, data files
`runs/<uuid>.run`; magics `LDBSTORE`, `LDBCUR\0\0`, `LDBF` (version 1), `LDBRUN\0\0`; and keys by the Unified key
rule: `store.records`, `store.blobs`, `store.block`, `key.blob`, `key.blob-nonce`, `key.blind`. Every encrypted
byte and every record key differs from format 24.
Format 26 (2026-12-15) applies the snapshot reader rules of step 7. A row of the store skips a
member it does not know (no stored row type refuses one), and the snapshot manifest skips one too
and requires `version`; another manifest version needs a newer LastDB. Top and index blocks skip
bytes after their known members (S1). Another block version or an unknown block flag, another
data file footer version and another store descriptor version need a newer LastDB and are not
damage (S3). Reserved bytes are zero, and a reader requires it: block header bytes 6 to 15,
footer bytes 56 to 59, descriptor bytes 12 to 15 and 32 to 59. A reader uses the probe count a
bloom filter states (S5). A path in a snapshot this build does not know is skipped when it fits
and refused when it does not (S4), and the `layout` entry is read before any download. The
4096-file cap is a writer limit, not part of the format.
Format 27 (2026-12-15) places every kind of row of the snapshot (amendment 7): `share/heads` and
`signed-replay-receipt:*` are sync state; the work rows of an alternate key and the three retention
rows are frozen data; `share/versions/*` and `operation/grant/*` are device-local. A restorer removes
every device-local row of the files when it adopts them, and a device that catches up writes its own
`share/mine/*` and `operation/grant/*` rows again. The `share/relays` row is gone: no entry kind
wrote it.
Format 28 (2026-12-15) keeps the JSON members this build does not know on four rows when it
writes them again: the record row, the schema row, the replay stamp and the work row of a key. A
row written by a newer LastDB keeps what that LastDB added through a write of an older one.
Format 29 (2026-12-15) names a snapshot position in `snapshot-last.json` and in the catch-up
mark with the names of the frame (`signer`, `stream`, `seq`, `entry_id`, `time`), as the relay
API does (decision `decision-2026-12-15-relay-api-uses-frame-names`).
Format 30 (2026-12-15) uses the words of `contracts/glossary.toml` in the sync files (Amendment 1
of the same decision): `creation.json` replaces `birth.json`, the `sweep-*` files replace
`reclaim-*`, and the stored snapshot, sweep and catch-up rows name `seq`, `last_seq`, `owner`,
`creation_entry_id`, `blob_id`, `manifest_blob_id` and `time`.
Format 31 (2026-12-15) changes no stored file. It marks the relay protocol change that an older
build cannot speak: a request signature covers the host of the relay, `X-LastDB-Stream` is gone,
a `log.read` item is tagged by `kind` and a segment blob starts with `LDBSEG01`. A home of
format 30 moves with the one-time move, like any other format change.
Format 34 (2026-12-15) opens the home files: a file of the home (the database registry, the app grants,
the saved cloud connection, the upgrade and sync state files) skips a member it does not know, as a store
row does, so a newer LastDB may add a member without a new format. It raises only the writer format:
`min_reader` stays 33, because a build of format 33 reads every file this build writes.
Format 35 (2026-12-15) adds `crit` to the sealed accepted body: the members a reader must
understand to apply it. Every body this build writes leaves it out, so a build of format 33 reads
every home of format 35 correctly, and the minimum reader format stays 33.
Format 37 (2026-12-15) changes the bytes of every stored frame: a frame starts with the format
byte `0x01`, `needs` is a two-byte protocol feature level, no release version is signed, and the
header time is `time_ms`. The row `share/versions/<signer>:<stream>` is two bytes, the highest
`needs` read. It raises the minimum reader format to 37. A home of format 36 moves with the
one-time move.
Format 38 (2026-12-15) renames retired words inside stored and sealed bytes: the replay stamp
row and the stamp of a proposal intent name `time_ms` and `stream` (were `ordering_ms` and
`writer_device`), the signed creation entry of a database is kept at `share/cited/creation`
(was `share/cited/birth`), and the content key and the key of `local-file-refs.enc` come from
the Unified key rule (`store.content`, `store.file-refs`). The store descriptor, the data file
footer and the encrypted block header are big-endian. It raises the minimum reader format to
38. A home of format 37 moves with the one-time move.
Format 39 (2026-12-15) drops two stored values that no build writes any more: the `Single` and `Range`
schema types of a schema row, and `contribution` of an accepted body row. A build of format 38 reads
what is left, so `min_reader` stays 38.
Format 40 (2026-12-16) renames the stored members that still held retired words. Stamps and
positions name `time_ms` and `seq` (were `authored_at_ms`, `sequence`); replay stamps `signer`
and `seq` (were `writer_key`, `writer_seq`); `share/heads`, `share/mine/*` and
`operation/grant/*` name `stream`, `seq` and `entry_id`; `share/cited/*` stubs name `time_ms`,
`signer`, `stream`, `owner`, `seq` and `grant_time_ms`; `signed-replay-head:*` names `time_ms`
and `paused` (were `order`, `frozen`); the spool names `seq`, `stream`, `signer` and
`opened_head`; the retention policy names `ttl_ms` and `overridden_manifest_ttl_ms` and holds
milliseconds (was seconds); the node cleanup boundary names `main_head` and `cas_head`; a local
file reference names `blob_id`, `added_after_head` and `removed_after_head`; the cloud
registration intent names `cloud_device`; a managed tarball entry names `blob_id`.
`FileMarkerRow.sha256` (inside a signed body) and `OrderedFieldRow.order` (the schema document
behind the schema id) keep their names. It raises the minimum reader format to 40. A home of
format 39 moves with the one-time move.
Stored string tags for schema availability, alternate-key work, retention source,
cleanup phase, snapshot state, and tarball entries require a known value. A
reader refuses an unknown tag with a newer-LastDB error. Snapshot status and
operation results are preserved when their existing contents cannot be read.
These reader protections leave the bytes and home format unchanged.
Format 44 keeps the original file edit in the replay row. A signed repair of
that exact missing attachment adds a separate `repair_source` for reading
the encrypted bytes. Only databases that use this feature require reader 44.
The repair leaves the record's fields, edit order and deletion history alone.
Restoring a snapshot with these rows protects the database before it opens.

Format 43 adds a local, optional `log-sync/disabled` marker. It does not change
the database data or minimum reader. Earlier daemons ignore this preference
and can resume transfers if you downgrade. Keep a format 43 or newer daemon
to honor the opt-out.

Format 42 keeps the default minimum reader at 40. Only a database recording
a missing file needs reader 42 to preserve its missing status. A signed
missing notice names the version of the file. It leaves other fields alone
and a replacement file supersedes it. A device that still holds a verified
original can repair the file on its next snapshot.
Before a database begins relying on remote-only attachments, LastDB raises
that database's minimum reader to 41. An older writer counts resident files
and could omit unopened attachments from the next snapshot.

Older manifests may omit the version entirely. `vendor/laststore/README.md` describes the run-file
engine internals.

How a write leaves the home and reaches the relay is in
`designs/signed-log-on-local-machinery.md`. The relay is in
`designs/relay-protocol.md`.

## What an older reader may change

An unfamiliar optional member of a schema can be carried through a rewrite.
An unfamiliar field type, key layout or ordering can change which record a key
identifies. The reader stops before applying the definition or a deferred key
mark, including when the unknown type is nested. It leaves the original row
for a newer LastDB to read. An unfamiliar role on a stored grant retry also
requires an upgrade. The node cannot turn it into a known permission or sign
the same operation again. Reader-only unknown values have no serialized form.

The writer still emits the format 40 values. A new writer must establish that
its readers understand a new kind before using it. An unavailable schema
state, retention source or work phase remains a refusal. Guessing those
values could drop a schema or remove live records.

## The model in four sentences

- The store is the database.
- The spool is the outbox: the cloud log. It exists only to send this device's
  signed stream to the cloud, and the node never reads it back for a check.
  Only logs from other devices are opened.
- The relay is a mailbox for signed entries and files.
- A snapshot is the store's own files plus a signed entry that says which
  entries those files already hold.

## The one rule about sync state

**Rows in the store travel in a snapshot. Files beside the store do not.**

A restored home must know exactly which entries its files already hold, so the
position of every stream is a row in the store, written in the same
transaction as the record it belongs to. The spool's records also live in
`records` so each commit writes its entry atomically with the record; a
restore deletes those inherited spool records before opening its own device
stream, while `accepted-files/` and `log-sync/` stay outside the snapshot.

## Restore by id

A home that is lost is rebuilt into a new home with `lastdb cloud restore --recovery-phrase-stdin
--into DIR [--database ID]...`. The phrase gives the node key. The call always restores the default
database (the id the phrase gives, which a home always has) and restores each database it names
besides. Every database goes through the same steps, so a restored home has the layout above:

1. The relay is asked for the owner's streams of the database, and its creation entry is read from them. The
   creation entry must be signed by the database key and owned by this node's key; it is used to find and
   verify the snapshot. After the store opens, its hash must equal the creation entry the database runs with
   (for the default database that is computed from the seed), or the restore fails and leaves no home.
2. The newest snapshot, when there is one, is installed in `databases/<id>/data` while no store is
   open.
3. The staged home's `registry.json` gets the default row and a row for each other id, read key
   `derived`. The name of such a row is its id (the name of a database is not on the relay). A row
   holds no sharing spec, so a restored database can make a link again: `share/link` asks only what the
   signed grants let this node's key do there.
4. The one open opens each store. The store takes its own author stream, checks the stream
   positions the snapshot names, and reads every stream after them.
5. The staged home is published by one rename.

The staged home is `.lastdb-signed-restore-<uuid>` beside the destination, mode 0700, holding the
identity key (0600). A restore that ends normally or with an error removes it. A `kill -9` leaves it,
and nothing removes it later: the owner removes such a directory by hand. No sync loop runs on it.
A restore refuses a home that already holds `databases/registry.json` or a store.

The read key of a database this node made is derived from the node seed and the id, so the phrase and
the id are enough. A database this node received from another node has the read key its link gave. The
phrase does not derive it, and a restore that names such an id ends with "the relay holds no database
<id> for this recovery phrase" and leaves no home. How a node gets that key back after a lost home is
not decided (`designs/one-database-type.md`, section 9).

## The layout

`[S]` marks what a snapshot carries.

```text
<home>/
  identity.key               the node seed, 32 bytes. It stays on the device except through
                             the core pairing export, sealed to a one-time key. Embedded hosts
                             (`open_with_seed` / `commit_for_host`) keep the seed in host storage
                             without writing `identity.key` (refusing mismatches if present).
  cloud-credentials.json     the saved relay connection (LastDB Cloud)
  direct-r2-home.json        DEV transport marker bound to the personal database, recreated on R2 restore
  developer-api-key          optional mode-0600 saved LastDB Cloud developer API key (`lastdb cloud developer-key create --save`; not in a snapshot)
  origin-app.json            optional write-once mode-0600 Origin App attribution record (`app_id`, `recorded_at` in seconds since the Unix epoch), written on the first top-level publicly listed third-party registry app install (`lastdb setup --app` or `lastdb app install`) and read by `lastdb cloud payment checkout`; local-only (not in a snapshot; after restore, LastDB Cloud's server-side Origin lock remains authoritative once a subscription is paid)
  app-grants.json            local app grants (a node file, not a database file)
  telemetry-opt-in           optional marker file (written with `1\n`) opting this home into Sentry fault reporting (not in a snapshot)
  recovery-phrase.txt        optional mode-0600 protected recovery phrase written during cloud enrollment (not in a snapshot)
  .native_backup_*           mode-0600 self-serve cloud enrollment & credential-recovery state (`.native_backup_device_id`, `.native_backup_enrollment.lock`, `.native_backup_credentials.pending`, `.native_backup_registration.json`; not in a snapshot)
  lastdbd.lock               single-owner daemon lock held while `lastdbd` is running (not in a snapshot)
  .shutdown_flush_ready      clean-shutdown flush receipt written on graceful daemon exit (not in a snapshot)
  last_boot_error.txt        human-readable startup error written when daemon boot fails (not in a snapshot)
  .metadata_never_index      macOS Spotlight exclusion marker written at boot (not in a snapshot)
  owner.sock, apps.sock      the daemon's sockets (node files)
  logs/                      LaunchAgent stdout/stderr logs created by `lastdb service install` (not in a snapshot)
  programs/<version>/        the program pairs of `lastdb upgrade` (`lastdb`, `lastdbd`, and signed `release.json`). Inside the home, not a database file
  current, previous          links to a folder of programs/; the service runs <home>/current/lastdbd
  upgrade/                   the updater's state: `config.toml` (channel, auto, window, service_label), `history.jsonl`, `lock`,
                             `install-id`, `rejected`, `setup-pending`, `list-cache/`, `handoff.json`. Not in a snapshot
  ops-history/
    ops-<unix_secs>.jsonl    local request history lines written once a minute. Not in a snapshot.
  mailbox-disabled           optional mode-0600 marker. A regular file turns mailbox off for this home. Absence leaves mailbox on. `LASTDB_MAILBOX` overrides it: `0`, `false`, `off`, and `no` force off; `1`, `true`, `on`, and `yes` force on; any other non-empty value forces off. A symlink is not the marker. Not in a snapshot.
  databases/
    registry.json            every database on this node, the default one included: id, name,
                             relay, and how this node holds the read key (derived from its seed,
                             or given with the link it came by). `default_id` names the default one.
                             A row holds exactly these members; any other member is refused.
                             `FORMAT` (2), `HOME_FORMAT` (26)
    <id>/                    one folder for every database, the default one included. The default
                             database, one this node made and one it received differ only in their ids
      data/                  the store
        layout                   [S] 15 bytes `lastdb-store 1\n`: the snapshot layout, never the home format
        home-format                  `writer=44\nmin_reader=40\n` for an ordinary database.
                                     A database with deferred attachments requires reader 41.
                                     Later `name=value` lines are preserved. The marker stays local.
                                     A restore writes its own marker in the staged database.
        records/                     the records store (opened logged)
          store                  [S] 64-byte clear descriptor: magic, store id, CRC
          CURRENT                [S] sealed list of the live runs, and the frontier
          runs/<run id>.run      [S] immutable run files
          commit-log/<seq>.log       local commit-log frames; sealed into runs + CURRENT before a snapshot
          LOCK                       owner lock (not in a snapshot)
          CAS_DELETE, NODE_CLEANUP   authenticated maintenance checkpoints (not in a snapshot)
          accepted-files/            sealed files of spool entries not yet sent, one `<seq>.bin` each. Not in a snapshot.
        blobs/                       the file blob store, opened unlogged
          store                  [S] 64-byte clear descriptor: magic, store id, CRC
          CURRENT                [S] sealed list of the live CAS runs, and the frontier
          runs/<run id>.run      [S] immutable CAS run files
          LOCK                       owner lock (not in a snapshot)
        local-file-refs.enc          AES-256-GCM encrypted (0600, frontier-bound) catalog of files that
                                     records of this database hold by path; never travels in a snapshot
                                     (a snapshot seals each live referenced file into its private CAS copy)
        local/                       device-local derived state (not in a snapshot)
      data.restore/          a store that is behind installs the newest snapshot beside itself when the
                             node starts; `moving` in it says the move into the store began. The next
                             open of the store moves layout, home-format, records/ and blobs/ in first
      .signed-initial-snapshot, .signed-initial-snapshot-staging
                             prearm snapshot copy (holding `source-frontier`) kept beside `data/` when
                             a populated store begins syncing until its initial snapshot is published
  log-sync/
    device-id                  the device id of this installation. Pairing import writes a fresh
                               32-byte id and never copies the source device's id.
    pairing-session            optional mode-0600 one-time X25519 secret from `lastdb pair show-code`.
                               Deleted when import commits. Not in a snapshot.
    pairing-new-stores         optional mode-0600 list of derived databases whose stores this
                               device may create after pairing. An id is removed once its store
                               exists. Not in a snapshot.
    disabled                   local sync opt-out, survives restart and stays outside snapshots
    wake                       wakes the daemon's sync loop from the `lastdb` command
    <database id>/
      creation.json            creation salt, signature, and author time for an owned shareable database.
      cloud-usage.json         cumulative relay request and byte counts for the database
      segment-end-v1-<digest>  private retry boundary for a short batch of signed log entries
      incoming/                sealed blobs downloaded while applying another device's stream
      snapshot-last.json       the last snapshot this device published
      snapshot-known.json      what `lastdb status` prints
      snapshot-request, -result, -error
      snapshot-unverified      a snapshot entry is on the relay and its files are not checked yet
      sweep-due.json           a sweep of the relay is due for one snapshot
      sweep-last.json          what the relay held after the last sweep
      sweep-named.json         `named` digest-to-length map plus multi-turn sweep `files` and `bytes` totals; retained while a multi-turn sweep continues and deleted when the sweep completes or stops with no unsettled digest
      sweep-request, -result, -error
      restore-pending          the catch-up mark: the database is behind what the relay kept, and where the
                               catch-up of the next start stands (`behind` with the cause of a start that
                               could not, `replacing` with this device's own stream, `applying`)
      restore-own/             the unsent entries of this device's own stream and their sealed files (`<seq>.entry`, `<seq>.bin`), kept
                               while the snapshot replaces the store
```

Managed registry apps live outside `<home>/` under `<apps_root>/` (`$LASTDB_APPS_ROOT` or
`~/.local/share/lastdb-apps`, holding `private-lists.json`, `private-lists.lock`,
`dependency-transaction.json`, `dependency-install.lock`, and per-app
`<app_id>/{current,previous,install.lock,rejected-source,last-checked,last-steps.log,data/,versions/<sha>-<ts>/{lastdb-app-install.json,.lastdb-tarball-manifest.json,source/}}`),
and signed registry list caches live under `$XDG_STATE_HOME/lastdb-app-registry/` (alongside
monotonically retained verified `{api}.revocations.json` and `{api}.rotations.json` sidecars
under `<channel>/api/` or `sources/<source_hash>/<channel>/api/`). `last-steps.log` captures
lifecycle step output from background registry polling and quiet status/revocation checks (reset
when exceeding 1 MiB).
`.lastdb-tarball-manifest.json` (`disk_format::dto_home::TarballManifestFile`) records `sha`,
`tarball_sha256` (the archive digest for a registry source-tarball install, or the serialized
tree digest for `lastdb app install --from-checkout`), and the unpacked `entries`, alongside a
detached-HEAD stub at `source/.git/lastdb-tarball-head` so `prepare` scripts that invoke
`git rev-parse HEAD` still read the listed commit (`--from-checkout` receipts record
`trust: "local-checkout"` and `index: "file://<path>"`). None of those travel in a snapshot.

`commit-log/`, `accepted-files/`, `LOCK`, `CAS_DELETE`, `NODE_CLEANUP`,
`local-file-refs.enc`, and `local/` are explicitly excluded from snapshots
(`disk_format::layout::SNAPSHOT_EXCLUDED_PATHS`): a snapshot first seals `commit-log/`
into `.run` files and `CURRENT`, while the spool's `accepted_entries` and `accepted_state`
collections live in `records` runs and are cleared on restore before the new
device signs. A snapshot names the marker, and the descriptor, `CURRENT` and run
files of both run homes. It names nothing else.

Every key comes from the node seed in `identity.key`, which is also what the
recovery phrase encodes: the node key, the default database id, and the read key
of each database this node can derive. One database has one read key, and that key
seals the run files of its store, the payloads of its signed log and its file
blobs. The default database is no exception: its read key comes from the seed and
its id by the same function as the read key of any database this node made
(`owned::content_keys`: HKDF-SHA256 with the salt `lastdb:owned-database:content:v1`,
the seed as input and the database id as `info`, then the content key of that
result). A database this node received seals with the read key its link gave.

The seed in `identity.key` leaves the device only through `lastdb pair export`
(`LASTDB_PAIRING=1`). That command seals the seed, the node key, the database
list, and the received read keys from this registry into one mailbox object
for the new device's one-time X25519 key. The object lives in the core mailbox
namespace `lastdb:core:pairing`, which is not an app id, and the app API
refuses to open it. Import records derived non-default databases in
`log-sync/pairing-new-stores`, writes a fresh stream device id, writes the
registry, writes `identity.key` (or returns the seed without writing
`identity.key` on embedded hosts via `commit_for_host`), and deletes the
one-time key and the mailbox object. The new
device is another writer of the same node key. It is not a grantee.

A paired device holds the node seed, so it is the owner. There is no per-device
node-key revoke and no node-key rotation. Publisher, developer, and app keys
still revoke through `lastdb app revoke`, `lastdb app publish-key revoke`, and
`lastdb cloud developer-key revoke`. The `remove_member` database action ends a grant;
it does not unpair a device that already holds the seed. Destroying the
one-time key on import is cleanup, not a new revocation protocol.

A database's store seals its run files with the database's read key,
which every member holds, so the owner's snapshot of it opens as a member's
replica too. Its `snapshot` entries are on a stream of their own: the device id
comes from the birth device and the database id, so every owner device and
every member names the same stream. The files under `log-sync/<database id>/`
that name a snapshot or a sweep are kept for a shared database on an owner
device as for the personal database; `lastdb status` names only the personal
database's.

## Data an old build left

A format 26 home is made new and filled by the one-time copy, so it holds no
file or row of an older build. Nothing in it is read in an older form: a registry row with `spec`, a bare `sweep-named.json`
map, a plaintext `local-file-refs.json` and a receipt that lists its
dependencies without versions are each refused, not read past. The checks that
refuse a retired home layout (`received-databases/`, `disk-private/`,
`accepted-v1/`, the retired metadata prefixes) stay: they name the old home
and the copy that moves it.

## The rows

A run home holds sorted key and value rows in namespaces. All of them travel
in a snapshot.

### Records (`main`)

| Key | Value | Purpose |
|---|---|---|
| `rk:` | One whole record. At most 64 KiB. | The record. Read by key. |
| `ak:` | One alternate entry: an alternate key and the primary key it points to. | Finds the same record by another key. Holds no copy of the record. |
| `ad:` | The stamp of an applied delete. | Lets a later purge check the deleted record's tombstone revision. Sync ordering uses the `signed-replay-*` rows in `metadata`, not `ad:`. |
| `fi:` | An inline file, at most 64 KiB. | A small file travels with its record. |
| `dellog` | The delete audit ledger. | Who erased what, by key fingerprint. |
| `layout:keys` | `typed-ranges` | The key encoding of this home. |

An `ak:` entry of a field marked as an alternate key or as sorted is computed
from the record's fields and its primary key
(`designs/native-alternate-keys.md`, section 3): its range is the typed parts
joined in order, then the primary key, and the record keeps no copy of it. A
schema names no other key, so every `ak:` row of a declared key is of this kind.

The entries of one key are addressed by an id of that key: the schema's name,
the key's name and the field's own mark. A schema update that adds, changes or removes a
key therefore moves only the entries whose id changed. For each such id the
update writes one work row, in its own transaction, under one fixed id of the
same family that no key has (`ak:<work id>:<key id>\0`, the work id is
`sha256("lastdb:alternate-key-work:v1")` in the form of a key id). The row is
JSON: the key id, the schema, the key's name, the phase (`count`, `rows` and
`records` of a fill, or `remove`), the last row or record done, and the
counts. One worker per store fills or removes a page at a time and saves its
place in the row in the write scope of the page; the row is deleted when the
work is done. The rows are in a snapshot like any `ak:` row, so a device
restored from a snapshot taken during a fill resumes it. A build older than
the work rows never reads them: every reader of the family names the id of a
declared key.

One record value (`v = 3`, `disk_format::dto_store::StoredRecordRow`) holds
`v`, `key`, `fields`, `stamp`, optional `meta` (`source_file_name` plus
`metadata` including `created_by`/`updated_by`), optional `file` and
`file_version` (stream position addressing the external blob in `blobs`), and
optional `inline_file`. Those two file slots are independent: a record may hold
a full file and a small inline file (a thumbnail) together.

#### Check and rebuild the alternate-key index

The `ak:` rows are derived from the records: each live record has one row for each key of its marked fields it has every value for. An owner call compares the
two, or makes the rows match the records again.

```
POST /api/v2/db/alternate-keys
{ "database": "work", "action": "check" | "rebuild", "schema": "notes/Note" }

database names the database; omitted, the default database.

200
{ "alternate_index": { "action": "check", "schemas": [
    { "schema": "notes/Note", "alternate_keys": 2, "records": 4120, "rows": 8236,
      "missing_rows": 4, "rows_without_record": 1, "rows_not_matching": 2,
      "rows_deleted": 0, "rows_written": 0, "millis": 310 } ],
    "work": [] } }

lastdb admin alternate-keys check   [--database <id or name>] [--schema <name>] [--json]
lastdb admin alternate-keys rebuild [--database <id or name>] [--schema <name>] [--json]
```

- Without `schema` the call does every schema that declares alternate keys.
- `work` lists the work rows the store still holds: the keys it is filling
  after a schema update, and the keys whose entries it is removing. A check
  during a fill reports the rows the fill has not written yet as missing.
- `missing_rows` counts alternate addresses of live records that have no row.
  `rows_without_record` counts rows whose record is absent.
  `rows_not_matching` counts rows whose record now has another address under
  that key, and rows that cannot be read.
- `check` changes nothing. The CLI command exits 1 when one of the three counts
  is not zero.
- `rebuild` deletes each row that no live record owns and writes each row a
  live record lacks. It changes no record, signs nothing for the cloud log,
  and adds nothing to the change list. It works a page at a time (at most 128
  rows) and holds no schema in memory.
- A rebuild runs on a serving node. Each page reads its rows and records
  again inside one write commit, so no write runs between that read and the
  page's change, and the index is consistent after every page. Other writes
  wait for one page at a time. A read through a key is served as before the
  whole time: a page over a stale row is refused until the rebuild has passed
  that row, and no read is refused or left short because of the rebuild.
- A rebuild that stops early leaves the pages it finished repaired and the
  rest as they were. Run it again. A second run over a whole index writes
  nothing.
- No schema drop runs on that database during a check or a rebuild.

### File blobs (`blobs`)

| Key | Value |
|---|---|
| `fb:<space>:<sha256 of the record key>:<stream>:<sequence>` | The sealed bytes of one file version. |

The directory name says content-addressed. A record's file is addressed by its
record and by the write that made it, not by its content. The blobs on the
relay are the ones named by content (the SHA-256 of the stored bytes).

When a database on LastDB Cloud backs up a linked file, the node sends the encrypted
upload directly from its pending queue. The local link keeps pointing to
the original. After confirmation the node saves a small encrypted reference
in `log-sync/<database id>/attachment-versions` before releasing the queue.
The name uses the full primary key and the original signed file version.
The device's filesystem path stays private. Owned files can use
`log-sync/<database id>/file-blobs/<file_name>` for encrypted transfers.

A restore from LastDB Cloud keeps the authenticated encrypted index at
`data/blobs/attachment-index-v2` with the matching database generation.
Before installing a snapshot with deferred attachments or applying the
first deferred log entry, LastDB durably raises `data/home-format` to
`min_reader=41`. A failure stops the operation before the new records
become visible. Opening the database again preserves the higher minimum,
even after every file has been read. Other databases keep their own markers.
Install a build that supports named files on each device that will restore
these snapshots. The device can publish another snapshot without fetching
the photos. Incoming file changes retain the signed version and a verified
upload reference. An explicit read verifies the original or existing export
first. If neither matches, it requests the file through normal database
access, verifies the encrypted and plaintext digests, and returns bytes or
writes the requested export. It never overwrites a changed original.

Marking a file missing or available changes the record revision and gets a
new entry in the log. The record keeps its original write time for expiration.
A later text edit can advance the record while retaining a file linked before
sync started. During schema recovery, LastDB checks that file's own version
and path against the signed snapshot index before applying any later notice.

An owner keeps bounded, encrypted cleanup evidence in `sweep-attachments-v1`.
After a replacement snapshot covers a file, LastDB checks the retained
snapshot, later changes and local references. It can remove an obsolete
private copy before it asks Lambda to remove the cloud copy. There is no
need for a cloud deletion receipt. The private name, size and digest must
match. Unfinished uploads, busy files and pending snapshots defer removal.
Linked originals and the native record store remain untouched.

An owner device that was offline during cleanup can retire its own encrypted
copies when it catches up. In `attachment-versions` a private lookup by file
name links a confirmed upload to its original stream position. LastDB checks
the upload receipt, coverage by the signed snapshot, retained logs and the
current local records before removing a copy. It scans a bounded page on
ordinary sync turns. Missing or inconsistent evidence leaves the file in
place. No cloud deletion or extra wake-up is required.

### Sync positions and last writer (`metadata`)

| Key | Value | Purpose |
|---|---|---|
| `signed-replay-winner:record:<hash>` | `time_ms`, `signer`, `stream`, `seq` | The stamp of the newest write of a record's fields. An incoming entry replaces the fields only if its stamp is higher. |
| `signed-replay-fields:record:<hash>` | `fields`, `writer`, `created_by`, `meta`, `time_ms`, `inline_file` | Winning record payload held while a `file_required` record awaits its file. Any other member is refused. |
| `signed-replay-fields:schema:<space>:<hash>` | Empty marker. | Indexes pending `signed-replay-fields:record:<hash>` rows by schema space so dropping a `file_required` schema sweeps them and their replay stamps even when no record or applied-delete row was materialized yet. |
| `signed-replay-file-winner:record:<hash>`, `-inline-winner:record:<hash>` | `time_ms`, `signer`, `stream`, `seq` | The stamp of the newest write that set or cleared a record's file, or its inline file. A delete is a write of both. The file row can carry the signed repair source separately. |
| `signed-replay-delete-winner:record:<hash>` | `time_ms`, `signer`, `stream`, `seq` | The stamp of the newest delete of a record. A write at or below it is not part of the record's current life. |
| `signed-replay-created:record:<hash>` | `stamp` (the four stamp fields), `created_by` | The first write of the record's current life: the lowest stamp of a write above its newest delete, and the writer the record names as `created_by`. |
| `signed-replay-created:schema:<hash>` | `stamp` (the four stamp fields; `created_by` omitted) | The first declaration stamp of a schema's current live epoch (above its newest drop fence), cleared when the schema is dropped. |
| `signed-replay-created:schema-decl:<hash>:<time_ms_hex>:<seq_hex>:<stream_sha256>` | `stamp` (the four stamp fields; `created_by` omitted) | Compatible declaration stamps of a schema's current live epoch (`<time_ms_hex>` and `<seq_hex>` are 16-digit lowercase hex; `<stream_sha256>` is `sha256(signer + "\0" + stream)`). Retained across snapshot trims so late compatible declarations still compute the earliest live-epoch record floor, pruned at or below a rising `schema-fence`, and cleared when the schema is dropped. |
| `signed-replay-winner:schema:<hash>` | `time_ms`, `signer`, `stream`, `seq` | The stamp of the newest schema put or drop. |
| `signed-replay-winner:schema-fields:<hash>` | `fields` (map of every declared field to its stamp), optional `purpose` stamp, required `deferred_keys` and per-field `meta` maps (either map may be empty) | Per-field replay provenance for additive schema superset merges, so concurrent field and mark edits converge independently of arrival order. `purpose` exists exactly when the schema has non-empty `purpose_statement`; `meta` has stamps only for optional metadata that is present. A declared field without its own stamp, or present optional metadata without its own stamp, is invalid. No schema-wide stamp fills a missing field or purpose stamp. Cleared when the schema is dropped. |
| `signed-replay-drop-winner:schema:<hash>` | `time_ms`, `signer`, `stream`, `seq` | The stamp of the newest schema drop, incompatible replacement, or post-drop recreation, so record entries older than that floor stay superseded. |
| `signed-replay-drop-winner:schema-fence:<hash>` | `time_ms`, `signer`, `stream`, `seq` | The stamp of the newest explicit schema drop or losing incompatible schema declaration, fencing older schema declarations while allowing compatible intermediate declarations above the fence to merge into a newer winning schema. It is present exactly when `signed-replay-drop-winner:schema:<hash>` is present; a mismatched pair is invalid. |
| `signed-replay-drop:schema:<hash>` | `<receipt id>:<digest>` | Marks an in-progress paged schema drop so an interrupted drop resumes under the same receipt and blocks conflicting edits until removal finishes. |
| `signed-replay-chain:<device id>` | `seq`, `hash`, `order` | The newest entry of this device's stream, written by the commit that signed it. The next commit signs the entry after it. It can be ahead of this device's `signed-replay-head` row by the entries the relay has not acknowledged. |
| `signed-replay-head:<node key>:<device id>` | `seq`, `hash`, `time_ms`, `paused` | The last entry of one device stream that this node applied, and for its own stream the last entry the relay acknowledged. |
| `signed-replay-receipt:<receipt id>` | The digest of a completed schema drop. | Makes the store's paged schema removal idempotent once finished. |
| `signed-log:<key>` | Opaque bytes subject to the native store’s value limit. | Signed-log metadata can hold an entire signed frame. When a build cannot interpret a verified frame, it keeps the exact bytes under `share/held/<stream>` so the pause survives a restart without the relay. A shared database keeps its birth, grants, proposal inbox, decisions and device heads here, under `share/` (`share/cited/creation`, `share/heads`, `share/versions/*` (the highest protocol feature level read on each stream, 2 bytes, big-endian), `share/cited/*`, `share/grant/*`, `share/decided/*`, `share/inbox/*`, `share/mine/*`; `designs/shared-databases.md`, "Signed-log rows"). The personal database keeps its birth there too (`share/cited/creation`, the signed birth entry) with the head row of its birth stream (`signed-replay-head:<owner key>:<birth device>`). Its first sync turn writes both in one transaction if they are missing. The node interprets these keys and values. A row is written in the transaction of the write or applied entry it belongs to, so it travels in a snapshot like the other rows here. A restorer removes the device-local rows of the snapshot format (`contracts/disk_format/src/snapshot.rs`, group `device_local_reset`) when it adopts the files. |
| `mutation_author_clock:<sha256_hex(device_id)>` | Physical nanosecond floor and logical counter. | Stamps local writes and rises past every remote entry applied here. Key suffix is the lowercase hex SHA-256 of the device id. |
| `changes:<stream>:<seq>` | One changed key. The newest 250,000. | The local changes list for apps. It is not the cloud log. |
| `portable-local-author` | The local author stream. | Numbers local writes. The changes list reuses its numbers. |
| `__content_key_proof_v1` | A sealed constant. | Proves the content key at open. |

The head row and the record are one store transaction. "Accepted" and
"applied" are therefore one fact, and sync replays no stream entries on restart.

A write made on this device becomes the next entry of the device's stream in
the transaction that commits it. Its order value is the millisecond of its
author time (the clock gives each captured write a millisecond of its own), and
its sequence number is the one after the `signed-replay-chain` row, which is
also its number in the spool. The commit seals the body with the database read
key, signs the entry, writes the stamp rows and moves the chain row. Nothing
about a write changes when it is sent. A home whose spool holds writes that an
older build left unsigned does not open: its database is unavailable and names
the remedy, which is to run the older build until it has sent them. A store
that does not open never stops the node. The rule is the same for every
database, the default one included: the node starts and serves the others, a
request to that database gets HTTP 503 with the cause, `/api/v2/status`
(`databases.unavailable`) and `lastdb status` name it, and the next start opens
it again. The store of a database this node joins opens only once the node
learned the creation entry of the database from the relay: until then the database
waits, with no store folder contents, and `databases.waiting` names it with the
cause. The start fails only when the home itself cannot be used: no identity
key (or on an embedded host using `open_with_seed`, an existing `identity.key`
whose seed does not match the host-supplied seed), no readable
`databases/registry.json`, or another process that holds a
store of this home. An
entry of another device is compared with the stamp rows when it arrives, part
by part: the fields, the file and the inline file each take the value of their
newest write, so the result does not depend on the order of arrival. A write
that names no file does not change the file. In a schema that requires a file,
when winning fields arrive before the record's file, `signed-replay-fields:record:<hash>`
holds that payload until a winning file arrives (materializing the record and
clearing the saved row) or a newer write or delete supersedes it; a record
whose file is cleared is removed while its winning fields stay saved for any
later winning file. Record entries older than `signed-replay-drop-winner:schema:<hash>`
stay superseded even if a later schema put recreates the schema.

A record's `created_by` is the writer of the first write since its last
delete, and it is the same on every node. A write that makes a record where
none was live writes `signed-replay-created:record:<hash>`. An entry of another
device that arrives later but carries a lower stamp, above the newest delete,
lowers that row, and the node rewrites the record's `created_by` (its fields,
files and `updated_by` stay). A newest delete removes the row and moves
`signed-replay-delete-winner:record:<hash>`. One case can still differ between
nodes: a delete that arrives after a newer write and falls between the first
write and the newest write. The store keeps only the newest write, so the node
then names the newest write's writer as the creator, while a node that applied
a write between that delete and the newest write first names that write's
writer. A home made before these rows has no `created` row for its live
records; such a record keeps the `created_by` it has.

A snapshot is refused while the spool holds an entry the relay did not
acknowledge.

### Schemas (`schemas`, `schema_states`)

- `schemas/<name>`: JSON encoding of `schema_types::DeclarativeSchemaDefinition` (declared fields, key definitions, file policy, and retention config).
- `schema_states`: schema catalog state (scanned from byte `0x01` onward) plus `\0`-prefixed retention (TTL) rows:
  - `\0retention_policy\0<schema>` (`SchemaRetentionPolicyRow`)
  - `\0retention_hash_partition\0<schema>...`
  - `\0retention_age\0<schema>...` and `\0retention_age_latest\0<schema>...` (`SchemaRetentionAgeRow`; `written_at` is in seconds since the Unix epoch)

## A run file and the commit log

- A run is one immutable file of rows in ascending key order. A row is a key
  and a value, or a key and a tombstone.
- Each block is compressed with zstd when that makes it smaller, then sealed
  with AES-256-GCM. The block key comes from the home key and the run id. So a
  run file goes to the relay as it is, with no second sealing.
- `records` opens with a commit log (`RunHome::open_logged`): each commit
  appends one encrypted frame to `commit-log/<seq>.log` with one ordered flush
  and adds the commit to the in-memory layer. At open, frames above `CURRENT`'s
  frontier replay into memory and retired `.log` files already covered by
  `CURRENT` are unlinked. Background sealing, explicit cleanup, snapshots, and a
  clean stop (`close_log`) write the logged commits into a sorted `.run` and
  publish `CURRENT` by rename.
- `blobs` opens unlogged (`RunHome::open`): each commit writes a sorted
  `.run`, makes it durable, and publishes `CURRENT` by rename directly. A read
  holds one published root (`CURRENT` plus any memory layer) for its whole call.
- Eight runs of one level merge into one. Run files grow over time, and a
  snapshot uploads only the files that the relay does not hold (it asks the
  relay with `blob/list`). After the snapshot is named, the relay drops the
  files that only an older snapshot named.
- A lookup reads the footer and the top block, one index block and one data
  block. A home keeps at most 32 run readers open. A reader holds no record.

## The spool

- The spool is this device's signed stream on its way to the relay. The node
  writes it and does not read it back for a check. The one read of a finished
  entry is the sender's, and that read is the upload. Status fields keep the
  name (`spool_head`, `spool_confirmed_through`).
- Every commit of a captured home puts one entry in the spool before the
  caller is told. One write is one entry. A schema put or drop is an entry.
- The spool is records in `records`, written in the same commit as the write
  they describe, so a write and its entry become durable together:
  - `accepted_entries/<seq>`: the signed entry of the device stream, as the
    bytes the relay stores, after a short header (`seq`, optional sealed
    `file_sha256`, and `file_bytes`; any other field is refused). The key is
    the sequence as 20 digits.
  - `accepted_state/state`: the acknowledged position, the upload position
    that confirms it (one record, so the two are one write), `snapshot_required`
    and the store head when the stream started (`opened_head`). The head is the last entry, or the
    acknowledged position when no entry is left.
  - A captured write's mutation id is new by construction: a record write
    carries a fresh UUIDv4 that the node made, and a schema put or drop names
    its author millisecond, which is above that of every earlier entry. A commit
    that repeats an id in the same batch, or one held by a queued write, is
    refused in memory before the stream moves.
- The sealed file that an entry names stays a file, `accepted-files/<seq>.bin`,
  because it can be larger than a record. It is written in order before the
  commit of its entry. A file that a write links by its path is read once, at
  the commit. Sealed files count toward the size limit of the spool (1 GiB).
- The store makes the entry in the commit: the host gives it an author that
  seals with the database read key and signs with the node key. The sender
  flushes the drive to the medium, reads a page of entries, uploads any named
  blobs and packs the signed entries into a log segment for the relay, and when
  the relay acknowledges, one commit moves the acknowledged position, records
  the upload position and deletes the sent entries. Their files are removed
  after that commit; an open removes any file outside the spool. The sender
  signs nothing, and a retry sends the same entries.
- Before uploading a short batch of log data, the sender saves its end in
  `log-sync/<database id>/segment-end-v1-<digest>`. The name hashes the relay
  origin, database ID, creation entry ID, signer and device stream ID in that
  order, separated by line feeds. The mode-0600 file holds a JSON array of
  the preceding spool position, last included position and final signed entry
  ID. The sender writes it by atomic replacement with a full flush. A full
  page already has a fixed end and needs no new marker.
- Keep this file across restarts. If the upload finished before the log
  append, a retry checks the saved entry and sends exactly the same range,
  even when new writes have arrived. An unreadable marker or a pending
  range that disagrees with the signed queue stops the upload. Once the
  spool acknowledges the saved end, the next short batch can overwrite the
  marker. It never enters a snapshot and never authorizes deletion.
- A home captures exactly when something sends the spool: it has a relay, it
  already has a spool, or it is a restore.
- A spool that has recorded no write starts at the head of its device's chain
  (`signed-replay-chain:<device>`): the entries up to it were sent before.
- `snapshot_required` means the home held data before it began to capture:
  nothing is read for upload until a first snapshot covers that data.
- A snapshot carries the spool records of the home that took it. A restore
  deletes them in its first commits and starts an empty spool for its own
  device.
- One commit captures at most 1024 mutations.
- The sequence number of the signed entry is the number of the spool entry. A
  commit refuses a note signed with another number.
  Each captured schema put or drop derives its mutation id from the schema
  name, definition identity (or `drop`), and `authored_at_ms`, so repeated
  `put -> drop -> put` or `drop` transitions each receive their own spool entry
  and stream sequence. The author clock gives each entry a millisecond above
  the one before it, so two schema entries never share an id.
- A build from before this layout kept the spool in `records/accepted-v1/`.
  This build does not open a store that still has that folder. The one manual step:
  run the older build until `lastdb status` shows every write acknowledged,
  stop it, check that `accepted-v1/state.json` has head equal to acked and that
  there is no `pending.json`, move `accepted-v1/` to the Trash, start this
  build.

## What an acknowledgement means

- In `records`, a commit appends one frame to `commit-log/<seq>.log` and
  syncs that file in order; sealing and `blobs` commits write `.run` and
  `CURRENT`, syncing each file and folder in order. On macOS each sync is an
  ordered write (`F_BARRIERFSYNC`): the bytes are on the drive and stay in order
  with later writes, and the drive's cache is not emptied. On Linux each sync is
  `fdatasync`.
- So a crash of LastDB or of the operating system loses no acknowledged write.
  A sudden power cut on macOS can lose the newest acknowledged writes that are
  still in the drive's cache, in order: the store is never torn, and a write
  and its spool entry are lost together.
- Nothing that a power cut can still take leaves the machine. Before the sender
  reads a page of entries, before a synced or preserved initial snapshot leaves
  the machine, and before a flush receipt, the drive is flushed to the medium
  (`F_FULLFSYNC` on macOS). The sender skips the flush when an earlier flush
  already covered every entry up to the spool's head.
- The files under `log-sync/` and `ops-history/` that only signal or count wait
  for less. A write wakes the sync loop inside the daemon and touches no file.
  `wake` is an empty marker with no flush that only the `lastdb` command
  creates. `ops-history/` appends once a minute without a drive flush.
  `cloud-usage.json` is an ordered write and a rename, so a power cut can lose
  its newest count but never tear it.

## What a snapshot is

- The files marked `[S]` above, pinned at one instant (after sealing
  `records/commit-log/` into `.run` + `CURRENT`). The signed manifest records
  the objects needed to restore this exact state.
- When the database has live attachments or file runs, the version 2 cloud snapshot omits the
  `blobs/` tree. It lists the individual encrypted attachments already uploaded
  with the writes and includes an encrypted index for rebuilding that tree.
  A full restore verifies the resulting file rows before installing the store.
  A deferred restore verifies the index first and each file on demand.
  Version 1 snapshots continue to install both native trees. Older LastDB
  releases require an upgrade to restore a version 2 snapshot.
- `log-sync/<database>/attachment-hints/` holds expendable, encrypted references
  to acknowledged uploads. Missing hints can cause an extra file upload.
  Hints never authorize deletion and never enter the snapshot.
- Before uploading, LastDB saves an encrypted retry plan under
  `log-sync/<database>/snapshot-pending-v1-<digest>`. It binds the plan to
  this database, its creation entry and the relay. An identical retry reuses
  the manifest and encrypted indexes. A changed database gets a fresh plan.
  Successful publication clears the plan. The plan cannot authorize deletion.
- If an interrupted upload is replaced by a different cut, LastDB checks
  the earlier stream positions and the committed lengths and digests of
  previously absent snapshot objects. It excludes file attachments. The
  new signed manifest may include `recovery/replaced-v1`, an encrypted list
  of those objects. Any owner device can use it once another signed snapshot
  covers this one. The reader skips it during restore. If the list cannot
  fit, backup continues and cleanup leaves unproven objects in place.
- A private `.snapshot-files-<uuid>` directory holds temporary file data.
  Its writer locks a marker tied to the directory's name and filesystem
  identity. A later snapshot can reclaim the directory after an interruption
  only when that marker matches and the lock is available.
- A signed `snapshot` entry that names the manifest and, for each device
  stream, the last entry the files hold. Those positions are the head rows as
  they were at the same instant.
- A file that a record holds by path is sealed into a private copy of the file
  store for the snapshot, as one value. A value holds at most 32 MiB
  (`MAX_RUN_VALUE_BYTES`), so a record file is at most `MAX_RECORD_FILE_BYTES`
  (32 MiB less 29 bytes of sealing). `/app/v6/write` refuses a larger file with a 400
  that states both sizes: a file the snapshot cannot carry is never accepted.
- A restore installs the files with no store open, checks that the head rows
  equal the positions in the entry, and reads each stream after its position.
- Before trimming covered entries, LastDB reads and checks the current
  manifest and its encrypted attachment index. It saves the objects that
  verified earlier snapshots, bound receipts and covered entries named. Only these objects
  can be retired, and the current snapshot and later entries take priority.

## Names

The code and the wire keep some names from earlier designs. This is what each
one is.

| Name in code or on the wire | What it is |
|---|---|
| `accepted_entries`, `accepted_state`, `accepted-files`, "accepted stream", "upload queue" | The spool. |
| `node_key` | The owner's key. It comes from the recovery phrase and is the same on every device of the owner. |
| `device_id` | The id of one stream. One per installation, plus two that are no device: the birth stream and the snapshot stream of a personal database, both derived from the seed. |
| `lamport` | The order value: the commit time in milliseconds, raised to one more than the highest value the device has seen. Not a Lamport counter. |
| `signed-replay-*` | The rows for sync positions and the last-writer rule. Sync replays no stream entries on restart. |
| `blobs`, `cas_blobs` | The file blob store. Keyed by record and write. |
| `portable-local-author` | The local author stream. The other `portable-*` keys are retired and the store refuses them. |
| `owner.sock` | The owner socket of the daemon. |
| "cloud sync", `lastdb cloud`, "relay", LastDB Cloud | One connection. The copy of the streams and snapshots on the relay is the backup, and reading it is the sync. |

## Version numbers

Only the first one is the disk format; the complete canonical table lives in
[`contracts/disk_format/src/versions.rs`](../contracts/disk_format/src/versions.rs).

| Number | Where | What it versions |
|---|---|---|
| 44 (`min_reader` 40 by default) | `HOME_FORMAT`, `HOME_MIN_READER` and `DEFERRED_FILE_MIN_READER`, the `home-format` file, `lastdb status` | Each database records its highest writer and the oldest reader allowed to open it. A format 40 build can still read an ordinary database. Deferred attachments require format 41, missing markers require 42 and repairs require 44. |
| v2 | `store`, `.run` | The run file engine (laststore) |
| v1 | `layout` | The name of the marker file |
| 3 | `RECORD_VALUE_VERSION` | The encoding of one record value |
| 14 | `RECORD_PROFILE` | An internal profile number of the run home |
| 5 | `IDENTITY_HASH_ALGO_VERSION` | The schema id recipe (`schema_types::schema_id`): SHA-256 of `lastdb:schema-id:v2\0` and the JCS form of the identity document (name, primary key kind and range type, each field's name and type, `file_required`). One id is the catalog identity and the portable definition id. Display text, field descriptions and field marks are outside it |
| 2 | `REGISTRY_FORMAT` (`databases/registry.json`) | Node database registry format |
| 2 | `SPOOL_STATE_VERSION` (`accepted_state/state`) | Spool state row version |
| 1 | `APP_GRANTS_VERSION`, `PRIVATE_LISTS_VERSION`, `NATIVE_BACKUP_REGISTRATION_VERSION`, `LOCAL_FILE_REFS_VERSION`, `SHUTDOWN_FLUSH_READY_VERSION` | Node/home JSON state file schemas |
| 1 | `ACCEPTED_BODY_VERSION`, `CAS_DELETE_INTENT_VERSION`, `NODE_CLEANUP_VERSION`, `ENVELOPE_VERSION` | Spool body, checkpoint, and encryption envelope versions |
| 1 | `X-LastDB-Relay-Protocol` | The relay wire protocol |

## Compatibility after distribution

Once a build is distributed, every later build must open and decrypt homes
whose `min_reader` it meets, and every earlier build of format at least that
`min_reader` must read what the later build stored without misreading it. A
stored addition that an older build ignores correctly raises `HOME_FORMAT` only.
If a layout, codec or key derivation change breaks that promise, raise
`HOME_MIN_READER` with `HOME_FORMAT`, and declare why in `versions.rs`
(`// min_reader <n>: <reason>`; `scripts/ci/check_contracts.py` asks for it),
before distributing the change. Record the supported copy procedure here.

The format-16 exception is [Homebrew 0.23.62](https://github.com/EdgeVector/homebrew-lastdb/pull/217).
It used the earlier default-store path and encryption keys with the same marker.
It reached Homebrew and the DEV update list. The PROD update list excluded it.
The fixed compatibility baseline is Homebrew 0.23.104, the stable release current when the strict API contract landed.

Required CI uses `scripts/operations/upgrade_apps_proof.py` to write a known
record with that pinned release on a fresh synthetic home, and
`scripts/operations/pinned_home_proof.py` on Apple Silicon against the pinned
format-16 nightly (`nightly-20261211-f42f42d8d`, the owner's build when formats 17
and 18 were made). A candidate with the same marker must pass the home both ways:
upgrade, write a second record, roll back, and read back both records. For a
higher format number, as format 23 is, the pinned build's updater must refuse
the switch at `download` and leave the home byte for byte as it was.
`scripts/operations/home_copy_proof.py` copies a home of the same pinned build
into a fresh home of the candidate with `lastdb home` and verifies it. Keep the
baseline fixed for the life of the format. When a new format ships, pin its
first supported release. The previous-nightly and release-list proofs continue
to cover recent writers.

## Older descriptions

These describe earlier designs and are history:

- The unified mutation log design, removed from this repository by #1674
  (`git show f43398cc7^:docs/designs/unified-mutation-log.md`): one cloud log
  for each database, with the cloud assigning order.
- The disk and storage format proposals of 2026-11-05 to 2026-11-07, kept
  outside this repository: a journal inside the store with `portable-entry`
  rows, `applied_through` and `uploaded_through` cursors, and log files named
  by sequence range. The store refuses those keys as retired.

## Moving a home to another format

A home is never converted in place and no build reads two layouts. A format change is one manual copy
into a fresh home: `lastdb home copy` of the new build (Rust CLI on the `lastdb_api` contract)
reads the old node and writes the new node through the normal calls. Files that are not records
(`identity.key`, `cloud-credentials.json`, `app-grants.json`, `programs/`, `current`, `upgrade/`) are not
carried by the copy; [docs/home-format-change.md](home-format-change.md) is the user procedure.

### Interim Homebrew 0.23.62 layout

Version 0.23.62 printed format 16 while the default store was still at
`data/`. Later format-16 builds seal that store with a different key under
`databases/<id>/data/`. The current updater checks the layout and refuses the
interim pair on a populated unified home. Older updaters predate this guard.
Keep the working 0.23.62 installation until a separate fresh home is verified and
record counts, file contents, and cloud sync match.

Generic database grant operations retain `operation/grant/<sha256(app,id)>`
rows in the signed-log metadata family. Each row holds the request hash and
exact grant acknowledgement and commits atomically with the signed entry.
Snapshots retain these local recovery rows; a reply lost after commit is
recovered without signing another grant or extending its lifetime.
