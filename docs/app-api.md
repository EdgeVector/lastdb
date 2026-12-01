# The app API: one read, one write

The explicit definitions are in `lastdb_node/app-api.json`.
When this document and that file differ, the file wins.

Status: this is the contract (Tom, 2026-11-16). This document describes
what `lastdbd` serves today and names what is not built yet.

The app API is the interface for apps installed through the app registry. It
has two routes plus the `changes` extension. Each takes a list; one item is a
list of one. The owner socket also serves databases, sharing, status, the
schema catalog, and admin. Record reads and writes go through these routes.

## Read

```
POST /v1/read
{ "reads": [
    { "schema": "notes/Note", "key": { "hash": "n1" } },
    { "schema": "notes/Tag",  "range": { "hash": "work" }, "limit": 100, "keys_only": true },
    { "schema": "notes/Note", "via": "by_author", "range": { "hash": "tom" } },
    { "database": "work", "schema": "notes/Note", "key": { "hash": "n1" } },
    { "schema": "notes/Note", "keys_only": true, "limit": 100 }
] }

200
{ "results": [
    { "records": [ { "key": { "hash": "n1", "range": null }, "revision": "9c2e…", "created_by": "ab12…", "updated_by": "ab12…", "record": { … }, "file": null, "inline_file": null } ], "next_cursor": null },
    { "keys": [ … ], "next_cursor": "b3f1…" },
    { "records": [ … ], "next_cursor": null },
    { "error": { "code": "not_found", "message": "…" } },
    { "keys": [ { "hash": "n1", "range": null }, … ], "next_cursor": "7a09…" }
] }
```

- A read of records names a schema and exactly one of `key` or `range`.
- `key` is one record: `hash`, and `range` when the schema has one.
- `range` is the records under one `hash`: all of them, those with a `prefix`,
  or those from `start` up to `end`.
- `via` reads through a named alternate key. The reply holds the primary keys.
  The key is one the schema declares, or one this device declares with
  [`alternate-keys`](#alternate-keys). A name declared in both places is read
  from the device's declaration.
- `via` also names a field the schema marks as an alternate key or as sorted
  (see [A field marked as an alternate key](#a-field-marked-as-an-alternate-key)).
  LastDB computes those entries; the read gives typed values.
- `limit` bounds a page. `next_cursor` is an opaque string; send it back as `cursor`.
- `keys_only` returns keys without records. An app can list the keys of a schema
  a page at a time. There is no filter on a field value.
- A `keys_only` read with neither `key` nor `range` lists the primary keys of the
  schema's records (Tom, 2026-11-17). A page holds 100 keys unless `limit` says
  otherwise, and at most 1000. Follow `next_cursor` until it is null for all of
  them. It takes no `via`, no `file`, and no `file_dir`. An app that keeps
  something derived from a schema uses it to build and to rebuild.
- `database` selects a database. Omit it to use the personal database. The read still returns one result per item.
- A received database uses the same request and the same reply as an owned database: a keyed read, a range, `keys_only`, paging, and `via`. The node reads the receiver store. `via` uses that store's alternate keys. An alternate the schema does not declare is the same error as on an owned database.
- A received database is readable once its signed log has materialized into the receiver store. If the receiver store cannot be opened, the message is `database store is unavailable`.
- An unknown identifier is `not_found`. Its message is `database is not registered on this node`. A registration that is not a signed log gets that same message. A bad identifier is `invalid_request` and its message is `invalid database identifier`.
- On the app socket the usual grant check still applies. The schema must be in the app's `access.read`, or the app must have `"*"`.
- Each read gets its own result or its own error, in order. One list holds at most 64 reads.

## Write

```
POST /v1/write
{ "mutations": [
    { "schema": "notes/Note", "op": "create",  "key": { "hash": "n4" }, "record": { … } },
    { "schema": "notes/Note", "op": "replace", "key": { "hash": "n1" }, "revision": "9c2e…", "record": { … },
      "alternates": { "by_author": { "hash": "tom", "range": "n1" } } },
    { "schema": "notes/Tag",  "op": "delete",  "key": { "hash": "work", "range": "2026-11-16" }, "revision": "41ab…" }
] }

200
{ "written": 3, "revisions": [ "77d0…", "a3f1…", "c09e…" ] }
```

Every write carries a condition, so two writers cannot overwrite each other without knowing it.

- `create` writes only when no record holds the key. It carries the record and no revision.
- `replace` writes only when the record is still at `revision`, the revision the caller read. It carries the complete record.
- `delete` deletes only when the record is still at `revision`. It carries no record.
- A mutation whose condition does not hold refuses the whole list with `409 conflict`. The reply names that mutation and why. The caller reads again and decides.
- `index` is the zero-based position of the first mutation whose condition failed. `reason` is `exists` when a `create` finds a record at the key, `absent` when a `replace` or a `delete` finds no record, or `revision` when the record is at another revision.
- `{ "error": { "code": "conflict", "message": "mutation 1: the record is at another revision", "index": 1, "reason": "revision" } }`
- A schema that declares named alternate keys (`record_keys.alternates`) takes their addresses in `alternates` on a `create` and a `replace`.
- A field marked as an alternate key or as sorted takes nothing: LastDB computes its entries from the record, in the transaction of the write. A write that names a marked field in `alternates` is refused with HTTP 400 (`<field> is a field marked as an alternate key; LastDB computes its entries from the record, and a write sends no value for it`). A delete needs only the primary key.
- A write that names a key the schema does not declare in `alternates` is refused with HTTP 400 (`<name> is not an alternate key of the schema; ...`).
- A later declaration may remove a named alternate key, and a schema without named keys may add them (Tom, 2026-11-28). The primary key stays the same, and a named key is never changed or added beside existing ones: mark a field instead (see [A field marked as an alternate key](#a-field-marked-as-an-alternate-key)), which a declaration may do at any time. A named key becomes a marked field in one declaration that removes the key and marks the field. After a removal a record written earlier still stores a value for the removed key: LastDB ignores it, drops it when the record is next written, and does the same for a value in another device's entry. LastDB fills the named keys that stay again from the values the records store, because their entries move. A named key added to a schema that had none gets no value for the records already there: a record gets an entry under it when the app next writes the record, and until then a `delete` of that record is refused.
- The list is all or nothing. Every mutation in one list names the same database. Omit `database` to use the personal database.
- The write call is the same for every database. The node asks what the grants of the database let its own key do, and takes the first that applies. A key that may write directly commits the list: HTTP 200, `{ "status": "applied", "written", "revisions" }`. That is every database this node made, the personal one included. A key that may only propose (a member with `submit` or `write`) signs the write as a proposal and writes no record: HTTP 202, `{ "status": "pending", "mutation_id", "submission_sequence" }`. A node that may decide the proposal publishes it or signs that it is not accepted, and a read on the member's device shows the change only after that. The `write_status` action says what became of it. A write that waits is one mutation with no file: a list of two or more is HTTP 400, and so is a file. Both are limits of what a key that may only propose holds, on every database. A list is one commit, and a proposal is decided one record at a time, so a list could be half accepted. The signed proposal names no file, so a write with a file needs a key that may write directly. The device runs the record rule first, so a change the owner would not accept is refused at once (`not_record_creator`, `expected_state_mismatch`) and nothing is signed. An `Idempotency-Key` header (a lowercase hyphenated UUID) names the proposal, so a retry signs once; without it the node makes the id. A key that may do neither (a member with `read`) is refused: HTTP 403, code `permission_denied`, message `this node holds no permission to write in this database`.
- The reply comes after the write is on disk. `revisions` holds the new revision of each record, in order.

A read returns each record's `revision` beside its key. It also returns `created_by` and `updated_by` when the record has them. Each value is the lowercase hex node key of a writer. The node omits a key when the record has no value for it. It does not send null. A record written before the values existed omits both keys, and so does a node on an older build at this API version. `created_by` is set only when the write creates the record. A replace keeps the previous `created_by`, including when that value is absent. `updated_by` is the writer of this revision. A write that names `created_by` or `updated_by`, on the write item or inside `record`, is refused.

## Files

A file is a path in and a path out. No file bytes pass through the app API.

```
{ "schema": "notes/Note", "op": "create", "key": { "hash": "n5" }, "record": { … },
  "file": { "path": "/Users/me/Pictures/whiteboard.jpg", "name": "whiteboard.jpg", "media_type": "image/jpeg" } }
```

- A `create` or a `replace` can carry a `file` with the path of a file the caller can read. `name` and `media_type` are optional.
- The same shape accepts `inline_file` for a second, independent attachment of at most 64 KiB. The node reads those bytes into the record; they do not travel as a relay blob.
- LastDB keeps a reference to the external file where it is and makes no local copy. The bytes go up at cloud upload.
- `lastdb mutate` names that file by path and does not copy it. The file must stay where it is. On a replace, `"file": null` clears the record's file. A request with no `file` key sends no file. `inline_file` follows the same Absent / Clear / Link rules.
- A path inside the LastDB home is refused, through any symlink. That covers the
  key file and every database in the home. Every file that cannot be linked gets
  the same answer.
- A record file holds at most 33,554,403 bytes (32 MiB less 29 bytes of sealing).
  A larger file is refused with a 400 that states the file's size and the limit.
  The limit is the largest value a snapshot and a receiving device can hold.
- A `replace` that omits `file` keeps the record's file. A `replace` whose `file` is JSON null clears it. The node frees the bytes when no record names them. A `create` names a file by path or omits `file`. A `delete` carries no `file` and no `inline_file`.
- Every record in a read reply has `file`: null, or `name`, `media_type`, `size` and `local`, and `inline_file`: null, or `name`, `media_type`, `size` and `sha256`.
- In a read reply, `file: null` means the record has no file. That is the reply. On a `replace`, sending `file: null` is the request that clears the file. The same holds for `inline_file`.
- `local` is the path on this device when this device holds the file as a reference and a regular file of the recorded size is still there. It is null when that original is gone or has another size, and when the file is not on this device.
- A read item with `"file": true` also gets `path`. For a reference, `path` is that same local path. When the original is gone or has another size, that read item answers `not_found`.
- For a file LastDB holds as its own bytes, `local` is null until a copy sits in a folder this read may use. On the app socket that folder is `<data>/files` when the grant names `data`. The node creates `files` as mode 0700 if it is missing, and the file name is the content hash. `path` is null when the grant has no `data`. On the owner socket `path` is null unless the read names `file_dir`.
- `file_dir` is an absolute path of a directory that already exists, is owned by the calling user, and is not group or world writable. The node does not create the directory and does not change its mode. It writes the plain bytes to `<file_dir>/<content hash>` and returns that path. The file is mode 0600. The node writes a temporary name in that folder and renames it into place, and it does not follow a symlink at the destination. A regular file of that name and size is reused. The reply sets `local` to the same path. `file_dir` requires `"file": true`. On the app socket `file_dir` is `invalid_request`: the app's folder is fixed by its grant. A missing directory, a symlink, a directory owned by someone else, or a directory that is group or world writable is `invalid_request`.
- A reference to a file that already lives on this device is not copied into `file_dir` or into the app data folder. `path` stays that original path. When the original is gone or has another size, a read with `"file": true` is `not_found`.
- A read that does not set `file` to true does not write. It reports `local` only when the file is already there.
- The reply has no `cloud` field. The node has no local record of whether this exact file version is in the cloud.


## Extensions

Read and write are the core. Anything more is an extension that an app asks for
by name, so a new feature does not raise a version.

- An extension has a lowercase name (words joined by `-`) and no version beside it.
- It is served at `POST /v1/x/<name>` with a JSON body. `alternate-keys` is
  served at `PUT` and `GET` instead.
- It uses the same error shape as the core and the same optional `database` field.
- Adding an extension changes no version number. `scripts/lints/api_surface.py`
  lists extensions by name in `lastdb_node/api-surface.json` and refuses the
  removal of one.
- A node lists the extensions it has in `extensions` on `GET /api/version`.
  An installer reads that list.
- An extension is frozen once an app in the registry names it. A change that
  would break those apps is a new name beside the old one.

### changes

LastDB keeps one numbered list of changed record keys for each database. An app
that keeps something derived from records remembers the last number it handled
and asks for everything newer.

```
POST /v1/x/changes
{ "after": 1200, "limit": 500, "schemas": ["brain/Design"] }

200
{ "id": "9f3c…", "head": 1234, "through": 1210, "gap": false,
  "changes": [ { "seq": 1201, "schema": "brain/Design",
                 "key": { "hash": "design-x", "range": null }, "deleted": false } ] }
```

- `after` is the last number the app handled. Omit it and the read starts at 0. The node keeps the newest 250000 entries. When the head is past that window, `after` 0 makes `gap` true and the reply has no entries.
- `limit` is at most 500. Zero reads `head` only.
- `schemas` is optional. Without it the read returns every schema.
- An entry holds no record values. The app reads the changed records through `/v1/read`.
- The app saves `through` as its new position. When `id` differs from the one it
  saved, or `gap` is true, it rebuilds from key pages.
- The owner uses the same `POST /v1/x/changes` call.
- `POST /v1/x/changes` serves every database of the node, whatever its key may do there: each store keeps its own numbered list, and an entry this node applied from another node's log is in it like one it wrote. On a device that may only propose, a change is in the list once the publisher's entry arrived. An unknown identifier is `not_found` with the message `database is not registered on this node`. Omit `database` to use the personal database.

### alternate-keys

An app declares alternate keys of a schema on this device, computed from the
records' fields. The declaration is not part of the schema: LastDB keeps the
entries in a local sidecar of the store (`data/local/alt-keys/`, see
[the home format](home-format.md#device-only-derived-data-datalocal)). The
sidecar is never uploaded and never restored. LastDB builds it from the records
and keeps it current from the store's own change list, so a write sends no
alternate values for these keys. Each device declares its keys again; a restore
or a new device builds them from the records.

```
PUT /v1/x/alternate-keys
{ "schema": "notes/Note",
  "keys": {
    "by_author": { "hash": { "field": "author" },
                   "range": [ { "field": "created_at", "order": "newest_first" },
                              { "primary_range": true } ] },
    "inbox":     { "hash": { "literal": "inbox" },
                   "range": [ { "field": "received_at" } ], "missing": "omit" } } }

200
{ "schema": "notes/Note",
  "keys": [ { "name": "by_author", "definition": { … }, "state": "building", "entries": 0, "missing": 0 },
            { "name": "inbox", "definition": { … }, "state": "ready", "entries": 412, "missing": 0 } ] }

GET /v1/x/alternate-keys?schema=notes/Note&database=work
```

- `PUT` replaces the schema's whole key set. Sending the same set again changes
  nothing. A new or changed key starts `building`. A key left out is removed,
  and its entries are deleted.
- `GET` returns the same reply: each key's definition, its state, the records
  with an entry, and the records left out as missing.
- The hash is a `literal` or a `field`. The range is a list of parts joined by
  `#`. A part is a `field`, a `field` with `"order": "newest_first"`, or
  `"primary_range": true` (the record's own primary range, for a schema with a
  `hash_range` key). A key with no range parts has no range. A range part
  whose text contains `#` has no text, so the joined parts of two records
  never collide and a prefix never matches inside a part.
- The text of a field is a nonempty string as written, a number in its JSON
  form, or `true` or `false`. Null, an empty string, an array, an object, and
  text with a NUL have no text.
- `newest_first` reads the field as a time: an RFC 3339 date-time with an
  offset, or an integer of milliseconds since 1970-01-01T00:00:00Z. Its text
  is 22 decimal digits, `10^22 - 1 - (nanoseconds since 1970 + 10^21)`, zero
  padded, so a later time sorts first. Any other value has no text.
- A record that has no text for a part gets no entry. It is counted in
  `missing`, unless the key says `"missing": "omit"`. A hash or a range longer
  than 1024 bytes also has no text.
- A schema declares at most 16 keys and a range at most 8 parts. A key name
  follows the field name rules and is not `primary`.
- A read through the key is a `/v1/read` with `via`, as for a schema's own
  alternate key, and `keys_only` still returns primary keys. The read first
  waits, for at most 2 seconds, until the sidecar holds every write that the
  read can see; past that it is refused with `invalid_request` and the message
  `alternate key catching up`. A read through a key that is still building is
  refused with `alternate key building`. Each entry is checked against its
  record in the read's view: the key value is computed again, and an entry
  that does not match is left out. A page whose examined entries were all left
  out comes back empty with `has_more` and a cursor past them; read on with
  that cursor.
- The sidecar can be newer than the read's view. When a record's value in the
  view lies inside the requested range but its entry has moved to another
  value, LastDB reads the page again in a new view, up to 3 times, then
  refuses it with `alternate key catching up`. A count works the same way.
  Every record in one reply comes from one view. A record that is deleted, or
  moves out of the requested range, while the read runs can be left out.
- A key name that the schema also declares is read from this declaration.
  Writes still keep the schema's own entries for that name, through
  `alternates` in each write.
- On the app socket the call takes the `databases` extension. `PUT` also takes
  the app's write grant for the schema, and `GET` its read grant, as `/v1/read`
  does. The schema name must be exact. The owner socket is not limited.
- `database` selects any database of the node. The keys are derived from the
  store this device holds, so a device declares and reads them the same way
  for a database it may write directly and for one it may only read.

### databases

An app lists and creates named databases, places a schema in one, and uses a
whole-database share. The owner routes stay where they are. This call runs
the same handlers.

```
POST /v1/x/databases
{ "action": "create", "name": "notes", "sharingMode": "whole_database" }

200
{ "ok": true, "user_hash": "…", "database": { "id": "…", "name": "notes",
  "kind": "shareable", "access": "owner", "state": "ready",
  "sharingMode": "whole_database" } }
```

| `action` | Owner route | Other fields | Success |
|---|---|---|---|
| `list` | `GET /api/databases` | none | 200 `{ok, user_hash, databases}` |
| `create` | `POST /api/databases` | `name`, `kind`, `sharingMode`, `databaseId` | 200 `{ok, user_hash, database}` |
| `accept` | `POST /api/databases/accept` | `link`, `name` | 200 `{ok, user_hash, database}` |
| `schemas` | `GET /api/databases/{id}/schemas` | `database`, `include_full`, `include_definition_ids` | 200 schema list |
| `declare_schema` | `POST /api/databases/{id}/apps/declare-schema` | `database`, `schema`, `intent`, `retention`, `app_id` | 200 declare envelope |
| `grant` | none: a signed `grant` entry | `database`, `grantee`, `role`, `until_ms`, `period_ms`, `renew_until_ms` | 200 `{ok, user_hash, databaseId, entryHash, writerSeq, role, until_ms, period_ms, renew_until_ms?}` |
| `remove_member` | none: a signed `grant` entry with renew-until now | `database`, `grantee` | 200, as `grant` |
| `grants` | none: the folded signed grants | `database` | 200 `{ok, user_hash, databaseId, members: [{nodeKey, role, until_ms, period_ms, renew_until_ms?}], any?, any_until_ms?, any_period_ms?, any_renew_until_ms?, entryHash?, writerSeq?}` |
| `heads` | none: the held publisher stream tips | `database` | 200 `{ok, user_hash, databaseId, heads: [{deviceId, writerSeq, entryHash}]}` |
| `relays` | none: the latest signed relays entry | `database` | 200 `{ok, user_hash, databaseId, urls}` |
| `bootstrap_relay` | none: the first signed relay URL | `database` | 200 `{ok, user_hash, databaseId, url}` |
| `share_link` | `POST /api/databases/{id}/share/link` | `database` | 200 `{ok, user_hash, databaseId, link}` |
| `submit` | `POST /api/databases/{id}/submissions` | `database`, `mutation`, `idempotency_key` | 202 `{ok, status, mutation_id, submission_sequence}` |
| `change` | `POST /api/databases/{id}/change` | `database`, `mutation`, `idempotency_key` | 200 `{ok, status: "applied", mutation_id}` or 202 `{ok, status: "pending", mutation_id, submission_sequence}` |
| `write_status` | `POST /api/databases/{id}/write/status` | `database`, `mutation_id` | 200 `{ok, mutation_id, status}` |
| `submission_status` | `POST /api/databases/{id}/submissions/status` | `database`, `mutationId` | 200 `{ok, mutation_id, status}` |

- `database` is the id or the name. Omit it, or send JSON null, and the call uses the personal database. A bad value is `invalid_request` and the message is `invalid database identifier`. `list`, `create`, and `accept` reject the field as `unknown field database`.
- `accept` takes open material: required `link` and optional `name`. It registers a received `signed_log` database. A malformed token is `invalid link`. Sealed ExeMem invitations are not accepted.
- `share_link` mints local open material. It sends an empty body to `POST /api/databases/{id}/share/link`. The reply field `link` is one opaque token: `lastdb-read-v1.` plus base64url of canonical JSON. It is not a URL, so the content key does not land in a query string, a browser history, or a proxy log. The token carries the environment, the publisher account scope, the database id, the publisher key, and the content key from saved local credentials and the home identity. It does not call ExeMem (`blob/bytes` or share members). It carries no member identity and it is not sealed to a recipient. People may wrap the token as a hand-off consent code. Membership is only the signed grant chain (`grant` / `grants`). A credentials failure uses the three answers in Errors.
- `kind` is `shareable`, the one kind a create makes. Omit it. The local-only kind (`personal`) is removed: a create that names it is `invalid database access policy`. `sharingMode` is `whole_database` for a shareable shared database. A filtered or app catalog `spec` on create is refused.
- A present `Idempotency-Key` header on `create` is forwarded. On a `whole_database` create it is a retry key: 1 to 128 visible ASCII bytes (a 64-hex value is still accepted, as a key). The node derives the database key from its node seed and the key, so the database id is not the key; read it from the reply. It also derives the birth salt and authors the birth at a fixed time, so a retry returns the same database and every device of the owner signs the same birth. A key on any other create, or a key out of shape, is `invalid_request`. An absent header makes a database with a random key.
- `databaseId` on a `whole_database` create joins a database that another device of this owner created. It is a 64-character lowercase hex id and takes no `Idempotency-Key`. This device holds no birth material: the birth comes from the relay. Until it arrives, a `/v1/write` or a `declare_schema` on that database answers 503 with code `birth_pending` and a `Retry-After` header.
- `include_full` and `include_definition_ids` are booleans. `true` is sent as that query flag. `false` and JSON null are omitted. Another type is `invalid_request`.
- `declare_schema` is allowed by the `databases` extension. An app that declared the extension may place a schema. The read list and the write list are not consulted for `declare_schema`. Those lists govern `/v1/read` and `/v1/write`.
- On the app socket `declare_schema` takes an optional `app_id`. A present string is passed to the owner handler as that `app_id`. Omit the field, or send JSON null, and `app_id` is the calling app's id. A value that is not a string is `app_id must be a string`. The owner handler requires that name to be `{app_id}/{local}`, or a local name with no slash, which it prefixes with the app id. An app places a schema in another namespace by setting `app_id` to that namespace. Without that field, the owner handler refuses the name: `invalid_request` and the message is `schema.name namespace must match request.app_id`. A missing or empty name is the owner handler's refusal. On the owner socket `app_id` is required. A missing or empty value is `app_id is required`.
- `intent` is `catalog_sync`. Omit it for that value. `retention` sits beside `schema`, not inside it. It has `ttl_days` or `ttl_seconds`, and optional `confirm_expire_existing`.
- `grant`, `grants`, `heads`, `relays`, and `bootstrap_relay` are answered on this node from the signed log. `grantee` is a 64-character lowercase hex node key, or `any` (public read, which only `read` can give). `role` is `read`, `submit`, or `write`. Every grant has a grant end, `until_ms`, in milliseconds since the epoch (exclusive): in the future and at most one grant period (`period_ms`, default 24 hours) ahead, and one period after signing when omitted. `period_ms` is a default of this call and not a field of the signed grant, which carries its end only. The reply to `grant` and `remove_member`, and each member of `grants`, name a grant's fields as the request and the signed entry do: `until_ms`, `period_ms` (the time from signing to the end), `renew_until_ms`. `renew_until_ms` (renew-until, in the future) asks owner devices to renew the grant: in each sync turn, an owner device renews a grant whose newest grant ends within half a period while renew-until is ahead, copying its role and renew-until. A role change is a new grant, so a weaker role applies from the next period. `remove_member` writes a grant that copies the grantee's newest grant with renew-until now: renewal stops, and access ends at the current grant end. The relay checks only `until_ms`. `grant` authors a publisher-signed `grant` entry with this node's key and device, accepts it locally, appends it to the signed log, and wakes sync. `entryHash` and `writerSeq` name that entry, and `until_ms`, `period_ms` and `renew_until_ms` describe it. Grants only add: a grantee holds the strongest role among its grants still in force, and a grant ends only when its `until_ms` passes. There is no revoke, and a weaker grant does not narrow a stronger one. Only the database's publisher can call `grant`: a database this node did not create with a birth entry is 409 `conflict` (or 404 when not registered).
- `grants` lists each member with its strongest role in force now, and `until_ms`, the latest end among its grants of that role or stronger; `any_until_ms` is the latest end of public read. A key whose grants have all ended, and a key that was never granted, are absent. `any` is `read` while public read is in force. `heads` and `relays` read the publisher-signed tips and the latest signed relays entry. `bootstrap_relay` returns the first signed relay URL and is 404 when no relays entry is held. It does not store the URL. This node syncs with `LASTDB_RELAY_URL` when that is set, and otherwise with the Exemem API in its saved cloud credentials, which serves `/relay/v1`.
- `mutation` is the owner submission document. Its tag is `type` with the value `mutation`. `idempotency_key` becomes the `Idempotency-Key` header. It is a non-nil lowercase UUID.
- `submit` answers 202 `{ok, status: "submitted", mutation_id, submission_sequence}`. It signs the proposal as a `proposal` entry on this node's member stream and puts it in the replica's spool, which sync sends. `submission_sequence` is that entry's writer sequence. It does not write a record. `key_value` carries `hash`, and `range` for a hash-range schema. An `expected` revision is the revision this node shows for the record. The node signs it as the stamp of the write that won that record on its replica, and the publisher checks it against the stamp its own store keeps, so it matches across nodes even though each node keeps its own record revision. With a `write` grant the publisher accepts a create, replace, or delete of any record whose `expected` state holds; with a `submit` grant it accepts a create, and a replace or delete only when the proposer created the record (the record's `created_by` is the proposer). A proposal the publisher declines (for example when `expected` no longer holds or `submit` cannot touch another writer's record) is cited in a publisher `heads` entry and ends `not_accepted`. Before it signs a proposal, this node runs that same rule on it, from what its own replica holds (its role now, the record's `created_by`, the record's state). A change the publisher would not accept is refused at once: nothing is signed, nothing is sent, and `submission_status` answers `unknown` for the id. With a `submit` grant, a replace or delete of a record another node created is 403 `not_record_creator`. A change whose `expected` state the replica's record does not have (a create of a record that exists, a replace or delete at a revision the record is not at, or of a record that is gone) is 409 `expected_state_mismatch`; read the record again and make a new change. Do not retry either as it is. The check is a prediction: a change that passes is sent, and it can still end `not_accepted` when the record changes before the publisher decides. The caller's folded role must be `submit` or `write`: another role is 403 `permission_denied` with the message `this member cannot submit this shared mutation`, and do not retry. A mutation or schema definition that does not parse is 400. An `idempotency_key` already used for another mutation is 409 `conflict`. An entry the node cannot confirm is 503 `busy` with the message `shared mutation was not confirmed` and `Retry-After`. `submission_status` answers `{ok, mutation_id, status}` from the replica's rows: `submitted` while undecided, `published` once the publisher incorporated it, `not_accepted` once the publisher declined it (both are final), and `unknown` for an id this node never submitted.
- An app that did not declare `databases` is `permission_denied`. The message is `the app {id} did not declare the extension databases`. The node checks this before it reads the body. An unknown `action` is `invalid_request` and the message is `unknown action {action}`. An unknown field is `unknown field {name}`. A missing or empty required string is `{name} is required`. A value of another type is `{name} must be a string`, or `must be an object`, or `must be a boolean`.
- A success reply is the owner route's JSON, including the status. A refusal uses the app API error object. Status 402 becomes 403 `permission_denied` and keeps the payment message. A share error uses its `message`, or else its `reason`, or else a sentence: `no_cloud_account` is 409 `no_cloud_account` and the message is `this node has no cloud account`; `database_enrolling` is 503 `enrolling` and the message is `the database is still enrolling with the cloud; retry`. A refusal whose `error` is not one of those codes has the message `{code}: {field}`.
- `grant`, `grants`, `heads`, `relays`, and `bootstrap_relay` ask the node for this database's cloud state before they author or read signed log. `share_link` needs saved local cloud credentials for environment and account scope, and does not call ExeMem. No cloud account is final: the code is `no_cloud_account`, do not retry. Still enrolling is the code `enrolling`: it means the node already waited up to 30 seconds: retry after the `Retry-After` header. Enrolled and unconfirmed is `busy`: the signed entry or saved credentials could not be confirmed: the node is connected, and waiting does not enroll the database. An unpaid account is the existing payment answer, not still enrolling.
- Every row of `list`, and the `database` object of `create` and `accept`, says the same things about any database of this node. `default` is true for the one database a call reaches when it names none. `may` is what the node's key may do there now: `{ "read", "write", "propose", "attach_files", "grant", "snapshot", "cleanup" }`, each true or false. Each is one answer of the admission function the relays also run (`mutation_log::admit`), from the birth and the grants the store of the database holds. The key that signed the birth holds all of them. A key with a `submit` grant holds `read` and `propose`; one with `write` also holds `attach_files`. `role` is the role the grants give this node's key, when they give one. A database whose store is not open yet has no `may`. The row fields `kind`, `access` and `selfAccess` say less and go in the next API version: read `default`, `may` and `role`.
- `grant`, `remove_member`, `share_link`, a schema declaration and `POST /api/backup/snapshot` are served on any database where `may` allows them, the default one included, and are refused with 403 where it does not. The messages name the key: `this node's key may not sign that entry in this database` (grant, remove_member), `this node's key may not share this database` (share_link), `this node's key may not change the schemas of this database` (a schema declaration, seed or drop), `this node's key may not publish a snapshot or sweep the relay storage of this database`. `grants`, `heads`, `relays` and `bootstrap_relay` read the signed chain of any database of the node.
- `share_link` has one more refusal, about data and not about permission: 409 `this database's content key cannot be given to another node yet`. A link carries the key that seals the content of the database. The content of the default database is sealed with keys that come from the node seed alone, and such a key is not given to another node. A database made with `sharingMode: whole_database` has a content key of its own, which a link can carry.
- A received database in `list` includes `selfAccess` when this node holds its signed log and the folded grants give this node's key a role: `{ "role": "read" | "submit" | "write" }`. The database owner reports `write`. A public `any` grant gives `read`. A key whose grants have all ended has no role, and the row omits `selfAccess` unless public `any: read` is in force. The list reads it from the in-memory signed log. It does not call the cloud and it does not open a database store. The row field `access` stays `reader`. The row field `state` is `ready` when this node holds the signed birth for that database (materialize runs on pull), and `restoring` otherwise.
- A received database in `list`, and the `database` object from `accept`, includes `publish`. An owned database omits it. `pending` is how many of this node's signed entries the relay has not yet acknowledged: the signed log entries past the upload cursor. It is null until a path in this process reads the log and records the count, including after a restart. It is 0 when the registration is not a signed log. A number is the count last recorded. The list does not open a store to read it. `lastAttempt` is null until this process tries to upload that log, and null again after a restart. It is `{at, outcome, status}`. `at` is RFC 3339 UTC with second precision. `outcome` is `confirmed`, `refused`, or `unconfirmed`. `status` is the HTTP status when the relay answered, or a string when the turn stopped before that answer (for example `no_credentials`), or null when the attempt failed before a status. `confirmed` means the relay accepted the append batch. `refused` is HTTP 401 or HTTP 403. Any other unconfirmed append stays past the upload cursor and is retried.
- Record reads and writes in a named database stay on `/v1/read` and `/v1/write` under the app's schema grants. This extension adds none.
- The call does not serve backup, cloud, status, registration, members, or spec binding.
- The app socket does not serve `POST /api/databases/{id}/apps/declare-schema`. An app places a schema with `declare_schema`.

## Errors

A refusal is an HTTP status with one body shape:

```
{ "error": { "code": "invalid_request", "message": "…" } }
```

A refusal that concerns one mutation also sends `index`, the zero-based position in the list. A write whose condition failed also sends `reason` (`exists`, `absent`, or `revision`):

```
{ "error": { "code": "conflict", "message": "mutation 1: the record is at another revision", "index": 1, "reason": "revision" } }
```

| Status | Code |
|---|---|
| 400 | `invalid_request` |
| 403 | `permission_denied`, or `not_record_creator` when this node refuses a `submit` member's change to a record another node created |
| 404 | `not_found` |
| 409 | `conflict`, or `no_cloud_account` on a share or grant call with no cloud account, or `expected_state_mismatch` when this node refuses a proposal whose expected record state its replica does not have |
| 413 | `too_large` |
| 503 | `busy`, or `enrolling` on a share or grant call for a database that is still enrolling |
| 500, 507 | `internal` |

The code is for the program. The message is for people and can change.

A cloud share call has three answers. The node owns the wait. An app does not guess which failure it saw.

- No cloud account. The owner status is 409, the owner code is `no_cloud_account`, and the message is `this node has no cloud account`. There is no `Retry-After` header. The app API status is 409 and the code is `no_cloud_account`, with that message. Do not retry. The code is its own value so that an app does not read it as `conflict`, which on a grant call is a request that contradicts the signed chain.
- Still enrolling. The node has a cloud account and this database's cloud log is not confirmed. The call waits up to 30 seconds. If enrollment finishes, the call continues. If it does not, the owner status is 503, the owner code is `database_enrolling`, and the message is `the database is still enrolling with the cloud; retry`. The reply carries `Retry-After`. The app API status is 503 and the code is `enrolling`, with that message and that header. Retry after the delay. The code is its own value so that an app does not read it as `busy`.
- Enrolled, and the service answer could not be confirmed. A grant call has no owner route: its answer is 503 `busy` with the message `signed grant was not confirmed`, when the signed entry did not reach local acceptance and the signed log. For `share_link`, saved credentials that could not be read or verified use the owner code `share_configuration_unconfirmed` (app API `busy`). That is not proof of a missing account, so the call may be retried. It is not a missing account and it is not a database that is still enrolling.

An unpaid cloud account stays HTTP 402. The owner code is `payment_required`. The app API turns 402 into 403 `permission_denied` and keeps the payment message. The node does not call that still enrolling.

## Access declaration

An app published to the registry states the LastDB access it asks for. The
developer writes it in the manifest:

```
"access": { "read": ["notes/Note", "notes/Tag"], "write": ["notes/Note"], "extensions": ["changes"] }
```

An app that works on schemas it cannot name in advance writes `"*"` in place of
the list, for `read`, for `write`, or for both:

```
"access": { "read": "*", "write": ["notes/Note"], "extensions": ["changes"] }
```

`lastdb app publish` looks each named schema up on the running node and replaces
the name with a pair: the name and the definition ID of the version the node holds.
That is the version the developer built against. `"*"` stays `"*"`. The result
goes into the listing, under the publisher signature:

```
"access": { "read": { "notes/Note": "9f2c…", "notes/Tag": "41ab…" },
            "write": { "notes/Note": "9f2c…" },
            "extensions": ["changes"] }
```

```
"access": { "read": "*", "write": { "notes/Note": "9f2c…" }, "extensions": ["changes"] }
```

- Access is per schema, not per field. A read returns the whole record.
- `read` and `write` are independent. A schema on `write` alone cannot be read.
  `"*"` on one side does not grant the other side.
- An extension is a plain name with no version. `"*"` is not an extension value.
- `"*"` in `read` or `write` is allowed at every app API version. Publish copies
  it into the listing as `"*"`.
- Declaring is the permission. Nobody approves the declaration: install does
  not show it for consent, and a listing that changes it does not ask the
  owner again. The owner still approves the install steps.
- Install refuses a listing that names an extension this build does not have.
- An app that is not published declares nothing.

Install places each schema named in `read` or `write` at the signed definition
from the app's own `lastdb-app.json` at the signed commit. The installer
verifies the manifest entry against the signed definition id and fails closed
on a missing or mismatched definition. `"*"` places nothing by itself. Names
on the other side are placed as usual. When either side is `"*"`, install also
places every schema in the manifest `schemas` array that no side names. The
listing signs that commit, so the entry is the publisher's statement. The
installer prints `placed schema <name> from the app's manifest`. When neither
side is `"*"`, a manifest schema that no side names is not placed.

The installer reads the node's schemas once. A name already at the definition
being placed stays, and its retention stays. For a name in the access block,
only the matching manifest entry is used, and it keeps its retention. A
schema the access block does not name is not placed, unless a side is `"*"`
and the manifest lists it. A listing with no access block installs as before.
If the manifest does not supply the signed definition, install fails and the
previous version stays active.

A manifest schema placed because a side is `"*"` has no signed definition id
in the access block. The node already holding that name at the manifest's
definition id is left as it is. The node holding a different definition is
posted that manifest declaration, which is what install already does for a
named schema once the manifest entry is the definition. The node accepts a
compatible change: new fields, a field marked or unmarked as an alternate key
or as sorted, a named alternate key removed, and named alternate keys added to
a schema that had none. It refuses a declaration that changes or removes an
existing field, changes the key or a named alternate key, or adds a named
alternate key beside existing ones. That refusal fails the install, and the
previous version stays active.

The declaration is recorded with the install. The installer registers it when
that version is activated, and again when a failed activation or a rollback
restores the previous version. A person who runs `lastdb app install <app>` or
`lastdb app upgrade <app>` also registers when that version is already active,
so a lost grant can be restored. The registry poll does not. The poll is
`lastdb app upgrade --all` with `LASTDB_APP_REGISTRY_POLL=1`, and an app that
is already at the listed release is left as it is. The launcher does not
register. The app socket serves the app under the grant the node holds.

## Listing version

A registry listing is filed under the app API version. The app API is version 1.

`APP_API_VERSION` and `MIN_SUPPORTED_APP_API_VERSION` live in
`lastdb_node/src/version.rs`. They change only when `/v1/read`, `/v1/write`, or
the extension mechanism changes in a way that breaks an installed app. Adding
an extension does not change them. An owner-side change does not change them.

The listing's signed `api_version` member, the list member `api_version`, and
the list path `<channel>/api/<n>.json` keep those names. The value is the app
API version. `lastdb app publish` sends the running node's `app_api_version`.
A node reads the lists from `min_supported_app_api_version` through
`app_api_version` and merges them. Today that range is the single list
`api/1.json`.

`GET /api/version` reports `app_api_version` and `min_supported_app_api_version`
beside `api_version` and `min_supported_api_version`. Those two existing members
stay the socket version, for the CLI and the SDK.

Listings already filed under a socket number stay unread by this build until
the app is republished under app API version 1.

When an app manifest declares `"audience": "private"`, the registry writes its
signed list under `/v1/lists/private/<32-hex>` instead of the public list.
`lastdb app publish` reads the owner metadata, saves the private prefix in a
mode-0600 `private-lists.json` file under the managed apps root, and reports the
non-secret locator `private:<env>:<account>` in its reply. `lastdb app install <app>`
and `lastdb app list <app>` check saved private locators when `<app>` is not on
the public list, and install receipts store `private:<env>:<account>` rather
than the raw private URL. `lastdb app show <app>` reads `GET /v1/apps/<app>` for
the owner, refreshes the saved locator, and displays the list URL (or omits the
raw URL with `--save`).

## The app socket

A node serves two sockets in its data directory.

| Socket | File | Serves |
|---|---|---|
| Owner socket | `folddb.sock` | The app API, plus databases, sharing, status, request counts, the schema catalog, backup, and admin |
| App socket | `apps.sock` | Only `/v1/read`, `/v1/write` and `/v1/x/<name>`, to a registered app |

- The owner registers one app: `POST /api/apps/register` on the owner socket
  with `{ "app": "notes", "access": { "read": [...], "write": [...], "extensions": [...] }, "data": "<apps root>/notes/data" }`.
  `read` and `write` are each a list of schema names or `"*"`. `data` is
  optional. When present it is the absolute path of that app's data
  directory, a real directory and not a symlink, and outside the LastDB home.
  The reply holds `app`, set to the same app id the request sent. The node
  does not substitute a different id. The reply does not hold
  `expires_in_seconds`. The node keeps one grant per app id: the `read` and
  `write` grants, the `extensions` list, and the data folder when `data` was
  sent. The same app registered again replaces that grant when the read side,
  the write side, the extensions, or the data folder differ. A side is the same
  when both are the same set of schema names, or both are `"*"`. The same grant
  answers success and does not rewrite the file. A grant has no lifetime.
- The owner drops one app's grant with `POST /api/apps/unregister` on the owner
  socket and `{ "app": "<id>" }`. The route is `unregister` because it undoes
  `register` and nothing else. The node does not delete the app's files, its
  schemas, or its records. No stored grant answers success and does not rewrite
  the file. The reply is the owner envelope (`ok`, `user_hash`) plus `app`, the
  id the request sent, and `removed` (`true` when a grant was dropped, `false`
  when the node held none). A caller that is not the owner gets 403 `the owner
  unregisters an app`. An invalid app id gets 400 `invalid app id`. A body the
  node cannot parse gets 400 `invalid app unregister request: ...`. A body over
  256 KiB gets 413 `app unregister request is too large`. A store failure is
  the same 500 as register, `could not store the app grant`, which the owner
  socket answers as `Internal Server Error`.
- The grants are one file, `app-grants.json`, in the data directory beside the
  sockets. The file is mode 0600. The node writes a temporary file and renames
  it into place when a grant changes, and loads the file at start. A missing
  or unreadable file means no grants, and that is not an error. The file is
  not a database file. Backup and cloud sync do not copy it. It holds
  `{ "version": 1, "apps": { "<app id>": { "read": [...], "write": "*", "extensions": [...], "data": "<path>" } } }`.
  `read` and `write` are a list of names or the string `"*"`. The file version
  stays 1. An older node deserializes those fields as name lists, so `"*"`
  fails the file instead of looking like an empty list. A higher version would
  make that node reject every file, including grants that only name schemas.
  `data` is omitted when the grant has no data folder. The node keeps at most
  256 apps. Each name list holds at most 256 names. A schema name is at most
  128 bytes and an extension name at most 40. The file is at most 1 MiB.
- A request on the app socket carries the app id in the header
  `X-LastDB-App`. An app id the node has no grant for is refused with
  `permission_denied` and the message `the app socket needs a registered app`.
  While the app is still installed, `lastdb app install <app>`, `lastdb app
  upgrade <app>`, or a rollback registers the grant again. The registry poll
  does not. `lastdb app remove <app>` drops the grant on purpose. An app id is
  a plain app name, checked with the same rule the launcher and the installer
  use.
- Any route other than the app API answers `not_found` on the app socket.
- A read names only a schema the app's `read` grant allows, a write only one
  its `write` grant allows, and an extension only one in its `extensions` list.
  `"*"` allows every schema on that side. Anything else is `permission_denied`.
  A read refusal is per item; a write refusal refuses the list.
- The name must be the exact name of a schema on the node. A loose spelling
  that the owner socket would resolve is `not_found` here. An undeclared name
  is still `permission_denied`. `"*"` does not add a schema directory. The app
  socket still serves only `/v1/read`, `/v1/write`, and `/v1/x/<name>`.
- The app socket has its own four workers and its own request budget. Load on
  it can delay only other requests on the app socket, never the owner socket.
- A request body on the app socket is at most 8 MiB. A larger one answers
  `too_large`.
- `changes` returns entries for schemas the `read` grant allows. Without a
  `schemas` filter, a named grant returns all of those names, and `"*"` returns
  entries for every schema. A `schemas` filter still limits the entries. An
  app whose read grant names nothing gets `permission_denied`.
- The owner socket also serves databases, sharing, status, request counts
  (`GET /api/ops`), the schema list and schema get,
  `POST /api/apps/declare-schema` (the installer), schema seed and drop,
  backup, and admin. It does not serve a separate record query, mutation,
  key list, file-byte upload, or `GET /api/changes`. Those calls are unknown
  paths. Record reads and writes use `/v1/read` and `/v1/write`. A receiver's
  proposal is `POST /api/databases/{id}/submissions`. That call is not a record write.
  One change to one record, applied or queued as the node decides, is
  `POST /api/databases/{id}/change` (see Sharing).
- The installer places one schema on the personal database with
  `POST /api/apps/declare-schema`. The same body placed in one database this
  node owns is `POST /api/databases/{id}/apps/declare-schema`. The app socket
  does not serve that path. An app places a schema with `declare_schema` on
  `POST /v1/x/databases`.

## A field marked as an alternate key

A schema marks a field, and a read names the field. There are no key names,
and an app sends no key value: LastDB computes each record's entry from the
record, on every write, on every device, in the transaction of the write.

In the field-object form of a manifest the mark is a property of the field. In
the stored form it is the field's entry in the map `field_keys`.

```
"fields": {
  "state":      { "type": "String", "alternate_key": { "order_by": [ "severity",
                    { "field": "updated_at", "order": "largest_first" }, "slug" ] } },
  "symptom":    { "type": "String", "alternate_key": true },
  "updated_at": { "type": "DateTime", "sorted": "largest_first" },
  "severity":   { "type": "Integer" },
  "slug":       { "type": "String" } }
```

- `"alternate_key": true` finds records by the field's value.
- `"alternate_key": { "order_by": [...] }` does the same and orders the records
  under one value by other fields, part by part, left to right. A part is a
  field name, or `{ "field": f, "order": "largest_first" }`. At most 8 parts.
- `"sorted": "ascending"` or `"largest_first"` lists every record in the
  field's order. A field is an alternate key or sorted, not both.
- Each part is ordered by its field's type: an Integer as a number, a DateTime
  by the instant, a Date by the day, a Boolean false before true, a String as
  text. Largest first is for Integer, Date, DateTime and Boolean. Records that
  tie on every part come in the order of their primary key.
- A mark names declared fields with a declared type. A Float or a Number field
  cannot be a key or an order part; the declaration is refused with that
  reason. A marked field cannot have the name of a key in
  `record_keys.alternates`. A schema has at most 16 keys, both kinds together.
- A record with no value for the marked field or for a part (absent, null or
  empty text) has no entry under that key. The write is not refused. A hash, or
  the parts together, over 1024 bytes also get no entry.
- The mark is not part of the schema's identity. `identity_hash` covers the
  name, the field names, `record_keys` and the file requirement.
  `definition_id` covers those and each field's type, description and version.
  Neither covers `field_keys`, so marking a field does not make a new schema
  definition. `GET /api/schemas?include_definition_ids=true` reports each
  schema's `field_keys` beside its `definition_id`; an install posts a schema
  again when its marks differ from the manifest's.
- The marks of an installed schema can change, whatever records it holds. A
  declaration may mark a field, change a mark (its `order_by`, or the
  direction of `sorted`), or remove one. LastDB fills an added or changed key
  from the records, in the background, and deletes the entries of a removed
  or changed one. Writes during a fill keep the entries of the records they
  touch correct.
- A read through a key that is being filled waits for the fill, for at most
  10 seconds, and is then refused with HTTP 400 `alternate key filling;
  LastDB is computing this key from the records, read again`. Read again:
  the read answers once the fill ends. Reads through other keys and by
  primary key do not wait. A read through a field whose mark was removed is
  refused as an undeclared key.
- `GET /api/schemas` and `GET /api/schema/<name>` report `key_states` for a
  schema with alternate keys: for each name a read gives in `via`,
  `{ "state": "ready" }`, or `{ "state": "filling", "records_done": 4096,
  "records_total": 120000 }` (`records_total` is absent until the records are
  counted). Nothing is pushed; an app that shows progress reads it again.
- Every device fills on its own: the declaration travels in the database's
  log, and a device fills when it applies it. A device restored from a
  snapshot has the entries the snapshot held, and finishes a fill the
  snapshot was taken in.

A read through a marked field:

```
{ "schema": "papercuts/Defect", "via": "symptom", "key": { "hash": "abc" } }
{ "schema": "papercuts/Defect", "via": "state", "range": { "hash": "open" } }
{ "schema": "papercuts/Defect", "via": "state", "range": { "hash": "open", "prefix": [2] } }
{ "schema": "papercuts/Defect", "via": "state",
  "range": { "hash": "open", "start": [2], "end": [10] } }
{ "schema": "papercuts/Defect", "via": "updated_at",
  "range": { "start": ["2026-11-30T00:00:00Z"] }, "limit": 20 }
```

- `hash` is the marked field's value, as text (`"7"`, `"true"`, a time in RFC
  3339). A sorted field takes no `hash`.
- `prefix`, `start` and `end` are lists of typed values, one for each
  `order_by` part from the left: a leading run of whole parts. A sorted field
  has one part, the field itself.
- `prefix` reads the records whose first parts equal the values. `start` is
  included and `end` is not, both in the key's own order (after a
  `largest_first` part, `start` is the larger value). Either may be left out.
- `key` names the hash alone; the parts go in `range`.
- `limit`, `cursor` and `keys_only` work as in every read. The reply holds
  primary keys and records; it does not show the stored entry.

## Place a schema in an owned database

`POST /api/apps/declare-schema` writes the schema into the personal database.
To place that same schema in a named database this node owns, send the same
body to the database path. The reply is the same object.

```
POST /api/databases/{id}/apps/declare-schema

{ "app_id": "social", "schema": { "name": "social/Comment", "schema_type": "Hash",
  "record_keys": { "primary": { "kind": "hash" }, "alternates": {} },
  "fields": ["id", "text"], "field_types": { "id": "String", "text": "String" },
  "field_descriptions": { "id": "comment id", "text": "comment text" },
  "field_versions": { "id": 1, "text": 1 } } }
```

`intent` defaults to `catalog_sync`. `retention`, when present, sits beside
`schema`, not inside it. A name that already contains a namespace is declared
under that namespace, and the namespace has to match `app_id`. A bare name is
declared under `app_id`.

```
200
{ "ok": true, "user_hash": "<owner>", "app_id": "social", "namespace": "social",
  "schema": "social/Comment", "schema_name": "social/Comment",
  "descriptive_name": "Comment", "canonical": "social/Comment",
  "identity_hash": "<hash>", "definition_id": "<portable id>",
  "resolution": "register", "bind_eligible": true }
```

`descriptive_name` is the local name when the request omits it. `resolution`
is `reuse` when that definition is already installed. `retention` is present
only when the request declared one and the retention step finished.

- `{id}` is the id or the name of a database this node owns. The personal
  database is one of those. The schema is stored in that database, and that
  database's accepted log records the schema with kind `schema`. A share
  publishes that entry when the schema namespace is one the database spec admits.
- A received database answers 404 and the body is `Not Found`. An id this node
  does not know answers 404 and the body is `database is not registered on this node`.
- A registered app that sends this path to the app socket gets `not_found`
  and the message `the app socket serves only the app API`.
- `POST /api/schemas/declare` and `POST /api/databases/{id}/schemas/declare`
  are not routes.

### Request counts

`GET /api/ops` on the owner socket returns the requests completed since the
node started. The app socket answers `not_found` for this route. The counts
are in memory. They start at zero when the node starts. Once a minute the
daemon also appends the change to the ops history (below); a backup does not
include either.

`lastdb ops` prints the same counts as aligned text, sorted by total time.
`--by-count` sorts by request count. `--json` prints the route's JSON on
stdout and nothing else.

One call row is one caller and one route. On the app socket the caller is
the app id from `X-LastDB-App`. On the owner socket the caller is `owner`,
and the row includes `X-LastDB-Client` when the request sent one. A served
route is its path. A database id in that path is `{database}` and a schema
name is `{schema}`. A path the node does not serve is kept as sent, cut at
64 bytes on a character boundary. The row holds the request count, total
time, slowest request, item count, and refused requests by error code. A
read counts the reads in the list, a write counts the mutations, and any
other request counts as one item.

The schema table counts `/v1/read` and `/v1/write` only, by caller, schema,
and read or write. Each schema named in the request receives that request's
whole time, once. The item count is the number of list entries for that schema.

The call table holds at most 256 rows. The next new key counts on caller
`{overflow}`, an empty client, and route `other`. The schema table holds at
most 256 rows. The next new key counts on caller `{overflow}`, an empty
client, schema `{overflow}`, and op `read`. One request contributes at most
8 schema names; further names in that request count on schema `{overflow}`
for that caller and that read or write. At most 32 distinct unknown paths
are kept. A further unknown path keeps its caller and uses route `other`.
A schema name longer than 128 bytes is omitted. The item still counts on
the call. `{overflow}` and `other` are ordinary keys, so a real caller,
schema, or path with that name shares the row.

`write_phases` splits the handler time of every committed `/v1/write`, from
either socket, into phases that follow one another. It holds `writes` (the
count) and `phases`, a list in this order with `total_ns` and `slowest_ns` for
each:

- `parse`: reading the JSON body.
- `prepare`: checks, schema names, the old record of a delete, field
  validation, and the wait for a shared database's write lock.
- `lock_wait`: the wait for the store's write gates.
- `read_and_stage`: under the gate, reading the old records, checking
  conditions, signing the spool entry, and staging the batch.
- `commit`: the commit log write and its ordered flush, until the commit that
  holds the batch completes.
- `after_commit`: work after the commit and before the reply, such as waking
  the sync loop or signing a shared database's entries.
- `handler`: the whole handler, the sum of the phases above.

Parts of a phase follow it in the list, named `<phase>.<part>`. They split
that phase and are not part of the sum. Time that no part names is the rest of
the phase.

- `read_and_stage.capture`: taking the read view of the write.
- `read_and_stage.old_records`: reading the old records and checking the
  conditions.
- `read_and_stage.stamps`: the local replay head, the author clocks, the
  field stamps, and the changes list entry. The trim of the oldest changes list
  entry is a delete without a read. Each store namespace's registry row is
  read until the store knows it is committed, not once per write.
- `read_and_stage.spool_entry`: encoding and signing the spool entry of a
  captured write. The spool is the cloud log: it exists only to send this
  device's signed stream to the cloud, and the node does not read it back. The
  mutation id is new by construction (a fresh id from the node, or for a schema
  change its author millisecond), so no stored id is read; the step checks the
  id format and repeats inside the batch only.
- `read_and_stage.stage`: staging the new records and their alternate
  entries.
- `commit.queue`: the space and queue checks, the mutation id check against
  the queued writes in memory, and joining the commit queue. It reads no
  stored id.
- `commit.turn_wait`: until the queue turn that commits the write holds both
  gates. Another commit, such as a spool confirmation of the sync loop, runs
  first here.
- `commit.spool_records`: preparing the cloud log records of the captured
  writes. It reads no stored id.
- `commit.log_flush`: the commit log append and its ordered flush.
- `commit.install`: publishing the spool head, the read view, and the
  metadata.
- `commit.deliver`: post-commit work of the writes in the same turn.
- `commit.wake`: from the end of the turn until the write runs again.

A request's time in the call table also holds the wait for a socket worker
and the reply. `slowest_ns` is the slowest value of that one phase. `lastdb
ops` prints the phases as a third table with the mean for each.

#### Ops history

The daemon keeps its own request history, so a window can span restarts and
upgrades. Once a minute, and once more when it stops, it appends one JSON
line to `<home>/ops-history/ops-<unix seconds>.jsonl`, where the number is the
time the file started. A line holds the requests completed since the line
before, not running totals:

- `ts` (unix seconds), `pid`, `start_ts` (the daemon's start), `uptime_secs`,
  `build`, and `interval_secs`, the time since the line before, or since the
  daemon started for its first line.
- `calls` and `schemas` in the shape of `GET /api/ops`, only the rows with a
  new request. A call row's `slowest_ns` is the slowest request in that
  interval.
- `write_phases` in the shape of `GET /api/ops`, with the slowest value of
  each phase in that interval, or null when no write committed.
- `commit_log`: `flushes` and `flush_micros` in the interval, and
  `memory_commits` and `memory_bytes` at the time of the line. Null when the
  store has no commit log. It is the commit log of the default database.
- `databases`: the same `commit_log` object for every open database, by id.

A file holds at most one UTC day and 4 MiB. When a file starts, the daemon
first removes each file whose data is older than 14 days, then the oldest
files until the folder holds at most 64 MiB with room for the new file. The
daemon holds one open file and no lines in memory. The files are diagnostic:
they are written without a flush to the drive, so a power cut or a crash can
lose the last minutes. They are not records and they are outside `data/`. A
snapshot names only the store's own files, so no backup, snapshot, or upload
includes them.

`lastdb ops --since <duration>` reads the history files of the node home
directly, so it works while the daemon is stopped. The duration is a count
and a unit: `s`, `m`, `h`, or `d`, for example `10m`, `24h`, or `7d`. It sums
the lines written in that window, across restarts, and prints the window it
covers (a line covers the minute before it), the call table with a mean
column (total over count), the schema table, the write phase table, and the
commit log. `slowest` is the slowest single request in the window's lines.
`--by-count` sorts as for `lastdb ops`. `--json` prints the sum: a `window`
object (`since_secs`, `from_ts`, `to_ts`, `lines`, `daemons`, `builds`,
`skipped_lines`, `skipped_files`), `calls` with `mean_ns`, `schemas`,
`write_phases`, and `commit_log` with `mean_flush_micros`,
`max_memory_commits`, and `max_memory_bytes`. `GET /api/ops` does not take a
window.

## Sharing

A receiver of a whole-database share signs one proposal on the owner socket.
The app socket serves the same document through the `databases` actions `submit`
and `change`.

```
POST /api/databases/{id}/submissions
Idempotency-Key: <uuid>

{ "type": "mutation", "schema": "social/Comment", "record": { … },
  "key_value": { "hash": "photo-7", "range": "<uuid>" }, "alternates": { },
  "mutation_type": "create", "expected": { "type": "absent" },
  "file": null }
```

- The body is one proposal document (`"type": "mutation"`). It is not a `/v1/write` item, and it carries no file and no inline file (`"file"` / `"inline_file"` null or omitted; any other value is `400`). The publisher's direct writes (`/v1/write`) may attach `file` and `inline_file`; proposals still refuse them. The database sets `created_by` from the earliest accepted write to the key and `updated_by` from the winning write's author (the proposer when the publisher incorporates a proposal).
- The proposal id is the `Idempotency-Key` header: one non-nil lowercase UUID. The body has no separate id field. Repeating the same id and the same body returns the same `submission_sequence`; repeating the same id with a different body is `409`.
- The route answers only for a received whole-database share. It never writes a record on this node. The replica's store signs a `data` entry with `stream = proposal` as the next entry of this member's device stream, citing the birth and the newest grant to this member, and puts it in the replica's spool; sync sends it.
- `202` means the local signed log accepted the proposal: `{ "ok": true, "status": "submitted", "mutation_id": "<uuid>", "submission_sequence": 1 }`, where `submission_sequence` is the entry's `writer_seq` on this device stream. The publisher still decides the proposal.
- An owned database, including the personal database, answers `404` with `this database has no received submissions`. An unknown id answers `404` with `database is not registered on this node`.
- A missing or invalid `Idempotency-Key` answers `400` with `a shared write requires a UUID Idempotency-Key`. A document or schema name that cannot be a proposal answers `400` with `invalid shared mutation or schema definition`.
- Authorization comes from the publisher-signed `grant` entries this node's replica holds: the member's role in force must be `submit` or `write`. A `read` key, a key whose grants have ended, or an ungranted key answers `403` with `this member cannot submit this shared mutation` and no `Retry-After`. Do not retry.
- Before the node signs the proposal it runs the publisher's record rule on it, from its own replica. A `submit` member's replace or delete of a record another node created answers `403` with the body `{"error": "not_record_creator", "message": "…"}`. A change whose `expected` state the replica's record does not have answers `409` with `{"error": "expected_state_mismatch", "message": "…"}`. Nothing is signed or sent, and the status call answers `unknown`. On the app socket these are the codes `not_record_creator` and `expected_state_mismatch` of the error object. A `202` still means only that the proposal is queued: the publisher decides it.
- When this node does not yet hold the database's birth or cannot confirm the local log write, the route answers `503` with `shared mutation was not confirmed` and `Retry-After`. Retry after the delay.
- `GET` on this path is not served. The one status call of a write that waits is `POST /api/databases/{id}/write/status` with `{ "mutation_id": "<uuid>" }`, for any database of the node. Its answer is `pending`, `published`, `not_accepted`, or `unknown`: `unknown` means this node signed no pending write under that id (a write the node applied itself does not wait). The older `POST /api/databases/{id}/submissions/status` with `{ "mutationId": "<uuid>" }` is the same call and says `submitted` for `pending`.
- `/v1/write` to a received database proposes too (see Write): it answers `pending` for a member that may propose. This route and `POST /api/databases/{id}/change` below take the same decision from the same function. The publisher's node decides each proposal once, in the order the member signed them. With a `write` grant it accepts a create, replace, or delete of any record. With a `submit` grant it accepts a create, and a replace or delete of a record that member created. `expected` must hold: `absent` needs no live record, and a `revision` must match the live record this node holds. The member's copy of the database changes once the publisher incorporates the proposal and this node pulls that entry.

### The change call

`POST /api/databases/{id}/change` changes one record and lets the node decide how, so an
app does not need to know whether it owns the database. On the app socket it is
the `databases` action `change`, with the same fields as `submit`.

```
POST /api/databases/{id}/change
Idempotency-Key: <non-nil lowercase uuid>

<the same proposal document as the submissions route>
```

- The body and the `Idempotency-Key` are the submissions route's. A file or inline file in the document is `400`.
- For the personal database and an owned database, the node applies the change at once and answers `200 {"ok": true, "status": "applied", "mutation_id": "<id>"}`. `expected` becomes the revision a replace or delete names, and a create expects the key absent. A condition that does not hold is `409`, as on `/v1/write`. `purge` is not served.
- For a received whole-database share, it appends a proposal, as the submissions route does, and answers `202 {"ok": true, "status": "pending", "mutation_id": "<id>", "submission_sequence": N}`. The record changes after the publisher accepts it.
- A member that may neither write nor propose is `403` with `this member cannot submit this shared mutation`. Nothing beside the grant decides whether this node may propose. A change the record rule refuses is `403` `not_record_creator` or `409` `expected_state_mismatch`, as on the submissions route: it is never `pending`, and nothing is queued. Other errors are those of the path that ran.
- A repeat of a pending change (same id) answers `pending` with the same sequence. The direct path keeps no record of ids: a repeat of an applied create or replace is `409`, because its own condition no longer holds. It never applies twice.
- On the app socket the calling app must have declared a write grant for the schema, whichever path runs.

## The launcher

An installed app that declares LastDB access is started by the launcher, not
directly.

- The installer points each of the app's command links at the `lastdb` command.
  Called under the app's command name, `lastdb` finds the app that owns the
  name and starts it. `lastdb app run <app> <command> [args]` does the same by name.
- The launcher does not call the node. It starts the app's program with
  `LASTDB_SOCKET_PATH` set to the app socket and `LASTDB_APP` set to the app
  id in the installed receipt. `POST /api/apps/register` answers with that
  same id: the node returns the `app` it was sent, and install sends the
  receipt's app id. Install steps do not receive `LASTDB_APP`. The launcher
  starts the program whether the node is up, down, or slow.
- On activation, and on rollback, the installer registers that version's
  access, so a process that is already running is served under the new lists
  at once. If activation fails and the previous version is restored, the
  previous access is registered again. When a person runs `lastdb app install
  <app>` or `lastdb app upgrade <app>` and that version is already active, the
  installer registers that access again. The registry poll does not.
- A node that holds no grant for the app refuses its calls with `the app
  socket needs a registered app`. While the app is still installed, `lastdb app
  install <app>`, `lastdb app upgrade <app>`, or a rollback registers the grant
  again. The registry poll does not. The launcher does not register.
- `lastdb app remove <app>` removes an installed app. It asks the node to drop
  that app's grant (`POST /api/apps/unregister`), then removes the command
  links this app installed, every version directory, the `current` and
  `previous` links, and the install receipt. It also removes `rejected-source`,
  `last-checked`, and a leftover staging directory under the app root. A
  command link is removed only when it is a symlink that points at the `lastdb`
  launcher and this app lists that command, or when the symlink points inside
  this app's directory. A regular file is left in place. A symlink that points
  somewhere else is left in place.
- Schemas and records are not deleted. They stay readable by the owner and by
  any app whose access lists those schemas. There is no flag that deletes
  schemas or records. The data folder `<apps root>/<app>/data` stays unless
  `--delete-data` is given. That flag removes only that folder.
- An app that is not installed is an error. When the files are already gone
  and the node still holds the grant, running the command again drops that
  grant and succeeds. `--delete-data` on that later run does not remove the
  data folder. If the node is not running, the files are still removed and the
  command says the grant was not. Run `lastdb app remove <app>` again when the
  node is up. No stored grant is success.
- `lastdb app upgrade --all` walks installed apps only. Installed means
  `<apps root>/<app>/current/lastdb-app-install.json` is a file. Remove deletes
  that link and the receipt, so the registry poll does not install the app
  again. Pruning a version directory that is neither current nor previous still
  does not drop the grant. Remove does.
- The install manifest has no uninstall step. `post_install` is the step that
  runs after activation. The receipt does not record what those steps started.
  Remove refuses an app when a retained version that was not installed with
  `--inactive` has `post_install` steps. The error names each such version and
  the step's argv, and the app stays installed. An `--inactive` install did
  not run `post_install`, so those steps do not block removal. `prepare` runs
  inside the source tree and is not treated as a service step.
- The declaration exists to record which app uses which schema (Tom,
  2026-11-17). The node serves an app only the schemas it declared, so the
  record stays true. Confining an installed app on the owner's machine is not a
  goal: the launcher applies no sandbox, on any platform. An earlier macOS
  sandbox profile was removed. It could not nest inside a caller's own
  profile, and it kept apps that act on the machine from declaring at all.
- The launcher creates the app's own data folder, `<apps root>/<app>/data`,
  and its `tmp` directory. It names that folder in `LASTDB_APP_DATA`. `TMPDIR`
  points at `tmp`. The grant's `data` is this same folder, stored when the
  installer registers the app. The node stores its canonical path. The folder
  sits beside the version directories, so an upgrade or a later launch does
  not move it. An app keeps its config and state there by convention.
- An app that ran restricted stays restricted. Install refuses a later version
  whose listing declares no LastDB access.
- An app that declares no LastDB access is linked and started as before.
- A command name belongs to one installed app. Install refuses a name that
  another installed app lists, and refuses to replace a path in `~/.local/bin`
  that this app did not install. A command name is a plain file name of at most
  64 bytes. When two restricted apps list one name, the launcher starts neither.
- A program the owner starts by hand is not restricted. Only apps from the
  registry are.

## Not built yet

- A path for a file that is only in the cloud. Nothing fetches one file from the cloud on a read yet. A file LastDB holds as bytes on this device gets a path on the app socket when the grant names the app's data folder, and on the owner socket when the read names `file_dir`.
- A limit on which databases an app may name.
- `keys_only` still loads the records on the node; it only leaves them out of the reply.
