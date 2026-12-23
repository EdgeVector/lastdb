---
name: lastdb-data
description: Inspect a LastDB node or database, resolve personal and shared targets, and read records by key. Use when an app operation needs the right database, record, or sharing status.
---

# Inspect and work with LastDB data

## Resolve the database and app

- Use `lastdb status --json` and `lastdb db list --json` (MCP `node_status`
  and `databases_list`) to check the node and resolve the database ID.
  Put that ID in `database` on each read item targeting a shared or
  organization database. Omit it to use the socket's default database.
- For app-owned records, consult the installed app's workflow through
  `lastdb-apps` or MCP `apps_list` and `app_skill`. Check the command's
  access before making changes. To run an app command against a specific
  database, use `lastdb --db "$database_id" app run APP COMMAND ...`.
- Find the full schema name and key layout in the app's manifest or with
  MCP `schemas_list` and `schema_get`.

## Read by key

Send one JSON request to `lastdb read` on stdin or use
`lastdb read /absolute/path/read.json`. The MCP tool `records_read` takes
the same JSON for these reads. Batch 1 to 64 items. Replace the example
schemas and keys with the target values. Include `key.range` only when
the primary key has a range component.

```sh
lastdb read <<'JSON'
{"reads": [
  {"kind": "key", "schema": "notes/Note", "key": {"hash": "n1"}},
  {"kind": "key", "schema": "notes/Tag", "key": {"hash": "work", "range": "n1"}}
]}
JSON
```

For an approved inspection across a schema, page through its primary keys.

```sh
lastdb read <<'JSON'
{"reads": [{"kind": "key_list", "schema": "notes/Note", "limit": 100}]}
JSON
```

Check each entry in `results` in request order. A successful command can
still return `"kind": "error"` for individual items. For each `keys` page,
read the needed keys in batches. Pass a non-null `next_cursor` back as
`cursor` on the same `key_list` item. Stop at null.

Use `"kind": "range"` for a range under one hash. Add `"keys_only": true` to
that item for keys alone. For alternate lookups, name a marked field in
`via` and keep the primary key from the result. LastDB has no arbitrary
field filters or joins.

## Verify changes and sharing

Send an authorized change through the owning app. When directly replacing a
record is the requested operation, use the primary key, the revision just
read, and the complete record. After a conflict, read the current revision
and reconcile the intended change before trying again.

Treat `applied` as committed on the selected node and `pending` as a proposal
awaiting a decision. For a pending result, retain its mutation ID and use the
app's status flow. When the task is to verify a teammate can see the data,
confirm the same database ID and read the known record on the receiving node.

A denied socket or app grant means the read or write could not be verified.
Use the granted app route or report the blocked operation. The
[app API contract](https://github.com/EdgeVector/lastdb/blob/main/docs/app-api.md)
has the request and result shapes.
