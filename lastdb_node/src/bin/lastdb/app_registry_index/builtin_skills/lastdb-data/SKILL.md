---
name: lastdb-data
description: Inspect a LastDB node or database, resolve personal and shared targets, and read records by key. Use when an app operation needs the right database, record, or sharing status.
---

# Inspect and work with LastDB data

## Resolve the database and app

- Use `lastdb status --json` for node health and `lastdb db list --json` to
  resolve the database by name and ID. Record commands default to the
  personal database. Pass `--db` with the resolved ID for a shared or
  organization database.
- For app-owned records, consult the installed app's workflow and use its
  commands. `lastdb --db "$database_id" app run APP COMMAND ...` binds an
  installed app command to the selected database. Check the command's access
  before making changes.
- Use the app's manifest or a schema browser to find the schema and key
  layout. Preserve the full schema name, primary hash, and range value.

## Read by key

```sh
lastdb --db "$database_id" get "$schema" --key-hash "$hash_key" --json
lastdb --db "$database_id" get "$schema" --key-hash "$hash_key" --key-range "$range_key" --json
lastdb --db "$database_id" get-keys "$schema" --limit 100 --json
```

Use the shape that matches the schema. For an approved inspection that needs
enumeration, follow `next_cursor` with `--cursor` on the same key-list request.
A list page returns keys. Read records by those keys, in batches when the
app API is available. For alternate lookups, use a schema field marked as
an alternate key and take the primary key from the result. LastDB reads by
key and range, with no arbitrary field filters or joins.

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
