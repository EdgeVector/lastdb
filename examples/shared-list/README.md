# Shared list

A shopping list in a database shared by several people. `lastdb dev up --preset org`
starts four real nodes (`owner`, `writer`, `contributor`, `reader`) that share one
database through a local relay. Each node runs its own copy of the app. This
shows what each person sees and what each may do:

| Person | Right in the shared database | In this example |
|---|---|---|
| `owner` | creates it and may write | declares the schema, adds and completes items |
| `writer` | `write` | adds items directly |
| `reader` | `read` | sees every item. A write is refused with `permission_denied` |

The reads and writes use the same calls as in a database that is only yours.
Each one names the shared database in its `database` field. A HashRange key puts
the list in the hash and a time-ordered item ID in the range. The `item_state`
alternate key finds the open or done items.

## Run it

You need a [LastDB release](../../README.md#install-on-an-apple-silicon-mac),
Python 3 and [Bun](https://bun.sh/) 1.2 or newer. On a fresh installation
`lastdb dev up --preset org` fetches its sharing preset with Git once: the People release that the registry lists for this build's app API.

```sh
cd examples/shared-list
bun install
lastdb dev up --preset org
lastdb dev install owner .
lastdb dev exec owner -- ./bin/example-shared-list declare
```

Add items as the owner, then look from the other side:

```sh
lastdb dev exec owner -- ./bin/example-shared-list add Milk
lastdb dev exec reader -- ./bin/example-shared-list list --min 1 --wait 60
lastdb dev exec reader -- ./bin/example-shared-list whoami
lastdb dev exec reader -- ./bin/example-shared-list add Bread
lastdb dev exec writer -- ./bin/example-shared-list add Butter
lastdb dev exec owner -- ./bin/example-shared-list list --min 2 --wait 60
```

The reader sees Milk once it has synced. `whoami` shows `write=false` for the
reader, and the reader's `add` fails with `refused (403 permission_denied)`.
The owner receives the writer's Butter. `done <item-id>` marks an item done, and
`list --state done` reads those through the alternate key.

This example does not mint share links or accept them. To share a database
outside `lastdb dev`, follow [Share a database](https://lastdb.com/docs/sharing)
and the [SDK sharing guide](../../lastdb_app_sdk/README.md#set-up-sharing-with-people).

Check the manifest and the publish listing, then clean up:

```sh
lastdb dev check --json
lastdb dev exec owner -- lastdb app publish --manifest lastdb-app.json --channel next --dry-run --json
lastdb dev down --delete
```
