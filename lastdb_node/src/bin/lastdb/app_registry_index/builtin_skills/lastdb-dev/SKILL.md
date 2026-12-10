---
name: lastdb-dev
description: Scaffold, build, validate, and prepare a LastDB app for the registry. Use when writing app code, designing its schemas and permissions, or qualifying an app release on isolated dev nodes.
---

# Develop a LastDB app

## Start with an isolated session

Use the existing checkout when the user names an app. For a new TypeScript
app, install its dependencies and run the starter on an isolated node:

```sh
lastdb dev init notes-demo
cd notes-demo
bun install
lastdb dev up
lastdb dev install owner .
lastdb dev exec --as-app notes-demo owner -- ./bin/notes-demo roundtrip 'Hello LastDB'
```

Replace the starter name and command with the app's real entry point. Verify
the result through that entry point. Use `lastdb dev up --preset org` when
the workflow depends on publisher, writer, contributor, or reader behavior.
The default session uses a local relay. Use synthetic data and the local
relay for load or scale work. Run `lastdb dev down` when done with the session.

## Declare the app's contract

- Use the published SDK as a versioned package dependency, such as
  `@lastdb/app-sdk` for TypeScript or `lastdb_app_client` for Rust. Commit the
  lockfile and choose a version supported by the target LastDB release.
- Put the app ID, schemas, access, install commands, and versioned app
  dependencies in `lastdb-app.json`. Resolve other installed apps through
  the registry or their install receipts. Use only the app access it needs.
- Design keys from the real point and range reads. Each schema owns its
  records. Mark fields as alternate keys when they address those same
  records. Use the primary key for writes and preserve existing record
  identity when changing a schema.
- Use `lastdb dev exec --as-app` to exercise the app identity and socket
  granted by its manifest.

## Qualify the release

Run `lastdb dev check --json` from the checkout for the manifest's prepare,
installation, and probe stages. For publishing preflight, commit the source
and run this from the clean checkout:

```sh
lastdb app publish --manifest lastdb-app.json --channel next --dry-run --json
```

Review the unsigned listing, install plan, and source archive result. If the
app publishes skills, declare each `skills/<name>/SKILL.md` in the manifest
and include its name and description in YAML frontmatter.

Use the [developer guide](https://github.com/EdgeVector/lastdb/blob/main/docs/develop-app.md)
for current SDK versions and the signed publication procedure. Publish only
when the task authorizes the target channel.
