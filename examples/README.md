# Example apps

Small, complete LastDB apps for developers. Each one is TypeScript on
[`@lastdb/app-sdk`](../lastdb_app_sdk/README.md), has a valid `lastdb-app.json`,
and runs on an isolated local node with `lastdb dev`. Start with
[Build and publish a LastDB app](../docs/develop-app.md), then read one of these.

| Example | What it shows |
|---|---|
| [notes-with-files](notes-with-files/) | Records with an attached file. A HashRange key, one alternate key, batch reads and writes, and listing keys then reading by key. |
| [shared-list](shared-list/) | One database shared by three people with different rights. What the owner, a writer and a reader each see and can do. |

CI runs both examples end to end with the real CLI on every change (the
`dev_session` job in `.github/workflows/log-sync-proofs.yml`).
