# LastDB in a browser page

`lastdb.wasm` is the embedded node built for `wasm32-wasip1-threads`. CI builds it
(`.github/workflows/lastdb-wasm.yml`) from the source as it is and uploads it with `REVISION` and
`SHA256SUMS`. `build.py` is the whole build; it changes no source file.

This folder is its own workspace. It replaces `reqwest` and `tracing-appender` with the crates in
`standins/`, which a native build never sees. `os_compat/` holds the other operating system calls;
on Unix those are the real calls.

## What the page supplies

The module imports shared memory, the WASI preview 1 calls, `wasi.thread-spawn`, and four
functions of module `lastdb_host`: `http_open`, `http_head`, `http_read`, `http_close`
(`standins/reqwest/src/host.rs`). It exports `_initialize`, `wasi_thread_start`, `tab_alloc`,
`tab_call` and `tab_free`. The page must be cross-origin isolated.

The page must also hold a Web Lock for as long as a node is open on a home.

## Open and restore

- `{"op": "open", "dir", "relay"?}` opens a home. Fresh homes already use Direct Sync. Pass the
  LastDB Cloud API origin, or a loopback relay. `create_database` then registers through
  `cloud-log/create` on sync.
- `{"op": "open_direct", "dir", "read_origin", "relay"?}` is the same with an explicit Direct Sync
  read origin, matching `lastdb_ffi::Node::open_direct_r2` / the Swift `directR2ReadOrigin`.
- `{"op": "restore", "phrase", "dir", "relay", "databases"?}` and
  `{"op": "restore_direct", "phrase", "dir", "read_origin"}` restore a home. Use `restore_direct`
  when the page supplies the read origin itself.

CI covers create-and-restore on the existing `open` path with `social_proof` and `share_proof`,
and on `open_direct` / `restore_direct` with the Direct Sync leg of `social_proof`
(`.github/workflows/log-sync-proofs.yml`, job `embedded_node`).

## Sync

Nothing syncs until the page asks.

- `{"op": "sync", "budget_ms": 5000}` answers `{"databases": [{"id", "outcome", "reason",
  "unsent", "more"}], "next_in_ms"}`. `outcome` is `ok`, `offline`, `no_access`,
  `payment_required`, `link_outdated` or `failed`. Offline is an outcome, not an error. A node
  with no cloud connection answers with an error. A database that is not in the list does not sync.
  `budget_ms` is 5000 when it is left out.
- `{"op": "changes", "database", "after"}` answers `{"id", "head", "through", "gap", "changes"}`:
  the records that changed. Save `id` and `through`. Read everything again when `gap` is true or
  `id` is not the one you saved.
- `put_record` answers `{"status": "applied", "revision"}`, or `{"status": "pending",
  "mutation_id"}` where the node may only propose. `{"op": "write_status", "database",
  "mutation_id"}` says how the owner decided. `delete_record` answers `not_found`, `deleted` or
  `pending`.

## Limits of this build

- File locks always succeed. A second tab is kept out by the page's Web Lock only, and two tasks
  of one node are not kept apart. A real lock needs a lock call in the page's file worker.
- A rename that must not replace looks for the target first; the two steps are not one.
- Free disk space always reads as 1 GiB. The browser's quota is not asked.
- A request body and an answer body are each held whole in memory.
- File modes and owners do not exist. Every file reads as private.
- Crash reporting is not compiled in.
- Direct Sync runs in a page. A home made before it moves by itself in a sync turn.
