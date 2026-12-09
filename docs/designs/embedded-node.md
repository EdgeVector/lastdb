# Embedded node

Date: 2026-12-09. Status: in review.

The shipping `lastdbd` / `lastdb` binaries are unchanged. They are built
without the `embedded` feature. A device that falls behind the relay still
stops cleanly and re-execs (`lastdb_node/src/soft_restart.rs`).

## Feature

`lastdb_node`'s `embedded` feature compiles out:

- the Unix socket server (`exec`, including `uds_server.rs`, and `lastdb_uds`)
- Unix peer-credential reads (`fold_db`'s `embedded` feature drops `peer_cred`)
- Seatbelt, launchd, and the updater (the `lastdb` CLI source is not linked)

An iOS build of the library (`target_os = "ios"`) also omits the socket
server, because that target has no owner-socket peer credentials. In-process
catch-up is on only for the `embedded` feature, not for every iOS compile.

Default features stay `sentry-telemetry`.

## FFI

`lastdb_ffi` is a UniFFI proc-macro crate (`uniffi::setup_scaffolding`).
`Node` exposes:

| Call | Behavior |
|---|---|
| `open(data_dir, relay_url)` | Lock and boot that home. A relay URL sets `LASTDB_RELAY_URL`. |
| `sync_tick()` | One sync turn, no pause. An embedded build that fell behind catches up before this returns. |
| `put` / `get` / `list` | Records in the app namespace schema `{namespace}/Item` (hash key, `body` string). `list` is that schema's primary keys, capped at 4096. |
| `catch_up_in_process()` | Close the store, open it again, replay from the relay. Does not re-exec. |
| `pairing_import` | Named stub. It will call `lastdb_node::pairing::pairing_import` when that function exists. This change does not implement pairing. |

The crate builds a `staticlib` for an app to link. The Linux proof binary
`embedded_proof` is not part of the UniFFI surface.

## Catch-up

The daemon path is the same: a behind mark, `soft_restart::request`, clean
stop, `exec`. The embedded build writes the same mark and sets an in-process
flag instead. Catch-up then closes every store, drops the last handle, opens
the home, and runs the existing startup catch-up (`log_sync::catch_up_at_start`).
A snapshot waiting beside a store is moved in by that next open, still in
this process. If a closed store is still held, the call returns an error. It
does not re-exec.

## Proof

`.github/workflows/ci-required.yml` job `embedded_node` builds
`lastdb_ffi` with `--features embedded` on the existing Linux runner and runs
`embedded_proof`: open, put, list, one sync turn, force the behind mark,
in-process catch-up, the record is readable, the process was not replaced.
The relay sends its bound address on a channel. The proof does not sleep.

## iOS simulator CI

On a Linux host the Rust does not get as far as type-checking. Both

```
cargo check -p lastdb_ffi --target aarch64-apple-ios-sim
cargo check -p lastdb_ffi --features embedded --target aarch64-apple-ios-sim
```

stop in the `sha2-asm` build script (`cc-rs`): `failed to find tool "xcrun"`.
That crate compiles assembly and looks up the iphonesimulator SDK. `xcrun`
and the SDK ship with Xcode. `ring` and `aws-lc-sys` are later C dependencies
with the same requirement. Until macOS runner spend is approved, this check
is not a required job. A macOS runner job that runs the same `cargo check` is
the planned next step. No paid Apple service is added here.

`.cargo/config.toml` sets the same ARMv8 AES cfgs on
`aarch64-apple-ios` and `aarch64-apple-ios-sim` as on the other Apple ARM
targets, so a later simulator build uses the hardware cipher.
