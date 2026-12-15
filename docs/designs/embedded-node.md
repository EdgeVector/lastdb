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
| `pairing_start` | The code this home shows (`LASTDB:JOIN1/…`): one-time public key, mailbox address, 10-minute expiry. Requires `LASTDB_PAIRING=1`. |
| `pairing_poll` | Fetch the sealed object. Returns the node fingerprint and database names, or nothing when the Mac has not exported. Does not commit. |
| `pairing_commit` | Confirm the fingerprint, install the registry and a fresh device id, and return the 32-byte seed. Does not write `identity.key`. A cleanup failure is `mailbox_cleanup`; the seed is still returned. |
| `pairing_scan` | Keep the secret from a QR code `lastdb pair qr` showed as this home's pairing session. Returns this phone's session code for `pairing_poll` and `pairing_commit`, and the node fingerprint the code names. Needs no flag. A code of a newer version is refused with "update the app". |
| `pairing_cancel` | Delete the one-time key and the mailbox object. The payload cannot be imported after this. |
| `open_with_seed` | Open the home with the seed the host stored. Does not write `identity.key`; succeeds when absent, and refuses to open if an existing `identity.key` holds a different seed. |
| `recovery_phrase` / `confirm_recovery_phrase` | Words for a node this process just created, until the person confirms. Derived from the in-memory seed. Not logged, and not read from `identity.key`. |
| `create_database` / `list_databases` | Create a database from a setup document the caller passes (JSON bytes) and list the registry. LastDB does not vendor that document. |
| `put_record` / `get_record` / `list_records` / `read_original` | Keyed records in the schemas that setup declared. Each call refuses `lastdb:core:pairing`, any other `lastdb:core:` namespace, and a schema the setup did not declare. The grant is those names, never `"*"`. A file-backed record is keyed by the content hash of its original, and those bytes are sealed into the store before the call returns. |
| `read_inline` | A thumbnail of at most 64 KiB. The same consent check as `read_original`. |
| `restore_from_recovery_phrase` | Restore into a staged home and publish it only after success. A failure leaves the destination untouched. The published home mints a new device id. The default database, when the relay has never seen it, is opened empty so the databases that were published still restore. |
| `device_id` | This home's device id, 64 lowercase hex characters. The first call mints one and writes `log-sync/device-id`, including when the node has not contacted a relay. A phrase restore mints its own id and does not copy the source home's file. |

The crate builds a `staticlib` for an app to link. The Linux proof binary
`embedded_proof` is not part of the UniFFI surface.

## Catch-up

The daemon path is the same: a behind mark, `soft_restart::request`, clean
stop, `exec`. The embedded build writes the same mark and sets an in-process
flag instead. Catch-up stops the snapshot upload lane (the same stop the
daemon uses when it shuts down), closes every store, drops the last handle,
opens the home, and runs the existing startup catch-up
(`log_sync::catch_up_at_start`).
A snapshot waiting beside a store is moved in by that next open, still in
this process. If a closed store is still held, the call returns an error. It
does not re-exec.

## Proof

`.github/workflows/ci-required.yml` job `embedded_node` builds
`lastdb_ffi` with `--features embedded` on the existing Linux runner and runs
`embedded_proof` and `social_proof`. `embedded_proof`: one device writes a
record and syncs it. A second device is restored from the same identity and
does not see that record. The writer publishes a snapshot and sweeps, so the
relay drops the log the second device has not read. In-process catch-up
installs the snapshot, and the writer's record is readable. The process is
not replaced. `social_proof` goes through the same FFI: a new node returns
its recovery phrase (checked, never printed), creates Family and Friends from
the caller's setup fixture, writes a photo with an original and a thumbnail
and a post, and restores a second home from the phrase. The
databases and records come back, the original bytes match, and the second
home's device id is new. The relay sends its bound address on a channel.
Neither proof sleeps.

## iOS simulator

`.github/workflows/embedded-ios.yml` runs on the public `macos-latest` runner.
It has no secrets and does not sleep. It runs on pull requests that change
`lastdb_ffi` or `lastdb_node`, or the workspace files those builds use
(`Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `.cargo`, the Rust setup
action, and the workflow itself). The same path filter applies to pushes to
`main`. `workflow_dispatch` runs it with no path filter.

The job adds the `aarch64-apple-ios-sim` target and runs:

```
cargo build -p lastdb_ffi --features embedded --locked --target aarch64-apple-ios-sim
```

That produces `target/aarch64-apple-ios-sim/debug/liblastdb_ffi.a`. The job
then writes Swift bindings from that static library with the host
`uniffi-bindgen` binary (`lastdb_ffi` feature `bindgen`, UniFFI 0.33 library
mode) and checks that `lastdb_ffi.swift` contains `catchUpInProcess`,
`pairingStart`, `pairingCommit`, `openWithSeed`, and the last-social calls
(`recoveryPhrase`, `createDatabase`, `putRecord`, `readOriginal`,
`restoreFromRecoveryPhrase`, `deviceId`). The generated files stay in the
runner's temporary directory.

A Linux host cannot run this build. `sha2-asm`'s build script looks up the
iphonesimulator SDK with `xcrun`, and `ring` and `aws-lc-sys` need that SDK
too. `xcrun` ships with Xcode, which the macOS runner has.

`.cargo/config.toml` sets the same ARMv8 AES cfgs on
`aarch64-apple-ios` and `aarch64-apple-ios-sim` as on the other Apple ARM
targets, so the simulator build uses the hardware cipher.

## Pairing

### Pairing from the node's QR code

`lastdb pair qr` runs on the owner's node and needs no flag. It draws a
one-time X25519 key and a mailbox address, seals the same bundle as
`lastdb pair export` to that key, puts it in the mailbox, and shows a QR code
with the one-time secret, the address, a 5-minute expiry, and the node
fingerprint. The phone calls `pairing_scan`, then `pairing_poll` and
`pairing_commit` as for a phone-shown code; none of them needs a flag. Commit
deletes the object, so a code opens once; the CLI reports it taken, or deletes
it when it expires.

The formats are contracts in `contracts/portable_formats` with sample vectors:

- The QR code is `LASTDB:PAIR1/` and base32 of tagged parameters (the one-time
  secret, the address, `expires_at_ms`, the fingerprint). Every character is in
  the QR alphanumeric set. A phone-shown code is `LASTDB:JOIN1/…` in the same
  form. The version is only in the prefix; a reader skips a parameter it does
  not know, and a newer version is its own error that says to update the app.
- The sealed bundle (`PairingBundle`) has its own version and its own database
  rows. It does not carry the sender's registry file: the phone writes its
  registry in its own home format. The mailbox header states when the object
  was issued; the code's expiry is `expires_at_ms` in the bundle.

This is the one narrow exception that copies the node seed off the node.
The QR code is a secret for its 5 minutes, like the recovery phrase: do not
share or photograph it. Pairing is a plain copy of the node's identity with
no time limit. The phone receives the full seed, so a deadline would not limit
what it can do, and LastDB does not promise to delete the phone's copy: it
cannot enforce that. There is no revoke and no expiry. The phone opens the
paired home with `open_with_seed` for as long as the host keeps the seed.

The phone calls `lastdb_node::pairing`. It does not implement the seal.
`pairing_commit` returns the node seed to the host and does not write
`identity.key`. If deleting the mailbox object fails after that, the seed is
still returned and `mailbox_cleanup` names the failure. The iOS app stores
those bytes in the Keychain as ThisDeviceOnly and passes them to
`open_with_seed` on the next launch.
The CLI `lastdb pair import --commit` still writes the file. The phone-shown
code (`pairing_start`, then `lastdb pair export` on the node) stays off unless
`LASTDB_PAIRING=1`; the shipping daemon does not call it.

The Linux proof is a second step of the `pairing_proof` job. A daemon
exports. `pairing_ffi_proof` imports only through `lastdb_ffi`. It does
not sleep.

## Sharing

A phone shares a database the way the desktop node does. Access is a publisher-signed
chain grant with a grant end; the read link only carries the read key; there is no
revoke. The FFI calls are the desktop node's own lines without the socket:

- `grant(database, grantee_node_key, role, period_ms)`: `log_sync::chain_grant::grant`,
  one period, no renewal. Last Social grants `submit` for 7 days.
- `share_link(database)`: `share_link::issue`, with the desktop route's checks.
- `accept_link(link, name)`: `owned.accept`, then the store opens.
- `database_role(database)`: what the grants give this node now.
- A record write asks `log_sync::write_path`: the owner commits; a `write` member commits
  and cites its grant; a `submit` member signs a proposal, which an owner device decides
  by the record rule (a member's own comment or reaction is accepted).

The app owns the invitation protocol (People's `last-social-mailbox-invites` spec). The
node holds the key, so it provides:

- `mailbox_identity()`: node key (the contact code) and X25519 encryption key.
- `contact_address(contact_node_key, slot)`: the pairwise `addr(n)`.
- `mailbox_seal(app, purpose, payload_json, recipient_node_key, address)` and
  `mailbox_open(app, object)`: sign with the node key under `lastdb-app-mailbox-v1` and seal
  to the contact; open and verify. The lines are `mailbox::statement`, shared with the app
  API's `POST /app/v5/x/mailbox`.
- `mailbox_put(object)` and `mailbox_get(address)`: write-once `m/<address>`. Today only a
  loopback development relay stores them for an embedded node (`reference_relay`'s
  `PUT|GET /m/<address>` stand-in). A hosted mailbox upload needs a LastDB Cloud account,
  which an embedded node does not hold yet, so put and get refuse a hosted relay.

`share_proof` runs the whole exchange between two embedded nodes in `ci-required`.
