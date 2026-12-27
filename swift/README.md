# LastDB Swift SDK

Embed LastDB in an iOS 17+ or macOS 14+ app through Swift Package Manager.
The native code ships as a prebuilt `LastDBFFI.xcframework` on GitHub Releases,
so app developers do not need a Rust toolchain.

| Layer | Module | Role |
| --- | --- | --- |
| Thin SDK | `LastDB` | Keychain seed, sandbox paths, `async`/`Codable` helpers |
| UniFFI bindings | `LastDBUniFFI` | Generated Swift for `lastdb_ffi` |
| Native | `LastDBFFI` | XCFramework for iOS devices, iOS simulators, and macOS (Apple Silicon) |

LastDB is Dynamo-style NoSQL: point get by exact key, range under one hash key.

## Add the package

### Xcode

1. Choose **File → Add Package Dependencies…**.
2. Enter `https://github.com/EdgeVector/lastdb.git`.
3. Set the dependency rule to **Commit** and enter the full commit SHA of the
   `swift-v0.1.0` release (or a later `swift-v*` release). You can find the SHA
   on the release's tag page.
4. Add the `LastDB` library product to your iOS or macOS app target.

The repository publishes Swift releases under `swift-v*` tags, separately from
the LastDB daemon's release tags. Swift Package Manager version ranges such as
`from: "0.1.0"` therefore do not select these releases.

### `Package.swift`

```swift
dependencies: [
    .package(
        url: "https://github.com/EdgeVector/lastdb.git",
        revision: "swift-v0.1.0"
    ),
],
targets: [
    .target(
        name: "MyApp",
        dependencies: [
            .product(name: "LastDB", package: "lastdb"),
        ]
    ),
]
```

SwiftPM verifies the downloaded archive against the SHA-256 checksum recorded in
the release tag's `Package.swift`.

### Local development (with Rust)

```bash
# From the lastdb repo root, on a Mac with Xcode:
scripts/swift/build_xcframework.sh --profile debug

# Opt-in DEV direct-R2 XCFramework (until Phase 5; default builds omit it):
scripts/swift/build_xcframework.sh --profile debug --features direct-r2-dev
# or: LASTDB_FFI_FEATURES=direct-r2-dev scripts/swift/build_xcframework.sh --profile debug
# Fresh DEV homes auto-enable Direct Sync; restored homes stay marked.
```

This writes `swift/LastDBFFI.xcframework` and refreshes the generated bindings.
`Package.swift` uses the local XCFramework when it exists. In Xcode, choose
**File → Add Package Dependencies… → Add Local…** and select the repository,
or use `.package(path: "../lastdb")` in another package. Remove the local
XCFramework to use the released binary again.

For DEV direct-R2, open a home normally with the DEV cloud API as `relayURL`:
`Configuration(relayURL: "<DEV cloud API>")`. An approved DEV build automatically
enables Direct Sync for a fresh home and resumes a restored or marked home.
`directR2ReadOrigin` overrides the DEV read origin. Call `connectDev()`, then
`syncTick()` / `syncChanged()`. Fresh-device restore uses
`LastDBRestore.fromRecoveryPhraseDirectR2(...)` or the normal recovery restore.
Live direct-R2 access requires a protected DEV proof build or a signed DEV nightly build.

## Minimal read, write, and sync

The same code works on iOS and macOS. Keep one `LastDB` instance for the app's
lifetime and close it when the app is finished with the node.

```swift
import Foundation
import LastDB

struct Album: Codable, Sendable {
    var title: String
}

func demo(cloudRelay: String?) async throws {
    // First launch generates a seed and stores it in the device-only Keychain.
    // Data lives in Application Support/LastDB on both iOS and macOS.
    let db = try await LastDB.open(Configuration(relayURL: cloudRelay))
    defer { try? db.close() }

    let setup = Data("""
    [{
      "app_id": "social",
      "schema": {
        "name": "social/Album",
        "descriptive_name": "Album",
        "purpose_statement": "A titled set of photos.",
        "record_keys": { "primary": { "kind": "hash" } },
        "fields": {
          "title": { "type": "string", "description": "Album title." }
        }
      }
    }]
    """.utf8)

    let database: DatabaseInfo
    if let existing = try db.listDatabases().first(where: { $0.name == "Albums" }) {
        database = existing
    } else {
        database = try db.createDatabase(name: "Albums", setup: setup)
    }

    _ = try await db.putRecord(
        database: database.id,
        schema: "social/Album",
        hash: "summer",
        record: Album(title: "Summer")
    )

    if let (_, album): (StoredRecord, Album) = try await db.getRecord(
        database: database.id,
        schema: "social/Album",
        hash: "summer"
    ) {
        print(album.title)
    }

    if cloudRelay != nil {
        try await db.connectCloud()
        let changed = try await db.syncChanged()
        print(changed)
    }
}
```

Call `demo(cloudRelay: nil)` for local storage. To sync, pass a LastDB Cloud
origin from [`lastdb_node/environments.json`](../lastdb_node/environments.json).
Use `connectDev()` for the DEV origin. A write replaces the complete record.
For a hash-and-range schema, also pass `range:`. See
[`phone-setup-v1.json`](../lastdb_ffi/fixtures/phone-setup-v1.json) for more
schema examples.

Async helpers run the blocking native calls on a background task. The same
operations also have synchronous forms.

## Storage and keys

- `Configuration(dataDirectory:)` selects a custom home directory.
  `Configuration(appSubdirectory: "Other")` uses a different directory under
  Application Support and a separate default Keychain item.
- The default seed is a 32-byte value stored with
  `kSecAttrAccessibleWhenUnlockedThisDeviceOnly` and iCloud synchronization
  disabled. It is available only while the device is unlocked.
- Each independent home needs its own seed store. Use
  `KeychainSeedStore(account: "another-home")` or implement `SeedStore`.
- If an existing home has lost its seed, opening fails with
  `LastDBError.missingSeed`. Restore the home from its recovery phrase.
- On macOS, enable App Sandbox if your app uses it; the default directory then
  resolves inside the app's container. Network sync requires the outgoing
  network entitlement in a sandboxed app.

Inject a seed for previews or custom key storage:

```swift
let db = try LastDB.open(
    Configuration(
        dataDirectory: previewDirectory,
        seedStore: MemorySeedStore(),
        seed: seed // 32 bytes
    )
)
```

An injected seed is saved only after the node opens successfully. If the store
already holds a different seed, opening throws `LastDBError.seedConflict`.
Set `persistInjectedSeed: false` to use an injected seed without saving it.

## Recovery and pairing

On the first open of a new home, call `try db.recoveryPhrase()` and let the user
save the phrase. Then call `try db.confirmRecoveryPhrase()`. The phrase is
available only during that first session and until it is confirmed.

Restore into a directory that does not exist, using a seed store that has no
different identity:

```swift
let destination = try StoragePaths.defaultLocation(appSubdirectory: "Restored")
try await LastDBRestore.fromRecoveryPhrase(
    phrase: phrase,
    destination: destination,
    relayURL: cloudRelay,
    databaseIds: databaseIds
)
let db = try await LastDB.open(
    Configuration(appSubdirectory: "Restored", relayURL: cloudRelay)
)
```

The first open moves the restored identity into the Keychain.

Pair a fresh device before opening its node. An open node holds the home lock
until it is released. Scan the QR code shown by `lastdb pair qr` on the existing
device:

```swift
let pairing = try LastDBPairing(Configuration(relayURL: cloudRelay))
let scanned = try pairing.scan(qr: qr)
if let preview = try await pairing.poll(payload: scanned.payload) {
    // Show preview to the user and commit after the user approves.
    _ = try await pairing.commit(
        payload: scanned.payload,
        fingerprint: scanned.fingerprint
    )
    let db = try pairing.open()
    // Keep db for the app session.
}
```

`poll` returns `nil` until the other device sends the pairing data. Call
`pairing.cancel()` to abandon a session. If saving the imported seed fails,
`PairingStorageError.imported` contains the identity so the app can retry
saving `imported.seed`.

## Sharing and other operations

```swift
let link = try db.shareLink(database: database.id)
let shared = try db.acceptLink(link: incomingLink, name: "Shared albums")

// Public read access for one hour.
_ = try db.grant(
    database: database.id,
    granteeNodeKey: "any",
    role: "read",
    periodMs: 3_600_000
)
```

`db.node` exposes the underlying UniFFI `Node`, including mailbox operations.
`import LastDB` also exports the generated types. Node failures are thrown as
`FfiError`; SDK storage and Keychain failures are thrown as `LastDBError`.

## Release artifacts

GitHub Release `swift-v<version>` (see `swift/VERSION`) contains:

- `LastDBFFI.xcframework.zip`
- `SHA256SUMS`

The release workflow builds a release XCFramework, links a consumer against the
archive, creates the release tag with the correct checksum, and then builds the
published package by downloading that archive. See the
[release runbook](../docs/runbooks/swift-sdk-release.md).

## Layout

```
Package.swift                     # SPM entry (repo root)
swift/
  VERSION                         # Swift SDK semver
  README.md                       # this file
  Sources/LastDB/                 # thin SDK
  Sources/LastDBUniFFI/           # committed UniFFI Swift bindings
scripts/swift/
  build_xcframework.sh            # iOS + macOS XCFramework + bindings refresh
  package_check.py                # layout check (no Apple toolchain)
  verify_package.py               # build and link a separate consumer
  write_package_checksum.py       # write the archive checksum into Package.swift
  publish_release.py              # create the release commit, tag, and release
```
