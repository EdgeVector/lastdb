# LastDB Swift SDK

Embed LastDB in an iOS 17+ or macOS 14+ app through Swift Package Manager.
The native code ships as a prebuilt `LastDBFFI.xcframework` on GitHub Releases,
so app developers do not need a Rust toolchain.

| Layer | Module | Role |
| --- | --- | --- |
| Thin SDK | `LastDB` | Keychain seed, sandbox paths, `async`/`Codable` helpers |
| Handle type | `LastDBNode` | Open embedded node (named to avoid colliding with the module) |
| UniFFI bindings | `LastDBUniFFI` | Generated Swift for `lastdb_ffi` |
| Native | `LastDBFFI` | XCFramework for iOS devices, iOS simulators, and macOS (Apple Silicon) |

LastDB is Dynamo-style NoSQL: point get by exact key, range under one hash key.

## Add the package

Prefer the dedicated SwiftPM distribution repository (clean semver tags,
Dependabot-friendly):

```swift
dependencies: [
    .package(url: "https://github.com/EdgeVector/lastdb-swift.git", from: "0.2.0"),
],
```

Or pin a release from this monorepo at a `swift-v*` tag / commit revision.

### Xcode

1. Choose **File → Add Package Dependencies…**.
2. Enter `https://github.com/EdgeVector/lastdb-swift.git` (or this repo).
3. For `lastdb-swift`, use **Up to Next Major Version** from `0.2.0`. For this
   monorepo, set the dependency rule to **Commit** / revision `swift-v0.2.0`.
4. Add the `LastDB` library product to your iOS or macOS app target.

### Local development (with Rust)

```bash
# From the lastdb repo root, on a Mac with Xcode:
scripts/swift/build_xcframework.sh --profile debug
```

This writes `swift/LastDBFFI.xcframework` and refreshes the generated bindings.
`Package.swift` uses the local XCFramework when it exists. In Xcode, choose
**File → Add Package Dependencies… → Add Local…** and select the repository,
or use `.package(path: "../lastdb")` in another package. Remove the local
XCFramework to use the released binary again.

## Minimal read, write, and sync

The same code works on iOS and macOS. Keep one `LastDBNode` instance for the
app's lifetime and close it when the app is finished with the node.

```swift
import Foundation
import LastDB

struct Album: Codable, Sendable {
    var title: String
}

func demo(cloudRelay: String?) async throws {
    // First launch generates a seed and stores it in the device-only Keychain.
    // Data lives in Application Support/LastDB on both iOS and macOS.
    let db = try await LastDBNode.open(Configuration(relayURL: cloudRelay))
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
- Pass `keychainService`, `keychainAccount`, and `keychainAccessibility` on
  `Configuration` (or construct `KeychainSeedStore` yourself) to match an
  existing Keychain item. Accessibility options are
  `.whenUnlockedThisDeviceOnly` (default) and `.afterFirstUnlockThisDeviceOnly`.
- Set `allowGenerate: false` to refuse opening a home that has no seed
  (`LastDBError.missingSeed`) instead of creating a new identity.
- Opening a home that already has a seed never rewrites the Keychain item.
  Saving an identical seed also leaves the existing item untouched.
- Each independent home needs its own seed store. Use
  `KeychainSeedStore(account: "another-home")` or implement `SeedStore`.
- If an existing home has lost its seed, opening fails with
  `LastDBError.missingSeed`. Restore the home from its recovery phrase.
- On macOS, enable App Sandbox if your app uses it; the default directory then
  resolves inside the app's container. Network sync requires the outgoing
  network entitlement in a sandboxed app.

Inject a seed for previews or custom key storage:

```swift
let db = try LastDBNode.open(
    Configuration(
        dataDirectory: previewDirectory,
        seedStore: MemorySeedStore(),
        seed: seed, // 32 bytes
        allowGenerate: false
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
let db = try await LastDBNode.open(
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

GitHub Release `swift-v<version>` on `EdgeVector/lastdb` (see `swift/VERSION`)
contains:

- `LastDBFFI.xcframework.zip`
- `SHA256SUMS`

Stable LastDB releases (`X.Y.Z`) also attach the same archive when published.
The dedicated package repo `EdgeVector/lastdb-swift` mirrors each release under
a clean semver tag `X.Y.Z` / `swift/VERSION`, with `Package.swift` pointing at
the public archive URL on `EdgeVector/lastdb` (the zip is not uploaded twice).

See the [release runbook](../docs/runbooks/swift-sdk-release.md).

## Layout

```
Package.swift                     # SPM entry (repo root)
swift/
  VERSION                         # Swift SDK semver
  README.md                       # this file
  Sources/LastDB/                 # thin SDK (LastDBNode, SeedStore, …)
  Sources/LastDBUniFFI/           # committed UniFFI Swift bindings
scripts/swift/
  build_xcframework.sh            # iOS + macOS XCFramework + bindings refresh
  package_check.py                # layout check (no Apple toolchain)
  verify_package.py               # build and link a separate consumer
  write_package_checksum.py       # write the archive checksum into Package.swift
  publish_release.py              # create the swift-v* release commit, tag, release
  publish_swift_repo.py           # mirror a clean package to EdgeVector/lastdb-swift
```
