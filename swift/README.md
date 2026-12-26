# LastDB Swift SDK

Embed LastDB in an iOS 17+ or macOS 14+ app through Swift Package Manager.
No Rust toolchain is required for app developers: the native code ships as
`LastDBFFI.xcframework` on GitHub Releases.

| Layer | Module | Role |
| --- | --- | --- |
| Thin SDK | `LastDB` | Keychain seed, sandbox paths, `async`/`Codable` helpers |
| UniFFI bindings | `LastDBUniFFI` | Generated Swift for `lastdb_ffi` |
| Native | `LastDBFFI` | XCFramework (iOS device, iOS simulator, macOS Apple Silicon) |

LastDB is Dynamo-style NoSQL: point get by exact key, range under one hash key.
There is no scan, no WHERE-style filter, and no JOIN.

## Add the package

### Xcode

1. File → Add Package Dependencies…
2. Enter `https://github.com/EdgeVector/lastdb.git`
3. Dependency rule: **Commit** / revision `swift-v0.1.0` (or a later `swift-v*` tag)
4. Add the `LastDB` product to your app target

SwiftPM does not treat `swift-v*` as a semver `from:` range. Pin a release tag
with “Exact” / revision, or add this package locally (below).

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

### Local development (with Rust)

```bash
# From the lastdb repo root, on a Mac with Xcode:
scripts/swift/build_xcframework.sh --profile debug
```

That writes `swift/LastDBFFI.xcframework`. `Package.swift` prefers the local
XCFramework when present, so Xcode / `swift build` use your tree without a
release download.

## Minimal read / write / sync

```swift
import LastDB

struct Note: Codable, Sendable {
    var text: String
}

@MainActor
func demo() async throws {
    // Keychain seed + Application Support / Documents home by default.
    let db = try LastDB.open(
        Configuration(relayURL: "https://relay.example.invalid")
    )
    defer { try? db.close() }

    // New home: show recoveryPhrase() once, then confirmRecoveryPhrase().
    // try db.confirmRecoveryPhrase()

    try await db.connectDev() // or connectCloud()

    // `setup` is a JSON array of `{ "app_id", "schema" }` objects from the app.
    // Full example: lastdb_ffi/fixtures/phone-setup-v1.json
    let setup = Data(/* your setup JSON bytes */)
    let info = try db.createDatabase(name: "Notes", setup: setup)

    _ = try await db.putRecord(
        database: info.id,
        schema: "Note",
        hash: "hello",
        record: Note(text: "from Swift")
    )

    if let (_, note): (StoredRecord, Note) = try await db.getRecord(
        database: info.id,
        schema: "Note",
        hash: "hello"
    ) {
        print(note.text)
    }

    _ = try await db.syncChanged()
}
```

Pair a fresh device before opening the node. Commit needs the home lock free
and no `identity.key`; an open `LastDB` holds that lock until the node is dropped.

```swift
let configuration = Configuration(relayURL: "https://relay.example.invalid")
let scanned = try LastDB.pairingScan(qr: qr, configuration: configuration)
_ = try LastDB.pairingPoll(payload: scanned.payload, configuration: configuration)
_ = try LastDB.pairingCommit(
    payload: scanned.payload,
    fingerprint: scanned.fingerprint,
    configuration: configuration
)
let db = try LastDB.open(configuration)
```

Inject a seed (tests / custom key storage):

```swift
let seed = Data(repeating: 7, count: 32)
let db = try LastDB.open(
    Configuration(
        seedStore: MemorySeedStore(),
        seed: seed,
        persistInjectedSeed: true
    )
)
```

## Release artifacts

GitHub Release tag `swift-v<version>` (see `swift/VERSION`) attaches:

- `LastDBFFI.xcframework.zip`
- `SHA256SUMS`

`Package.swift` points its `binaryTarget` at that zip and embeds the checksum.
App developers never need Cargo.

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
  write_package_checksum.py       # release helper
```
