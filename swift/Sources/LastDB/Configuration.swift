import Foundation

/// Options for opening an embedded LastDB node through the Swift SDK.
public struct Configuration: Sendable {
    /// Home directory. When `nil`, uses ``StoragePaths/defaultDataDirectory(appSubdirectory:)``.
    public var dataDirectory: URL?

    /// Subdirectory name under the platform default when `dataDirectory` is nil.
    public var appSubdirectory: String

    /// Relay URL for this node (`https://` or loopback `http://`). `nil` leaves relay unset.
    public var relayURL: String?

    /// Dedicated HTTPS DEV direct-R2 read origin (`direct_r2_read_origin`).
    /// When set, open uses the direct-R2 constructors (requires an XCFramework built with
    /// `direct-r2-dev`). When `nil`, an approved DEV build still enables Direct Sync
    /// automatically for a fresh DEV home, using the DEV profile's read origin.
    public var directR2ReadOrigin: String?

    /// Seed store used when `seed` is nil. Defaults to a device-only Keychain item.
    /// Use a separate store for each custom home that has its own identity.
    public var seedStore: any SeedStore

    /// Injected 32-byte seed. When set, it is used for `openWithSeed` and optionally persisted.
    public var seed: Data?

    /// When true and `seed` is set, write that seed into `seedStore` after opening succeeds.
    public var persistInjectedSeed: Bool

    /// When true, generate and store a seed if a new home has none.
    /// When false, a missing seed raises ``LastDBError/missingSeed``.
    public var allowNewHomeWithoutSeed: Bool

    public init(
        dataDirectory: URL? = nil,
        appSubdirectory: String = "LastDB",
        relayURL: String? = nil,
        directR2ReadOrigin: String? = nil,
        seedStore: (any SeedStore)? = nil,
        seed: Data? = nil,
        persistInjectedSeed: Bool = true,
        allowNewHomeWithoutSeed: Bool = true
    ) {
        self.dataDirectory = dataDirectory
        self.appSubdirectory = appSubdirectory
        self.relayURL = relayURL
        self.directR2ReadOrigin = directR2ReadOrigin
        self.seedStore = seedStore ?? KeychainSeedStore(
            account: appSubdirectory == "LastDB" ? "node-seed" : "node-seed:\(appSubdirectory)"
        )
        self.seed = seed
        self.persistInjectedSeed = persistInjectedSeed
        self.allowNewHomeWithoutSeed = allowNewHomeWithoutSeed
    }
}
