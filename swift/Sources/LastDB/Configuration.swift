import Foundation

/// Options for opening an embedded LastDB node through the Swift SDK.
public struct Configuration: Sendable {
    /// Home directory. When `nil`, uses ``StoragePaths/defaultDataDirectory(appSubdirectory:)``.
    public var dataDirectory: URL?

    /// Subdirectory name under the platform default when `dataDirectory` is nil.
    public var appSubdirectory: String

    /// Relay URL for this node (`https://` or loopback `http://`). `nil` leaves relay unset.
    public var relayURL: String?

    /// Seed store used when `seed` is nil. Defaults to a device-only Keychain item.
    public var seedStore: any SeedStore

    /// Injected 32-byte seed. When set, it is used for `openWithSeed` and optionally persisted.
    public var seed: Data?

    /// When true and `seed` is set, write that seed into `seedStore` after a successful open.
    public var persistInjectedSeed: Bool

    /// When true, open without a seed if the store is empty (a brand-new home).
    /// When false, a missing seed raises ``LastDBError/missingSeed``.
    public var allowNewHomeWithoutSeed: Bool

    public init(
        dataDirectory: URL? = nil,
        appSubdirectory: String = "LastDB",
        relayURL: String? = nil,
        seedStore: any SeedStore = KeychainSeedStore(),
        seed: Data? = nil,
        persistInjectedSeed: Bool = true,
        allowNewHomeWithoutSeed: Bool = true
    ) {
        self.dataDirectory = dataDirectory
        self.appSubdirectory = appSubdirectory
        self.relayURL = relayURL
        self.seedStore = seedStore
        self.seed = seed
        self.persistInjectedSeed = persistInjectedSeed
        self.allowNewHomeWithoutSeed = allowNewHomeWithoutSeed
    }
}
