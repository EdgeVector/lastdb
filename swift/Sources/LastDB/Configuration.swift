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
    /// Use a separate store for each custom home that has its own identity.
    public var seedStore: any SeedStore

    /// Injected 32-byte seed. When set, it is used for `openWithSeed` and optionally persisted.
    public var seed: Data?

    /// When true and `seed` is set, write that seed into `seedStore` after opening succeeds.
    public var persistInjectedSeed: Bool

    /// When true, generate and store a seed if a new home has none.
    /// When false, a missing seed raises ``LastDBError/missingSeed``.
    public var allowGenerate: Bool

    public init(
        dataDirectory: URL? = nil,
        appSubdirectory: String = "LastDB",
        relayURL: String? = nil,
        seedStore: (any SeedStore)? = nil,
        seed: Data? = nil,
        persistInjectedSeed: Bool = true,
        allowGenerate: Bool = true,
        keychainService: String? = nil,
        keychainAccount: String? = nil,
        keychainAccessibility: KeychainAccessibility = .whenUnlockedThisDeviceOnly
    ) {
        self.dataDirectory = dataDirectory
        self.appSubdirectory = appSubdirectory
        self.relayURL = relayURL
        self.seedStore = seedStore ?? KeychainSeedStore(
            service: keychainService ?? "com.edgevector.lastdb.node-seed",
            account: keychainAccount
                ?? (appSubdirectory == "LastDB" ? "node-seed" : "node-seed:\(appSubdirectory)"),
            accessibility: keychainAccessibility
        )
        self.seed = seed
        self.persistInjectedSeed = persistInjectedSeed
        self.allowGenerate = allowGenerate
    }
}
