import Foundation
import LastDBUniFFI

/// Thin, idiomatic wrapper around the UniFFI ``Node``.
///
/// Apps that need a raw call can use ``node`` directly. Every method here maps
/// 1:1 onto `lastdb_ffi` — nothing is invented.
public final class LastDB: @unchecked Sendable {
    /// The underlying UniFFI node. Prefer the helpers on this type when they exist.
    public let node: Node

    /// Resolved home directory for this open node.
    public let dataDirectory: URL

    /// Seed store used for this session (Keychain by default).
    public let seedStore: any SeedStore

    private init(node: Node, dataDirectory: URL, seedStore: any SeedStore) {
        self.node = node
        self.dataDirectory = dataDirectory
        self.seedStore = seedStore
    }

    /// Open an embedded node with Keychain seed management and a sandbox path.
    public static func open(_ configuration: Configuration = Configuration()) throws -> LastDB {
        let directory = try configuration.dataDirectory
            ?? StoragePaths.defaultDataDirectory(appSubdirectory: configuration.appSubdirectory)
        let path = directory.path
        let store = configuration.seedStore

        if let injected = configuration.seed {
            guard injected.count == 32 else {
                throw LastDBError.invalidSeedLength(injected.count)
            }
            let node = try Node.openWithSeed(
                dataDir: path,
                relayUrl: configuration.relayURL,
                seed: injected
            )
            if configuration.persistInjectedSeed {
                do {
                    try store.save(injected)
                } catch {
                    try? node.close()
                    throw error
                }
            }
            return LastDB(node: node, dataDirectory: directory, seedStore: store)
        }

        if let stored = try store.load() {
            guard stored.count == 32 else {
                throw LastDBError.invalidSeedLength(stored.count)
            }
            let node = try Node.openWithSeed(
                dataDir: path,
                relayUrl: configuration.relayURL,
                seed: stored
            )
            return LastDB(node: node, dataDirectory: directory, seedStore: store)
        }

        guard configuration.allowNewHomeWithoutSeed else {
            throw LastDBError.missingSeed
        }
        let node = try Node.open(dataDir: path, relayUrl: configuration.relayURL)
        return LastDB(node: node, dataDirectory: directory, seedStore: store)
    }

    /// Persist a 32-byte seed (for example after pairing) and keep it for the next open.
    public func saveSeed(_ seed: Data) throws {
        try seedStore.save(seed)
    }

    // MARK: - Lifecycle / sync

    public func close() throws { try node.close() }
    public func syncTick() throws { try node.syncTick() }
    public func syncChanged() throws -> [String] { try node.syncChanged() }
    public func catchUpInProcess() throws { try node.catchUpInProcess() }
    public func spoolPending() throws -> Bool { try node.spoolPending() }

    public func close() async throws {
        let node = self.node
        try await Task.detached(priority: .userInitiated) { try node.close() }.value
    }

    public func syncTick() async throws {
        let node = self.node
        try await Task.detached(priority: .userInitiated) { try node.syncTick() }.value
    }

    public func syncChanged() async throws -> [String] {
        let node = self.node
        return try await Task.detached(priority: .userInitiated) {
            try node.syncChanged()
        }.value
    }

    public func catchUpInProcess() async throws {
        let node = self.node
        try await Task.detached(priority: .userInitiated) {
            try node.catchUpInProcess()
        }.value
    }

    // MARK: - Identity / recovery

    public func recoveryPhrase() throws -> String { try node.recoveryPhrase() }
    public func confirmRecoveryPhrase() throws { try node.confirmRecoveryPhrase() }
    public func nodeKey() throws -> String { try node.nodeKey() }
    public func deviceId() throws -> String { try node.deviceId() }

    public func recoveryPhrase() async throws -> String {
        let node = self.node
        return try await Task.detached(priority: .userInitiated) {
            try node.recoveryPhrase()
        }.value
    }

    public func confirmRecoveryPhrase() async throws {
        let node = self.node
        try await Task.detached(priority: .userInitiated) {
            try node.confirmRecoveryPhrase()
        }.value
    }

    // MARK: - Databases / simple namespace API

    public func createDatabase(name: String, setup: Data) throws -> DatabaseInfo {
        try node.createDatabase(name: name, setup: setup)
    }

    public func listDatabases() throws -> [DatabaseInfo] { try node.listDatabases() }

    public func put(namespace: String, key: String, body: String) throws {
        try node.put(namespace: namespace, key: key, body: body)
    }

    public func get(namespace: String, key: String) throws -> String? {
        try node.get(namespace: namespace, key: key)
    }

    public func list(namespace: String) throws -> [String] {
        try node.list(namespace: namespace)
    }

    // MARK: - Cloud / sharing (pass-through)

    public func connectCloud() throws { try node.connectCloud() }
    public func connectDev() throws { try node.connectDev() }

    public func connectCloud() async throws {
        let node = self.node
        try await Task.detached(priority: .userInitiated) { try node.connectCloud() }.value
    }

    public func connectDev() async throws {
        let node = self.node
        try await Task.detached(priority: .userInitiated) { try node.connectDev() }.value
    }

    public func shareLink(database: String) throws -> String {
        try node.shareLink(database: database)
    }

    public func acceptLink(link: String, name: String) throws -> DatabaseInfo {
        try node.acceptLink(link: link, name: name)
    }

    public func grant(
        database: String,
        granteeNodeKey: String,
        role: String,
        periodMs: UInt64
    ) throws -> SignedGrant {
        try node.grant(
            database: database,
            granteeNodeKey: granteeNodeKey,
            role: role,
            periodMs: periodMs
        )
    }

    public func grantRenewing(
        database: String,
        granteeNodeKey: String,
        role: String,
        periodMs: UInt64,
        renewUntilMs: UInt64
    ) throws -> SignedGrant {
        try node.grantRenewing(
            database: database,
            granteeNodeKey: granteeNodeKey,
            role: role,
            periodMs: periodMs,
            renewUntilMs: renewUntilMs
        )
    }

    public func removeMember(database: String, grantee: String) throws -> SignedGrant {
        try node.removeMember(database: database, grantee: grantee)
    }

    public func grants(database: String) throws -> ListedGrants {
        try node.grants(database: database)
    }

    public func databaseRole(database: String) throws -> String? {
        try node.databaseRole(database: database)
    }
}

/// Free functions from `lastdb_ffi` that are not methods on ``Node``.
public enum LastDBRestore {
    /// Restore `databaseIds` into a fresh home from a recovery phrase.
    public static func fromRecoveryPhrase(
        phrase: String,
        destination: URL,
        relayURL: String,
        databaseIds: [String]
    ) throws {
        try restoreFromRecoveryPhrase(
            phrase: phrase,
            destination: destination.path,
            relayUrl: relayURL,
            databaseIds: databaseIds
        )
    }

    public static func fromRecoveryPhrase(
        phrase: String,
        destination: URL,
        relayURL: String,
        databaseIds: [String]
    ) async throws {
        let path = destination.path
        try await Task.detached(priority: .userInitiated) {
            try restoreFromRecoveryPhrase(
                phrase: phrase,
                destination: path,
                relayUrl: relayURL,
                databaseIds: databaseIds
            )
        }.value
    }
}
