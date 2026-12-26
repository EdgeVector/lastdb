import Foundation
import LastDBUniFFI

/// Pair a fresh device before opening its node.
///
/// Create this session for an unopened home, scan or start pairing, poll until
/// the other device responds, then call ``commit(payload:fingerprint:)``.
/// The commit stores the imported seed. Open the node afterwards with the same
/// configuration.
public final class LastDBPairing: @unchecked Sendable {
    public let dataDirectory: URL
    public let seedStore: any SeedStore
    private let configuration: Configuration

    public init(_ configuration: Configuration = Configuration()) throws {
        self.configuration = configuration
        self.dataDirectory = try StoragePaths.resolve(configuration)
        self.seedStore = configuration.seedStore
    }

    /// Start a phone-shown pairing session (`LASTDB_PAIRING=1` required).
    public func start() throws -> String {
        try LastDBUniFFI.pairingStart(dataDir: dataDirectory.path)
    }

    /// Keep the secret from a node QR (`LASTDB:PAIR1/…`).
    public func scan(qr: String) throws -> PairingScan {
        try LastDBUniFFI.pairingScan(dataDir: dataDirectory.path, qr: qr)
    }

    /// Poll for a sealed export without committing. Returns nil while it is pending.
    public func poll(payload: String) throws -> PairingPreview? {
        try LastDBUniFFI.pairingPoll(dataDir: dataDirectory.path, payload: payload)
    }

    /// Commit the import and store the returned seed.
    ///
    /// If storing the seed fails, ``PairingStorageError`` carries the imported
    /// identity so the app can retry saving it. The pairing import itself cannot
    /// be repeated.
    @discardableResult
    public func commit(payload: String, fingerprint: String) throws -> PairingImported {
        Identity.lock.lock()
        defer { Identity.lock.unlock() }
        // Refuse before consuming the one-time import if this store already has an identity.
        if try seedStore.load() != nil {
            throw LastDBError.seedConflict
        }
        let imported = try LastDBUniFFI.pairingCommit(
            dataDir: dataDirectory.path,
            payload: payload,
            fingerprint: fingerprint
        )
        do {
            try seedStore.save(imported.seed)
        } catch {
            throw PairingStorageError(imported: imported, underlying: error)
        }
        return imported
    }

    /// Open the paired home using the stored seed.
    public func open() throws -> LastDB {
        var next = configuration
        next.dataDirectory = dataDirectory
        next.seed = nil
        next.allowNewHomeWithoutSeed = false
        return try LastDB.open(next)
    }

    /// Delete the one-time pairing key for this home.
    public func cancel() throws {
        try LastDBUniFFI.pairingCancel(dataDir: dataDirectory.path)
    }

    public func start() async throws -> String {
        let path = dataDirectory.path
        return try await Task.detached(priority: .userInitiated) {
            try LastDBUniFFI.pairingStart(dataDir: path)
        }.value
    }

    public func poll(payload: String) async throws -> PairingPreview? {
        let path = dataDirectory.path
        return try await Task.detached(priority: .userInitiated) {
            try LastDBUniFFI.pairingPoll(dataDir: path, payload: payload)
        }.value
    }

    @discardableResult
    public func commit(payload: String, fingerprint: String) async throws -> PairingImported {
        try await Task.detached(priority: .userInitiated) {
            try self.commitSynchronously(payload: payload, fingerprint: fingerprint)
        }.value
    }

    private func commitSynchronously(payload: String, fingerprint: String) throws -> PairingImported {
        try commit(payload: payload, fingerprint: fingerprint)
    }
}

/// The pairing import succeeded, but saving its seed failed.
/// Save ``imported``'s seed with a ``SeedStore`` before opening the home.
public struct PairingStorageError: Error, LocalizedError {
    public let imported: PairingImported
    public let underlying: Error

    public var errorDescription: String? {
        "Pairing completed, but the imported seed could not be saved: \(underlying.localizedDescription)"
    }
}
