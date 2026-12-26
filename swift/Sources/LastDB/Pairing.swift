import Foundation
import LastDBUniFFI

extension LastDB {
    /// Resolve the home used for pairing before a node is open.
    private static func pairingHome(
        _ configuration: Configuration
    ) throws -> (path: String, store: any SeedStore) {
        let directory = try configuration.dataDirectory
            ?? StoragePaths.defaultDataDirectory(
                appSubdirectory: configuration.appSubdirectory
            )
        return (directory.path, configuration.seedStore)
    }

    /// Start a phone-shown pairing session (`LASTDB_PAIRING=1` required).
    ///
    /// Call this on an unopened home. Pairing commit needs the exclusive home
    /// lock, which an open ``LastDB`` holds until the node is dropped.
    public static func pairingStart(
        configuration: Configuration = Configuration()
    ) throws -> String {
        let home = try pairingHome(configuration)
        return try LastDBUniFFI.pairingStart(dataDir: home.path)
    }

    /// Keep the secret from a node QR (`LASTDB:PAIR1/…`).
    public static func pairingScan(
        qr: String,
        configuration: Configuration = Configuration()
    ) throws -> PairingScan {
        let home = try pairingHome(configuration)
        return try LastDBUniFFI.pairingScan(dataDir: home.path, qr: qr)
    }

    /// Poll for a sealed export without committing.
    public static func pairingPoll(
        payload: String,
        configuration: Configuration = Configuration()
    ) throws -> PairingPreview? {
        let home = try pairingHome(configuration)
        return try LastDBUniFFI.pairingPoll(dataDir: home.path, payload: payload)
    }

    /// Commit the import, store the returned seed in `configuration.seedStore`,
    /// and return the result. Open ``LastDB`` only after this succeeds.
    public static func pairingCommit(
        payload: String,
        fingerprint: String,
        configuration: Configuration = Configuration()
    ) throws -> PairingImported {
        let home = try pairingHome(configuration)
        let imported = try LastDBUniFFI.pairingCommit(
            dataDir: home.path,
            payload: payload,
            fingerprint: fingerprint
        )
        try home.store.save(imported.seed)
        return imported
    }

    /// Delete the one-time pairing key for this home.
    public static func pairingCancel(
        configuration: Configuration = Configuration()
    ) throws {
        let home = try pairingHome(configuration)
        try LastDBUniFFI.pairingCancel(dataDir: home.path)
    }

    public static func pairingStart(
        configuration: Configuration = Configuration()
    ) async throws -> String {
        let home = try pairingHome(configuration)
        return try await Task.detached(priority: .userInitiated) {
            try LastDBUniFFI.pairingStart(dataDir: home.path)
        }.value
    }

    public static func pairingCommit(
        payload: String,
        fingerprint: String,
        configuration: Configuration = Configuration()
    ) async throws -> PairingImported {
        let home = try pairingHome(configuration)
        return try await Task.detached(priority: .userInitiated) {
            let imported = try LastDBUniFFI.pairingCommit(
                dataDir: home.path,
                payload: payload,
                fingerprint: fingerprint
            )
            try home.store.save(imported.seed)
            return imported
        }.value
    }
}
