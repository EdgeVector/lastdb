import Foundation
import LastDBUniFFI

extension LastDB {
    /// Start a phone-shown pairing session (`LASTDB_PAIRING=1` required).
    public func pairingStart() throws -> String {
        try LastDBUniFFI.pairingStart(dataDir: dataDirectory.path)
    }

    /// Keep the secret from a node QR (`LASTDB:PAIR1/…`).
    public func pairingScan(qr: String) throws -> PairingScan {
        try LastDBUniFFI.pairingScan(dataDir: dataDirectory.path, qr: qr)
    }

    /// Poll for a sealed export without committing.
    public func pairingPoll(payload: String) throws -> PairingPreview? {
        try LastDBUniFFI.pairingPoll(dataDir: dataDirectory.path, payload: payload)
    }

    /// Commit the import, store the returned seed in ``seedStore``, and return the result.
    public func pairingCommit(payload: String, fingerprint: String) throws -> PairingImported {
        let imported = try LastDBUniFFI.pairingCommit(
            dataDir: dataDirectory.path,
            payload: payload,
            fingerprint: fingerprint
        )
        try seedStore.save(imported.seed)
        return imported
    }

    /// Delete the one-time pairing key for this home.
    public func pairingCancel() throws {
        try LastDBUniFFI.pairingCancel(dataDir: dataDirectory.path)
    }

    public func pairingStart() async throws -> String {
        let path = dataDirectory.path
        return try await Task.detached(priority: .userInitiated) {
            try LastDBUniFFI.pairingStart(dataDir: path)
        }.value
    }

    public func pairingCommit(payload: String, fingerprint: String) async throws -> PairingImported {
        let path = dataDirectory.path
        let store = seedStore
        return try await Task.detached(priority: .userInitiated) {
            let imported = try LastDBUniFFI.pairingCommit(
                dataDir: path,
                payload: payload,
                fingerprint: fingerprint
            )
            try store.save(imported.seed)
            return imported
        }.value
    }
}
