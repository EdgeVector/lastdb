import Foundation
import LastDBUniFFI

/// Errors raised by the thin LastDB Swift SDK (Keychain, paths, validation).
/// Node failures surface as ``FfiError`` from the UniFFI layer.
public enum LastDBError: Error, LocalizedError, Equatable, Sendable {
    case invalidSeedLength(Int)
    case missingSeed
    case seedConflict
    case keychain(String)
    case storage(String)

    public var errorDescription: String? {
        switch self {
        case let .invalidSeedLength(count):
            return "Node seed must be 32 bytes, got \(count)"
        case .missingSeed:
            return "No node seed is available in the configured seed store"
        case .seedConflict:
            return "The seed store already contains a different node seed"
        case let .keychain(message):
            return "Keychain: \(message)"
        case let .storage(message):
            return "Storage: \(message)"
        }
    }
}

extension FfiError {
    /// Human-readable node message when the failure came from the embedded node.
    public var nodeMessage: String? {
        if case let .Node(message) = self {
            return message
        }
        return nil
    }
}
