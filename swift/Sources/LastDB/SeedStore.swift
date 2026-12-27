import Foundation
import Security

/// Stores the 32-byte node seed the host owns. The embedded node never writes
/// `identity.key`; the app (or this SDK) keeps the seed and passes it to
/// ``Node/openWithSeed(dataDir:relayUrl:seed:)``.
public protocol SeedStore: Sendable {
    func load() throws -> Data?
    func save(_ seed: Data) throws
    func delete() throws
}

/// In-memory seed store for tests and custom key storage.
public final class MemorySeedStore: SeedStore, @unchecked Sendable {
    private let lock = NSLock()
    private var seed: Data?

    public init(seed: Data? = nil) {
        self.seed = seed
    }

    public func load() throws -> Data? {
        lock.lock()
        defer { lock.unlock() }
        return seed
    }

    public func save(_ seed: Data) throws {
        guard seed.count == 32 else {
            throw LastDBError.invalidSeedLength(seed.count)
        }
        lock.lock()
        self.seed = seed
        lock.unlock()
    }

    public func delete() throws {
        lock.lock()
        seed = nil
        lock.unlock()
    }
}

/// Keychain accessibility for ``KeychainSeedStore``.
///
/// Both cases are device-only (no iCloud Keychain sync).
public enum KeychainAccessibility: Sendable, Equatable {
    /// Readable only while the device is unlocked.
    case whenUnlockedThisDeviceOnly
    /// Readable after the first unlock following boot (survives lock).
    case afterFirstUnlockThisDeviceOnly

    var secAttr: CFString {
        switch self {
        case .whenUnlockedThisDeviceOnly:
            return kSecAttrAccessibleWhenUnlockedThisDeviceOnly
        case .afterFirstUnlockThisDeviceOnly:
            return kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly
        }
    }
}

/// Device-only Keychain seed store.
///
/// Opening a node that already has a seed never rewrites the Keychain item.
/// ``save(_:)`` also leaves an identical existing item untouched.
public struct KeychainSeedStore: SeedStore {
    public var service: String
    public var account: String
    public var accessibility: KeychainAccessibility

    public init(
        service: String = "com.edgevector.lastdb.node-seed",
        account: String = "node-seed",
        accessibility: KeychainAccessibility = .whenUnlockedThisDeviceOnly
    ) {
        self.service = service
        self.account = account
        self.accessibility = accessibility
    }

    public func load() throws -> Data? {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
            kSecReturnData as String: true,
            kSecMatchLimit as String: kSecMatchLimitOne,
        ]
        var item: CFTypeRef?
        let status = SecItemCopyMatching(query as CFDictionary, &item)
        if status == errSecItemNotFound {
            return nil
        }
        guard status == errSecSuccess else {
            throw LastDBError.keychain("SecItemCopyMatching failed (\(status))")
        }
        guard let data = item as? Data else {
            throw LastDBError.keychain("Keychain item was not Data")
        }
        return data
    }

    public func save(_ seed: Data) throws {
        try Identity.validate(seed)
        // Never rewrite an existing item that already holds this seed.
        if let existing = try load(), existing == seed {
            return
        }
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
            kSecAttrSynchronizable as String: false,
        ]
        let attributes: [String: Any] = [
            kSecValueData as String: seed,
            kSecAttrAccessible as String: accessibility.secAttr,
        ]
        let updated = SecItemUpdate(query as CFDictionary, attributes as CFDictionary)
        if updated == errSecSuccess {
            return
        }
        guard updated == errSecItemNotFound else {
            throw LastDBError.keychain("SecItemUpdate failed (\(updated))")
        }
        let item = query.merging(attributes) { _, new in new }
        let status = SecItemAdd(item as CFDictionary, nil)
        guard status == errSecSuccess else {
            throw LastDBError.keychain("SecItemAdd failed (\(status))")
        }
    }

    public func delete() throws {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: account,
        ]
        let status = SecItemDelete(query as CFDictionary)
        guard status == errSecSuccess || status == errSecItemNotFound else {
            throw LastDBError.keychain("SecItemDelete failed (\(status))")
        }
    }
}
