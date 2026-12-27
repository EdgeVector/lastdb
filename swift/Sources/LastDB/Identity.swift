import Darwin
import Foundation
import LastDBUniFFI
import Security

/// Serializes identity creation, pairing commits, and opening within this process.
enum Identity {
    static let lock = NSRecursiveLock()

    static func validate(_ seed: Data) throws {
        guard seed.count == 32 else {
            throw LastDBError.invalidSeedLength(seed.count)
        }
    }

    static func exists(_ url: URL) throws -> Bool {
        var info = stat()
        if lstat(url.path, &info) == 0 {
            return true
        }
        let code = errno
        if code == ENOENT {
            return false
        }
        throw LastDBError.storage("Cannot inspect \(url.lastPathComponent) (errno \(code))")
    }

    static func identityFile(_ directory: URL) -> URL {
        directory.appendingPathComponent("identity.key")
    }

    /// Read the identity left by a recovery restore or an earlier file-based home.
    static func readFile(_ directory: URL) throws -> Data? {
        let url = identityFile(directory)
        let fd = Darwin.open(url.path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC)
        if fd < 0 {
            let code = errno
            if code == ENOENT {
                return nil
            }
            throw LastDBError.storage("Cannot read identity.key (errno \(code))")
        }
        let handle = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
        defer { try? handle.close() }
        var info = stat()
        guard fstat(fd, &info) == 0,
              (info.st_mode & S_IFMT) == S_IFREG,
              info.st_size == 32 else {
            throw LastDBError.storage("identity.key must be a regular file containing 32 bytes")
        }
        let data = try handle.read(upToCount: 33) ?? Data()
        try validate(data)
        return data
    }

    static func hasExistingData(_ directory: URL) throws -> Bool {
        let registry = directory.appendingPathComponent("databases/registry.json")
        let device = directory.appendingPathComponent("log-sync/device-id")
        let pairing = directory.appendingPathComponent("log-sync/pairing-session")
        if try exists(registry) { return true }
        if try exists(device) { return true }
        return try exists(pairing)
    }

    static func generate() throws -> Data {
        var bytes = [UInt8](repeating: 0, count: 32)
        let status = SecRandomCopyBytes(kSecRandomDefault, bytes.count, &bytes)
        guard status == errSecSuccess else {
            throw LastDBError.keychain("SecRandomCopyBytes failed (\(status))")
        }
        defer {
            for index in bytes.indices {
                bytes[index] = 0
            }
        }
        return Data(bytes)
    }

    static func open(_ configuration: Configuration) throws -> LastDB {
        lock.lock()
        defer { lock.unlock() }
        let directory = try StoragePaths.resolve(configuration)
        let store = configuration.seedStore
        let fileSeed = try readFile(directory)

        func openSeed(_ seed: Data) throws -> Node {
            try validate(seed)
            if let readOrigin = configuration.directR2ReadOrigin {
                return try Node.openWithSeedDirectR2(
                    dataDir: directory.path,
                    relayUrl: configuration.relayURL,
                    seed: seed,
                    config: DirectR2DevConfig(readOrigin: readOrigin)
                )
            }
            return try Node.openWithSeed(
                dataDir: directory.path,
                relayUrl: configuration.relayURL,
                seed: seed
            )
        }

        func finish(_ node: Node, persist: Data?) throws -> LastDB {
            do {
                if let persist = persist {
                    try store.save(persist)
                }
                if persist != nil || configuration.seed == nil {
                    if fileSeed != nil {
                        try FileManager.default.removeItem(at: identityFile(directory))
                    }
                }
            } catch {
                try? node.close()
                throw error
            }
            return LastDB(node: node, dataDirectory: directory, seedStore: store)
        }

        if let injected = configuration.seed {
            try validate(injected)
            if configuration.persistInjectedSeed {
                if let stored = try store.load(), stored != injected {
                    throw LastDBError.seedConflict
                }
            }
            let node = try openSeed(injected)
            return try finish(
                node,
                persist: configuration.persistInjectedSeed ? injected : nil
            )
        }

        if let stored = try store.load() {
            try validate(stored)
            if let fileSeed = fileSeed, fileSeed != stored {
                throw LastDBError.seedConflict
            }
            let node = try openSeed(stored)
            return try finish(node, persist: nil)
        }

        // A restored home contains identity.key. Move that identity into the seed store.
        if let fileSeed = fileSeed {
            let node = try openSeed(fileSeed)
            return try finish(node, persist: fileSeed)
        }

        guard configuration.allowNewHomeWithoutSeed else {
            throw LastDBError.missingSeed
        }
        if try hasExistingData(directory) {
            throw LastDBError.missingSeed
        }

        let seed = try generate()
        // Persist first so a crash cannot leave a database whose seed was lost.
        try store.save(seed)
        do {
            let node = try openSeed(seed)
            return LastDB(node: node, dataDirectory: directory, seedStore: store)
        } catch {
            if let existing = try? hasExistingData(directory), !existing {
                try? store.delete()
            }
            throw error
        }
    }
}
