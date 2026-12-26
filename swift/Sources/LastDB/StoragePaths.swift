import Foundation

/// Default on-disk locations for an embedded LastDB home.
public enum StoragePaths: Sendable {
    /// The Application Support location for a home, without creating it.
    /// Use this for recovery restores, which require a destination that does not exist.
    public static func defaultLocation(appSubdirectory: String = "LastDB") throws -> URL {
        guard !appSubdirectory.isEmpty,
              appSubdirectory != ".",
              appSubdirectory != "..",
              !appSubdirectory.contains("/") else {
            throw LastDBError.storage("appSubdirectory must be a single directory name")
        }
        let base = try FileManager.default.url(
            for: .applicationSupportDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
        return base.appendingPathComponent(appSubdirectory, isDirectory: true)
    }

    /// Application Support/`LastDB` on iOS and macOS.
    ///
    /// Creates the directory when it does not exist.
    public static func defaultDataDirectory(appSubdirectory: String = "LastDB") throws -> URL {
        let directory = try defaultLocation(appSubdirectory: appSubdirectory)
        try FileManager.default.createDirectory(
            at: directory,
            withIntermediateDirectories: true
        )
        return directory
    }

    static func resolve(_ configuration: Configuration) throws -> URL {
        guard let directory = configuration.dataDirectory else {
            return try defaultDataDirectory(appSubdirectory: configuration.appSubdirectory)
        }
        guard directory.isFileURL, !directory.path.isEmpty else {
            throw LastDBError.storage("dataDirectory must be a local file URL")
        }
        return directory
    }
}
