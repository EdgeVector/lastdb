import Foundation

/// Default on-disk locations for an embedded LastDB home.
public enum StoragePaths: Sendable {
    /// Application Support/`LastDB` on macOS; Documents/`LastDB` on iOS.
    ///
    /// Creates the directory when it does not exist.
    public static func defaultDataDirectory(appSubdirectory: String = "LastDB") throws -> URL {
        #if os(iOS) || os(tvOS) || os(watchOS)
        let base = try FileManager.default.url(
            for: .documentDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
        #else
        let base = try FileManager.default.url(
            for: .applicationSupportDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
        #endif
        let directory = base.appendingPathComponent(appSubdirectory, isDirectory: true)
        try FileManager.default.createDirectory(
            at: directory,
            withIntermediateDirectories: true
        )
        return directory
    }
}
