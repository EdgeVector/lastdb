// swift-tools-version: 5.9
import Foundation
import PackageDescription

/// Swift SDK semver. Keep in sync with `swift/VERSION`.
let version = "0.1.17"

/// SHA-256 of `LastDBFFI.xcframework.zip` attached to the `swift-v<version>`
/// GitHub release. The release workflow rewrites this constant. A local
/// `swift/LastDBFFI.xcframework` always wins when present (CI and developers
/// who ran `scripts/swift/build_xcframework.sh`).
let releaseChecksum = "0000000000000000000000000000000000000000000000000000000000000000"

let packageRoot = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
let localFramework = packageRoot.appendingPathComponent("swift/LastDBFFI.xcframework")
let useLocalFramework = FileManager.default.fileExists(atPath: localFramework.path)

let ffiBinaryTarget: Target
if useLocalFramework {
    ffiBinaryTarget = .binaryTarget(
        name: "LastDBFFI",
        path: "swift/LastDBFFI.xcframework"
    )
} else {
    ffiBinaryTarget = .binaryTarget(
        name: "LastDBFFI",
        url:
            "https://github.com/EdgeVector/lastdb/releases/download/swift-v\(version)/LastDBFFI.xcframework.zip",
        checksum: releaseChecksum
    )
}

let package = Package(
    name: "LastDB",
    platforms: [
        .iOS(.v17),
        .macOS(.v14),
    ],
    products: [
        .library(name: "LastDB", targets: ["LastDB"]),
    ],
    targets: [
        ffiBinaryTarget,
        .target(
            name: "LastDBUniFFI",
            dependencies: ["LastDBFFI"],
            path: "swift/Sources/LastDBUniFFI",
            linkerSettings: [
                .linkedFramework("SystemConfiguration"),
                .linkedFramework("Security"),
            ]
        ),
        .target(
            name: "LastDB",
            dependencies: ["LastDBUniFFI"],
            path: "swift/Sources/LastDB",
            linkerSettings: [
                .linkedFramework("Security"),
            ]
        ),
    ]
)
