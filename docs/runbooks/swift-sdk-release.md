# Release the LastDB Swift SDK

The Swift package lives in this repository (`Package.swift`, `swift/`).
Native code ships as `LastDBFFI.xcframework.zip` on a GitHub Release tagged
`swift-v<version>`, where `<version>` is `swift/VERSION`.

Workflow: `.github/workflows/swift-sdk-release.yml`.
PR validation: `.github/workflows/swift-sdk.yml`.

## Publish

1. Set `swift/VERSION` (semver) and `let version = "…"` in `Package.swift` to
   the same value.
2. Merge to `main`. A push to `main` that changes `swift/VERSION` starts the
   release automatically.
3. To publish manually, including the first release after this workflow lands,
   run **Swift SDK release** from `main` with `publish=true`.

The workflow:

1. Builds a release `LastDBFFI.xcframework` for iOS devices, iOS simulators,
   and Apple Silicon Macs, and checks that the committed bindings match.
2. Zips the XCFramework and records its SHA-256.
3. Unpacks the archive and builds and links a consumer on macOS, and builds the
   package for the iOS simulator.
4. Creates a commit on top of the source commit that changes only the checksum
   in `Package.swift`, and creates the tags `swift-v<version>` and `<version>` at that commit.
   Swift Package Manager reads the version from the second one.
   The workflow does not push to `main`.
5. Creates a draft release, uploads `LastDBFFI.xcframework.zip` and
   `SHA256SUMS`, and publishes it. The Swift release does not replace the
   repository's latest release.
6. Checks out the release tag, downloads the binary through SwiftPM, and builds
   the consumer again.

Pull requests run only the layout check in this workflow.

## Retry

An existing published release keeps its assets. A rerun verifies its checksum,
adds the `<version>` tag when it is missing, and rebuilds the published package. To change a published SDK, bump the version.

If a run stops after creating the tag but before publishing the release, a
rerun can continue only when the rebuilt archive has the same checksum.
Otherwise, inspect the tag and any draft release. A maintainer can remove that
unpublished tag and draft, or publish a new version.

## App developers

Depend on the package by version (`0.1.18` or later) and `import LastDB`.
See `swift/README.md`.
