# Release the LastDB Swift SDK

The Swift package lives in this repository (`Package.swift`, `swift/`).
Native code ships as `LastDBFFI.xcframework.zip` on a GitHub Release tagged
`swift-v<version>` where `<version>` is `swift/VERSION`.

Workflow: `.github/workflows/swift-sdk-release.yml`.
PR validation (XCFramework + `swift build`): `.github/workflows/swift-sdk.yml`.

## Version

1. Bump `swift/VERSION` (semver).
2. Set `let version = "…"` in `Package.swift` to the same value.
3. Merge to `main`.

## Publish

From `main`, run **Swift SDK release** → workflow_dispatch with `publish=true`.

The job:

1. Builds a release `LastDBFFI.xcframework` (iOS device, iOS simulator, macOS arm64).
2. Zips it and records SHA-256.
3. Creates tag `swift-v<version>` when missing.
4. Creates a GitHub Release and attaches `LastDBFFI.xcframework.zip` + `SHA256SUMS`.

Then commit the checksum into `Package.swift` on `main` (so the next clone resolves
without a local XCFramework):

```bash
gh release download "swift-v$(tr -d '[:space:]' < swift/VERSION)" \
  -p 'LastDBFFI.xcframework.zip' -D /tmp/lastdb-swift
python3 scripts/swift/write_package_checksum.py /tmp/lastdb-swift/LastDBFFI.xcframework.zip
git add Package.swift && git commit -m "Swift SDK: LastDBFFI release checksum"
```

If the tag was created before the checksum commit, move the tag to the checksum
commit (owner only) or bump the Swift SDK version and publish again.

A push of tag `swift-v*` runs the same publish path.

## App developers

Pin the package at revision `swift-v<version>` and `import LastDB`.
See `swift/README.md`.
