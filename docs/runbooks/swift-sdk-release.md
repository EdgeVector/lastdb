# Release the LastDB Swift SDK

The Swift package sources live in this repository (`Package.swift`, `swift/`).
Native code ships as `LastDBFFI.xcframework.zip` on GitHub Releases.

App developers should prefer the dedicated distribution repository
[`EdgeVector/lastdb-swift`](https://github.com/EdgeVector/lastdb-swift), which
publishes clean semver tags (`X.Y.Z`, no `swift-v` / `v` prefix) so Xcode and
Dependabot can use `from: "0.2.0"`. That package's `binaryTarget` points at the
public zip on `EdgeVector/lastdb` (the archive is not uploaded twice).

Workflows:

- `.github/workflows/swift-sdk.yml` — PR / main validation (layout + XCFramework)
- `.github/workflows/swift-sdk-release.yml` — publish `swift-v*` on this repo and
  mirror `X.Y.Z` to `lastdb-swift`
- `.github/workflows/stable-release.yml` — on a stable LastDB release `vX.Y.Z`,
  build the XCFramework for that source commit, attach it to the release, and
  mirror clean tag `X.Y.Z` to `lastdb-swift` (main only; PR preview runs a
  layout check, not the macOS build)

## Publish a Swift SDK version from this repo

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
   in `Package.swift`, and creates the tag `swift-v<version>` at that commit.
   The workflow does not push to `main`.
5. Creates a draft release, uploads `LastDBFFI.xcframework.zip` and
   `SHA256SUMS`, and publishes it. The Swift release does not replace the
   repository's latest release.
6. Checks out the release tag, downloads the binary through SwiftPM, and builds
   the consumer again.
7. Mirrors a clean package + annotated tag `<version>` to
   `EdgeVector/lastdb-swift` via `scripts/swift/publish_swift_repo.py`
   (GitHub Git Data API, no git clone; `environment: node-release`, token
   `secrets.SWIFT_SDK_REPO_TOKEN || secrets.GH_PAT`).

Pull requests run only the layout check in this workflow.

## Stable LastDB release mirror

When `stable-release.yml` publishes LastDB `vX.Y.Z` on main, the `swift-sdk`
job (macOS, `environment: node-release`):

1. Builds `LastDBFFI.xcframework` from the exact release `source` commit.
2. Creates the matching `vX.Y.Z` release on `EdgeVector/lastdb` at that commit
   and attaches `LastDBFFI.xcframework.zip` (+ `SHA256SUMS`). The stable daemon
   release itself is published in `EdgeVector/homebrew-lastdb`. A retry reuses
   the existing Swift archive.
3. Builds a consumer against the generated standalone package, which downloads
   the release asset through SwiftPM.
4. Publishes clean tag `X.Y.Z` to `EdgeVector/lastdb-swift`, with
   `Package.swift` pointing at
   `https://github.com/EdgeVector/lastdb/releases/download/vX.Y.Z/LastDBFFI.xcframework.zip`.

Both workflows publish into the same version sequence on
`EdgeVector/lastdb-swift`. A new release must have a higher version than the
one on that repository's `main`. After a stable release `0.24.x`, a separate
Swift SDK release therefore needs a higher `swift/VERSION`. Retrying an
existing matching tag does not move `main`.

PR previews of `stable-release.yml` do not build the XCFramework. They only
run the Swift layout / script syntax check when the workflow is in the PR.

## Secret for `EdgeVector/lastdb-swift`

Store one of these on the `node-release` environment (or repository secrets):

| Secret | Purpose |
| --- | --- |
| `SWIFT_SDK_REPO_TOKEN` (preferred) | Fine-scoped PAT or GitHub App token that can push to `EdgeVector/lastdb-swift` |
| `GH_PAT` | Existing org PAT used by other release jobs; acceptable fallback |

Create the public repository `EdgeVector/lastdb-swift` before the first
publication. A fine-grained personal access token limited to that repository
needs **Contents: Read and write** (GitHub also grants **Metadata: Read-only**).
This allows updating `main`, creating annotated tags, and creating releases.
If branch or tag protection rules apply, allow this token to push.

The token does not need write access to attach assets on `EdgeVector/lastdb`;
that uses `github.token` in the publishing workflows. The stable workflow uses
the existing `NIGHTLY_TAG_TOKEN || GH_PAT` to create the matching tag on
`EdgeVector/lastdb`, or `github.token` if neither is set.

## Retry

An existing published `swift-v*` release keeps its assets. A rerun verifies its
checksum and rebuilds the published package. To change a published SDK, bump
the version.

If a run stops after creating the tag but before publishing the release, a
rerun can continue only when the rebuilt archive has the same checksum.
Otherwise, inspect the tag and any draft release. A maintainer can remove that
unpublished tag and draft, or publish a new version.

The `lastdb-swift` mirror is idempotent for an existing tag whose package tree
matches.

## App developers

```swift
dependencies: [
    .package(url: "https://github.com/EdgeVector/lastdb-swift", from: "0.2.0"),
],
```

```swift
import LastDB

let db = try await LastDBNode.open(Configuration())
```

See `swift/README.md`.
