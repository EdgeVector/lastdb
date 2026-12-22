# Release the app SDKs

The TypeScript SDK `@lastdb/app-sdk` (`lastdb_app_sdk/`) goes to the public npm registry.
The Rust SDK `lastdb_app_client` (`lastdb_app_client/`) goes to crates.io, after the contract crate
`lastdb_api` (`contracts/lastdb_api/`) that it depends on. `openapi_emit` and `lastdb_api_openapi`
are unpublished generators. On a contract change both SDKs and `lastdb_api`
ship together at one fresh version.
Workflow: `.github/workflows/sdk-release.yml`. Package check: `scripts/release/sdk_package_check.py`.

The SDKs speak exactly one `app_api_version` and carry no supported range.
`Client.checkVersion` /
`check_version` refuses a node whose `app_api_version` differs; administrative methods
separately require the matching owner `api_version` except for health and
version discovery. The SDKs have their own semver, apart from `APP_API_VERSION`
(decision-2026-12-15-pre-freeze-contract-fixes-all-approved, D4): a rise of the app or the
owner API version is a new major, any other contract change is a new minor, and a breaking
change of the Rust types alone (6.0.0 made every contract type `#[non_exhaustive]`) is chosen
by hand as a new major. Both clients use
the app and owner OpenAPI documents. A change to either document or the shared
Rust contract source requires a release, even for a new error code within the
same API version. CI exercises both the generated clients and a fixed pair of
published clients against the candidate node. Apps can keep their existing pin
when they use only the operations covered by the frozen contract.

## One time, by the owner

The workflow cannot create accounts, scopes or tokens. Someone with the owner's npm and crates.io login does this once.

1. On npmjs.com create the organisation (or user) `lastdb`, so the scope `@lastdb` is yours. Check with
   `https://www.npmjs.com/org/lastdb`. A free organisation can publish public packages.
2. Authenticate the workflow with npm **trusted publishing only** (OIDC, no secret). The package must
   exist first; for the first version, publish from the GitHub release tarball after checking its
   `SHA256SUMS` (for 0.27.0 that was
   `npm publish ./lastdb-app-sdk-0.27.0.tgz --access public --provenance=false` while logged in as an
   owner of `@lastdb`). Then open the package settings on npmjs.com → Trusted Publisher → GitHub Actions,
   and enter organisation `EdgeVector`, repository `lastdb`, workflow filename `sdk-release.yml`, no
   environment, and allow `npm publish`. Later releases need no secret. Do not rely on repository
   secret `NPM_TOKEN` for publish: when that secret is present in an `.npmrc`, npm uses it instead of
   OIDC, and an unauthorized token fails the registry PUT with a masked `E404`.
3. For crates.io, use Trusted Publishing. In the crate settings for `lastdb_api`
   and `lastdb_app_client`, add a GitHub publisher for `EdgeVector/lastdb`, workflow
   `sdk-release.yml`, with no environment.

### Bootstrap a brand-new crates.io crate (for example `lastdb_api` 1.0.0)

Configure a pending trusted publisher for the new crate name before CI
runs. Alternatively an owner can publish the first version manually using
`cargo publish --locked --registry crates-io -p lastdb_api`, then add the
trusted publisher in the crate settings. The automated workflow accepts
only the short-lived crates.io token from GitHub OIDC. An existing release
is verified again on a retry.

## Release the SDK

1. Run `python3 scripts/ci/sync_contracts.py --from-run <ci_required_run_id>` with
   Python 3.11 or newer. If the snapshots are already current, use `--sdk-only`
   instead of `--from-run <ci_required_run_id>`. The helper compares the checkout
   with `origin/main` (override with `--base <commit>`). A contract change selects
   the next minor release, or the next major at `.0.0` when the app or the owner API version
   rose. An explicitly
   chosen newer version takes precedence. Repeating sync keeps that version.
   Commit the three manifests, the exact Rust dependency pin and both lockfiles
   with the contract change. For client-only releases, advance both client
   manifests and their lock entries together. Merge the PR to `main`.
2. A push to `main` that touches the SDK paths runs **SDK release**.
   The two publish jobs wait for the aggregator check `ci-required` to pass
   on that commit. The npm and Rust jobs run independently and skip existing
   releases. The Rust job publishes the API before the client.
   The GitHub release includes the npm tarball and `SHA256SUMS`.
   The steps below also run on already published versions.

   - The npm job verifies public tarball integrity, installs that exact
     package without scripts in a disposable folder and runs
     `npm audit signatures --json --include-attestations`. The verified
     SLSA statement must name this repository and its SDK workflow on
     `main` or the matching tag. New releases must match the publishing
     commit and the packed digest.
   - The Rust job checks each version in the crates.io sparse index, refuses
     yanked entries and verifies the downloaded archive against the index
     SHA-256. The published client must require the exact contract version.
     A new publication must also match the archive from Cargo. The workflow
     records the checksums and the OIDC action result separately.
   - The release job refuses to attach a different tarball from the one
     served by npm. Check the job summaries before retrying a failed
     publication. A verification failure can occur after upload.

   The run creates the tag in its first job, before the wait for `ci-required`. The job token has no `workflows` permission, and GitHub refuses (HTTP 403) a ref that it creates at a commit whose workflow files differ from those of `main` at that moment. When `main` moved first and the release job reports that it could not create the tag, the packages are published and only the tag and the GitHub release are missing: an owner pushes the tag (`git push origin <sha>:refs/tags/sdk-v<version>`), and that tag push runs the workflow again, skips the published packages and creates the release.
3. Manual `sdk-v<version>` tag pushes still run the same publish path. Prefer the automatic main push; use a tag only when you need to re-run against an already-merged commit without another main push.
4. For a manual retry of one registry after a partial failure, select **SDK release** in Actions and run on `main`. Select `publish` for npm, `publish_rust` for crates.io, or neither for a dry run (`workflow_dispatch` does not create the GitHub release; a later main push that touches the SDK paths, or a tag push, creates the release when missing).
5. Verify `npm view @lastdb/app-sdk@<version> version`, `cargo info --registry crates-io lastdb_api@<api crate version>` and `cargo info --registry crates-io lastdb_app_client@<version>`. Check the npm package page for provenance.

### Qualify a starter baseline

The [starter baseline](../../contracts/sdk-baseline.json) records the recommended
package pin and the app API it speaks. Source manifests select a release to
build. Public registries determine what is available. The independent pin in
`contracts/freeze.toml` exercises previously released clients against new nodes.
Keep these decisions separate.

Review a candidate weekly or sooner for an urgent fix. Confirm the release on
both registries, including the exact `lastdb_api` dependency of the Rust client.
Review the candidate dependency PRs and their isolated app checks in the
consumer repositories. Keep the existing baseline when a required app check
fails or has no result. Record the release and app CI links in the promotion PR.
The LastDB build stays independent of app repositories.

1. Set `starter_sdk_version` in `contracts/sdk-baseline.json` to the qualified
   version. Keep `app_api_version` aligned with the app OpenAPI document.
   Update `STARTER_SDK_VERSION` in `scripts/dev/scaffold.py` and `SDK_VERSION` in
   `lastdb_node/src/bin/lastdb/app_cmds/advisor/new_app.rs` in the same PR.
2. Update the pinned install examples in `docs/runbooks/app-sdk-release.md`, `lastdb_app_sdk/README.md`, `lastdb_app_client/src/lib.rs`, and `docs/develop-app.md`.
3. Advance each example's exact dependency and regenerate its `bun.lock`.
   Leave the independent compatibility pin in `contracts/freeze.toml` unchanged.
4. Run `python3 scripts/lints/sdk_interface.py`. Verify `ci-required` and
   `SDK release` pass before merging.

On SDK pull requests the packaging job reads the published starter
versions without publishing. It verifies npm provenance, checks both Rust
archives and compares the client's packaged app API snapshot with the
baseline. To reproduce those checks from the repository root, run
`python3 scripts/release/sdk_npm_download.py --starter` and
`python3 scripts/release/sdk_crates_download.py starter`.

## Pin and update the SDK in an app

Pin the published npm package exactly in `package.json`. This command adds
version 7.9.0 and updates `bun.lock`.

```sh
bun add --exact @lastdb/app-sdk@7.9.0
```

Commit `package.json` and `bun.lock` together. The app registry installs with
`bun install --frozen-lockfile`.

For Rust, pin the published crates.io release under `[dependencies]` in
`Cargo.toml`.

```toml
lastdb_app_client = "=7.9.0"
```

Commit `Cargo.toml` and `Cargo.lock` together. Use the same exact pin format
when upgrading either SDK.

Consumer repositories check for upgrades on their configured Dependabot
schedule. Group the Rust client and API when an app declares both. Commit
the regenerated lockfile and require the app's CI checks on each pull request.
