# Release the app SDKs

The TypeScript SDK `@lastdb/app-sdk` (`lastdb_app_sdk/`) goes to the public npm registry.
The Rust SDK `lastdb_app_client` (`lastdb_app_client/`) goes to crates.io, after the contract crate
`lastdb_api` (`contracts/lastdb_api/`) that it depends on. Both SDKs use the same SDK version (1.0.0 today);
`lastdb_api` has its own version in `contracts/lastdb_api/Cargo.toml`.
Workflow: `.github/workflows/sdk-release.yml`. Package check: `scripts/release/sdk_package_check.py`.

The SDKs speak exactly one LastDB `api_version` and carry no supported range, so
there is no older-node compatibility proof. The app contract check of
`ci-required` proves the contract on the node of the same commit.

## One time, by the owner

The workflow cannot create accounts, scopes or tokens. Someone with the owner's npm login does this once.

1. On npmjs.com create the organisation (or user) `lastdb`, so the scope `@lastdb` is yours. Check with
   `https://www.npmjs.com/org/lastdb`. A free organisation can publish public packages.
2. Choose one way for the workflow to authenticate.
   - Trusted publishing (no secret, preferred). npm requires the package to exist first, so publish the first version
     from the GitHub release tarball after checking its `SHA256SUMS`. For 0.27.0, run
     `npm publish ./lastdb-app-sdk-0.27.0.tgz --access public --provenance=false` while logged in as an owner of `@lastdb`. Then open the package settings on npmjs.com, "Trusted Publisher", choose GitHub Actions,
     and enter organisation `EdgeVector`, repository `lastdb`, workflow filename `sdk-release.yml`, no environment.
     Later releases need no secret.
   - A token. Create a granular access token on npmjs.com limited to the package (or scope `@lastdb`) with read and write
     permission and "bypass 2FA" for publishing, then store it as the repository secret `NPM_TOKEN`
     (Settings, Secrets and variables, Actions) in `EdgeVector/lastdb`. The workflow uses `NPM_TOKEN` when the secret exists.
3. For crates.io, use Trusted Publishing. In the crate settings for `lastdb_api` and for `lastdb_app_client`, add a GitHub publisher for `EdgeVector/lastdb`, workflow `sdk-release.yml`, with no environment. No secret is needed. The first release used a short-lived `publish-new` token, which has since been removed and revoked. Do not create a new `CARGO_REGISTRY_TOKEN` unless Trusted Publishing is unavailable.

## Release the SDK

1. Raise `version` in `lastdb_app_sdk/package.json` and `package-lock.json` (`npm version <v> --no-git-tag-version` in `lastdb_app_sdk`). Set the same version in `lastdb_app_client/Cargo.toml` and its entry in `Cargo.lock`. When the contract changed, raise `version` in `contracts/lastdb_api/Cargo.toml` and the client's `lastdb_api` dependency with it.
   Merge that to `main`. The version is its own number; it does not follow the node version.
2. Tag the merge commit and push the tag: `git tag sdk-v<version> <sha> && git push origin sdk-v<version>`.
   Pushing the `sdk-v<version>` tag is required: the `release-asset` job runs only on `sdk-v<version>` tag pushes and publishes the GitHub Release tarball (`lastdb-app-sdk-<version>.tgz`) and `SHA256SUMS` consumed by `scripts/release/stable_plan.py`.
3. The workflow runs: build, typecheck, lint, `npm pack --dry-run` (the tarball file list is in the job summary), the version
   check (the tag, npm manifest and lockfile, and Cargo manifest agree). It packages and builds `lastdb_api`, then `lastdb_app_client`. Then `npm publish` and the crates.io publish run independently. The crates.io job publishes `lastdb_api` first (skipped when crates.io already holds that version), waits for the sparse index, then publishes `lastdb_app_client`.
   A version npm already holds is refused. A tag whose commit is not on `main` is refused.
   The same tag-triggered run attaches `lastdb-app-sdk-<version>.tgz` and `SHA256SUMS` to a GitHub release named `sdk-v<version>`.
4. For a manual retry when one registry publish failed after the `sdk-v<version>` tag push, select **SDK release** in Actions and run on `main`. Select `publish` for npm, `publish_rust` for crates.io, or neither for a dry run (`workflow_dispatch` does not run `release-asset`, so never skip pushing the `sdk-v<version>` tag in step 2).
5. Verify `npm view @lastdb/app-sdk@<version> version`, `cargo info --registry crates-io lastdb_api@<api crate version>` and `cargo info --registry crates-io lastdb_app_client@<version>`. Check the npm package page for provenance.

### Phase 2: post-publish pins (after both registries serve `<version>`)

Only after step 5 confirms `<version>` is live on both npm and crates.io, open a follow-up PR to advance the starter pins:

1. Update `STARTER_SDK_VERSION` in `scripts/dev/scaffold.py` and `SDK_VERSION` in `lastdb_node/src/bin/lastdb/app_cmds/advisor/new_app.rs` to `<version>` (`scripts/lints/sdk_interface.py` requires them to match and stay `<=` the workspace SDK version).
2. Update the pinned install examples in `docs/runbooks/app-sdk-release.md`, `lastdb_app_sdk/README.md`, `lastdb_app_client/src/lib.rs`, and `docs/develop-app.md`.
3. Verify `ci-required` and `SDK release` pass before merging.

Changes to either SDK run the packaging checks on pull requests.

## Pin and update the SDK in an app

Pin the published npm package exactly in `package.json`. This command adds
version 1.0.0 and updates `bun.lock`.

```sh
bun add --exact @lastdb/app-sdk@1.0.0
```

Commit `package.json` and `bun.lock` together. The app registry installs with
`bun install --frozen-lockfile`.

For Rust, pin the published crates.io release under `[dependencies]` in
`Cargo.toml`.

```toml
lastdb_app_client = "=1.0.0"
```

Commit `Cargo.toml` and `Cargo.lock` together. Use the same exact pin format
when upgrading either SDK.

Consumer repositories with the SDK-only Dependabot rules check their package
registry daily. Each Dependabot upgrade pull request runs the app's required
CI checks.
