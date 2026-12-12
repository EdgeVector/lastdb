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
3. For crates.io, use Trusted Publishing. In the crate settings for `lastdb_api` and for `lastdb_app_client`, add a GitHub publisher for `EdgeVector/lastdb`, workflow `sdk-release.yml`, with no environment. For a brand-new crate name that does not exist yet, configure a pending trusted publisher for that name under the crates.io account, or set repository secret `CARGO_REGISTRY_TOKEN` with `publish-new` for the first publish only. Do not leave a long-lived publish token after the first crate exists.

## Release the SDK

1. Raise `version` in `lastdb_app_sdk/package.json` and `package-lock.json` (`npm version <v> --no-git-tag-version` in `lastdb_app_sdk`). Set the same version in `lastdb_app_client/Cargo.toml` and its entry in `Cargo.lock`. When the contract changed, raise `version` in `contracts/lastdb_api/Cargo.toml` and the client's `lastdb_api` dependency with it.
   Merge that to `main`. The version is its own number; it does not follow the node version.
2. A push to `main` that touches the SDK paths runs **SDK release**. The publish jobs wait until the aggregator check `ci-required` appears and passes on that commit (it does not exist until the other CI jobs finish). Then the workflow publishes any version that is not yet on the registry: `@lastdb/app-sdk` to npm, then `lastdb_api` and `lastdb_app_client` to crates.io (dependency order). It creates the `sdk-v<version>` tag when missing and attaches `lastdb-app-sdk-<version>.tgz` and `SHA256SUMS` to a GitHub release of that name (consumed by `scripts/release/stable_plan.py`). A version a registry already holds is skipped.
3. Manual `sdk-v<version>` tag pushes still run the same publish path. Prefer the automatic main push; use a tag only when you need to re-run against an already-merged commit without another main push.
4. For a manual retry of one registry after a partial failure, select **SDK release** in Actions and run on `main`. Select `publish` for npm, `publish_rust` for crates.io, or neither for a dry run (`workflow_dispatch` does not create the GitHub release; a later main push that touches the SDK paths, or a tag push, creates the release when missing).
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
