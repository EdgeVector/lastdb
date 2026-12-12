# Release the app SDKs

The TypeScript SDK `@lastdb/app-sdk` (`lastdb_app_sdk/`) goes to the public npm registry.
The Rust SDK `lastdb_app_client` (`lastdb_app_client/`) goes to crates.io, after the contract crate
`lastdb_api` (`contracts/lastdb_api/`) that it depends on, which itself depends on `openapi_emit`
(`contracts/openapi_emit/`). Both SDKs use the same SDK version (1.0.0 today);
`lastdb_api` has its own version in `contracts/lastdb_api/Cargo.toml`.
Workflow: `.github/workflows/sdk-release.yml`. Package check: `scripts/release/sdk_package_check.py`.

The SDKs speak exactly one LastDB `api_version` and carry no supported range, so
there is no older-node compatibility proof. The app contract check of
`ci-required` proves the contract on the node of the same commit.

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
3. For crates.io, use Trusted Publishing. In the crate settings for `openapi_emit`, `lastdb_api`
   and `lastdb_app_client`, add a GitHub publisher for `EdgeVector/lastdb`, workflow
   `sdk-release.yml`, with no environment.

### Bootstrap a brand-new crates.io crate (for example `openapi_emit` 0.1.0 or `lastdb_api` 1.0.0)

Trusted Publishing tokens cannot create a crate that does not exist yet unless a **pending** trusted
publisher for that exact name is already configured. Repository secret `CARGO_REGISTRY_TOKEN` is
empty in this repo today, so CI cannot bootstrap with `publish-new` either.

Minimal owner step (preferred):

1. Check out a commit that holds `contracts/openapi_emit` version `0.1.0` and
   `contracts/lastdb_api` version `1.0.0`.
2. With your own crates.io API token (not a trusted-publishing token), publish in dependency order:
   `cargo publish --locked --registry crates-io -p openapi_emit`
   then `cargo publish --locked --registry crates-io -p lastdb_api`.
3. On https://crates.io/crates/openapi_emit/settings and
   https://crates.io/crates/lastdb_api/settings → Trusted Publishing, add GitHub
   `EdgeVector/lastdb`, workflow `sdk-release.yml`, no environment.
4. Let the next **SDK release** run on `main` finish. It skips crates already on the registry,
   publishes `lastdb_app_client@1.0.0` through the existing trusted publisher for that crate, and
   publishes `@lastdb/app-sdk@1.0.0` through npm OIDC once the trusted publisher on the npm package
   is configured.

Alternatives to the manual publish: configure a pending trusted publisher for the new crate name
before CI runs, or temporarily set repository secret `CARGO_REGISTRY_TOKEN` with `publish-new` and
remove it after the first publish. Do not leave a long-lived publish token after the crate exists.

## Release the SDK

1. Raise `version` in `lastdb_app_sdk/package.json` and `package-lock.json` (`npm version <v> --no-git-tag-version` in `lastdb_app_sdk`). Set the same version in `lastdb_app_client/Cargo.toml` and its entry in `Cargo.lock`. When the contract changed, raise `version` in `contracts/lastdb_api/Cargo.toml` and the client's `lastdb_api` dependency with it.
   Merge that to `main`. The version is its own number; it does not follow the node version.
2. A push to `main` that touches the SDK paths runs **SDK release**. The publish jobs wait until the aggregator check `ci-required` appears and passes on that commit (it does not exist until the other CI jobs finish). If `ci-required` fails, both publish jobs refuse and publish nothing. A later push to `main` that touches the same paths runs **SDK release** again. Then the workflow publishes any version that is not yet on the registry: `@lastdb/app-sdk` to npm, then `openapi_emit`, `lastdb_api` and `lastdb_app_client` to crates.io (dependency order). It creates the `sdk-v<version>` tag when missing and attaches `lastdb-app-sdk-<version>.tgz` and `SHA256SUMS` to a GitHub release of that name (consumed by `scripts/release/stable_plan.py`). A version a registry already holds is skipped.
3. Manual `sdk-v<version>` tag pushes still run the same publish path. Prefer the automatic main push; use a tag only when you need to re-run against an already-merged commit without another main push.
4. For a manual retry of one registry after a partial failure, select **SDK release** in Actions and run on `main`. Select `publish` for npm, `publish_rust` for crates.io, or neither for a dry run (`workflow_dispatch` does not create the GitHub release; a later main push that touches the SDK paths, or a tag push, creates the release when missing).
5. Verify `npm view @lastdb/app-sdk@<version> version`, `cargo info --registry crates-io openapi_emit@<emit version>`, `cargo info --registry crates-io lastdb_api@<api crate version>` and `cargo info --registry crates-io lastdb_app_client@<version>`. Check the npm package page for provenance.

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
