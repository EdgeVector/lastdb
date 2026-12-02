# Release the app SDKs

The TypeScript SDK `@lastdb/app-sdk` (`lastdb_app_sdk/`) goes to the public npm registry.
The Rust SDK `lastdb_app_client` (`lastdb_app_client/`) goes to crates.io. Both use the same SDK version.
Workflow: `.github/workflows/sdk-release.yml`. Package check: `scripts/release/sdk_package_check.py`.

## One time, by the owner

The workflow cannot create accounts, scopes or tokens. Someone with the owner's npm login does this once.

1. On npmjs.com create the organisation (or user) `lastdb`, so the scope `@lastdb` is yours. Check with
   `https://www.npmjs.com/org/lastdb`. A free organisation can publish public packages.
2. Choose one way for the workflow to authenticate.
   - Trusted publishing (no secret, preferred). npm requires the package to exist first, so publish the first version
     from the GitHub release tarball after checking its `SHA256SUMS`. For 0.26.0, run
     `npm publish ./lastdb-app-sdk-0.26.0.tgz --access public --provenance=false` while logged in as an owner of `@lastdb`. Then open the package settings on npmjs.com, "Trusted Publisher", choose GitHub Actions,
     and enter organisation `EdgeVector`, repository `lastdb`, workflow filename `sdk-release.yml`, no environment.
     Later releases need no secret.
   - A token. Create a granular access token on npmjs.com limited to the package (or scope `@lastdb`) with read and write
     permission and "bypass 2FA" for publishing, then store it as the repository secret `NPM_TOKEN`
     (Settings, Secrets and variables, Actions) in `EdgeVector/lastdb`. The workflow uses `NPM_TOKEN` when the secret exists.
3. For the first crates.io release, sign in with the owning GitHub account, verify its email, and create a short-lived token scoped to `lastdb_app_client` with `publish-new`. Set the repository secret `CARGO_REGISTRY_TOKEN`. Run the release workflow on `main` with `publish_rust` selected, then set up Trusted Publishing in the crate settings for `EdgeVector/lastdb`, workflow `sdk-release.yml`, with no environment. Remove the bootstrap secret and revoke its token once Trusted Publishing is configured.

## Release the SDK

1. Raise `version` in `lastdb_app_sdk/package.json` and `package-lock.json` (`npm version <v> --no-git-tag-version` in `lastdb_app_sdk`). Set the same version in `lastdb_app_client/Cargo.toml` and its entry in `Cargo.lock`.
   Merge that to `main`. The version is its own number; it does not follow the node version.
2. Tag the merge commit and push the tag: `git tag sdk-v<version> <sha> && git push origin sdk-v<version>`.
3. The workflow runs: build, typecheck, lint, `npm pack --dry-run` (the tarball file list is in the job summary), the version
   check (the tag, npm manifest and lockfile, and Cargo manifest agree). It builds the packaged Rust crate, then `npm publish` and `cargo publish` run independently.
   A version npm already holds is refused. A tag whose commit is not on `main` is refused.
   The same run attaches `lastdb-app-sdk-<version>.tgz` and `SHA256SUMS` to a GitHub release named `sdk-v<version>`.
4. For a manual run, select **SDK release** in Actions and run on `main`. Select `publish` for npm, `publish_rust` for crates.io, or neither for a dry run. Select just the missing registry when one publish has already succeeded.
5. Verify `npm view @lastdb/app-sdk@<version> version` and `cargo info --registry crates-io lastdb_app_client@<version>`. Check the npm package page for provenance.

Changes to either SDK run the packaging checks on pull requests.

## What an app writes

Once a version is on npm: `"@lastdb/app-sdk": "<exact version>"` in `package.json`, then `bun install` and commit `bun.lock`.
The app registry installs with `bun install --frozen-lockfile`.

Until the first publish, use the release tarball. Pick a tag that exists as a GitHub release:

```json
"@lastdb/app-sdk": "https://github.com/EdgeVector/lastdb/releases/download/sdk-v<version>/lastdb-app-sdk-<version>.tgz"
```

`bun install` records the URL and an integrity hash in `bun.lock`. The tarball already holds the built `dist/`, so the app needs
no build step. Do not use `github:EdgeVector/lastdb#<tag>`: the SDK is in a subdirectory (npm and bun cannot select it),
the repository has no root `package.json`, `dist/` is not committed, and the clone is over 100 MB.

For Rust, add `lastdb_app_client = "=<exact version>"` to `[dependencies]` and commit `Cargo.lock`. Before the first crates.io release, keep the crate pinned to a LastDB Git commit.
