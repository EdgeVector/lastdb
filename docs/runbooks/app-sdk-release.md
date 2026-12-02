# Release the app SDKs

The TypeScript SDK `@lastdb/app-sdk` (`lastdb_app_sdk/`) goes to the public npm registry.
The Rust client crate (`lastdb-app-client`, when it merges) goes to crates.io by the same pattern.
Workflow: `.github/workflows/sdk-release.yml`. Package check: `scripts/release/sdk_package_check.py`.

## One time, by the owner

The workflow cannot create accounts, scopes or tokens. Someone with the owner's npm login does this once.

1. On npmjs.com create the organisation (or user) `lastdb`, so the scope `@lastdb` is yours. Check with
   `https://www.npmjs.com/org/lastdb`. A free organisation can publish public packages.
2. Choose one way for the workflow to authenticate.
   - Trusted publishing (no secret, preferred). npm requires the package to exist first, so publish the first version
     by hand from a clean checkout of the release tag (`cd lastdb_app_sdk && npm ci && npm run build && npm publish --access public`,
     logged in as an owner of `@lastdb`). Then open the package settings on npmjs.com, "Trusted Publisher", choose GitHub Actions,
     and enter organisation `EdgeVector`, repository `lastdb`, workflow filename `sdk-release.yml`, no environment.
     Later releases need no secret.
   - A token. Create a granular access token on npmjs.com limited to the package (or scope `@lastdb`) with read and write
     permission and "bypass 2FA" for publishing, then store it as the repository secret `NPM_TOKEN`
     (Settings, Secrets and variables, Actions) in `EdgeVector/lastdb`. The workflow uses `NPM_TOKEN` when the secret exists.
3. For crates.io (later): log in to crates.io with the GitHub account that owns the crate, create an API token with the scopes
   `publish-new` and `publish-update` limited to `lastdb-app-client`, and store it as the repository secret `CARGO_REGISTRY_TOKEN`.
   crates.io also supports trusted publishing for an existing crate.

## Release the SDK

1. Raise `version` in `lastdb_app_sdk/package.json` and `package-lock.json` (`npm version <v> --no-git-tag-version` in `lastdb_app_sdk`).
   Merge that to `main`. The version is its own number; it does not follow the node version.
2. Tag the merge commit and push the tag: `git tag sdk-v<version> <sha> && git push origin sdk-v<version>`.
3. The workflow runs: build, typecheck, lint, `npm pack --dry-run` (the tarball file list is in the job summary), the version
   check (tag equals `package.json` equals `package-lock.json`), then `npm publish --provenance --access public`.
   A version npm already holds is refused. A tag whose commit is not on `main` is refused.
   The same run attaches `lastdb-app-sdk-<version>.tgz` and `SHA256SUMS` to a GitHub release named `sdk-v<version>`.
4. A manual run is also possible: Actions, "SDK release", run on `main`, tick `publish`. Unticked it is a dry run.
5. Check: `npm view @lastdb/app-sdk@<version>` and the provenance badge on npmjs.com.

Every pull request that changes `lastdb_app_sdk/` runs the same checks without the publish (about 2 minutes).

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

## Rust crate (plan)

Same tag `sdk-v<version>`, one version number for both SDKs. Add a job `publish-crate` next to `publish`, after the crate has merged:
checkout, Rust toolchain from `rust-toolchain.toml`, `cargo package -p lastdb-app-client --locked` (this job also runs on pull
requests, as the dry run), a check that `Cargo.toml` version equals the tag, `cargo publish -p lastdb-app-client --locked`
with `CARGO_REGISTRY_TOKEN`, and a refusal when `cargo info` or the crates.io API already shows the version.
The crate manifest needs `publish` enabled (the workspace sets it off), `license = "Apache-2.0"`, `repository`, `description`,
`readme`, and no path dependency outside the crate. Builds run in CI only.
