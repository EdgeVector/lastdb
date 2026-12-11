# Contributing to LastDB

Thanks for helping build LastDB. This guide takes you from a fresh clone to a
merged pull request. If you only want to build an app on LastDB, start with the
[app developer guide](docs/develop-app.md) instead: you do not need this
repository's source for that.

Ask questions in [GitHub Discussions](https://github.com/EdgeVector/lastdb/discussions/categories/q-a)
and report bugs in [GitHub issues](https://github.com/EdgeVector/lastdb/issues/new/choose).
Report security problems privately, as [SECURITY.md](SECURITY.md) describes.
Everyone who takes part follows the [code of conduct](CODE_OF_CONDUCT.md).

## Before you start

- **Platform.** LastDB ships for Apple Silicon Macs. You can also build and run
  the developer tools on Linux ([docs/install-linux.md](docs/install-linux.md)).
- **Rust.** Install [rustup](https://rustup.rs/). The repository pins its
  toolchain and components in `rust-toolchain.toml`; rustup installs them on the
  first build.
- **Python 3** for the source lints in `scripts/lints/`.
- **Node.js 18 or newer** if you change the TypeScript SDK in `lastdb_app_sdk/`.
- On Linux, a C compiler and `pkg-config`.

## Find your way around

- [README.md](README.md#layout) lists the top-level directories.
  The engine is `fold_db/`, the `lastdb` and `lastdbd` binaries are
  `lastdb_node/`, and the wire and disk contracts are `contracts/`.
- Several crate names, paths and environment variables still say `fold_db`,
  `folddb` or `FOLDDB_*`. Keep those literal names; write "LastDB" in
  user-facing text.
- Read [the app API](docs/app-api.md) and [the home on disk](docs/home-format.md)
  before you change a request, a response or a stored format.
- LastDB is a keyed NoSQL database: reads go by primary key, alternate key, a
  range under one hash, or a page of a schema's primary keys. Do not add a
  filter on a field value.

## Build and check

From the repository root:

```sh
cargo build -p lastdb_node --bin lastdb --bin lastdbd
cargo fmt --all
```

Run a node on a throwaway home so you never touch your real `~/.lastdb`:

```sh
export LASTDB_HOME="$(mktemp -d /tmp/lastdb-dev-XXXXXX)"
./target/debug/lastdbd
# in another shell, with the same LASTDB_HOME:
./target/debug/lastdb status
```

For app-shaped work, `lastdb dev up` starts isolated local nodes and a loopback
relay; see [docs/develop-app.md](docs/develop-app.md).

The required `ci-required` check runs on every pull request. You can run its
faster parts before you push:

```sh
cargo fmt --all -- --check
python3 scripts/lints/source_lints.py
cargo clippy --workspace --lib --bins --locked -- -D warnings
```

If you change `lastdb_app_sdk/`, also run `npm ci && npm run typecheck && npm run lint && npm run build`
in that directory. CI also checks the API contracts, the dependency licenses and
advisories (`cargo deny`), unused dependencies, secrets, and the size of the
lines you change. The lint rules for logging, redaction and spawned tasks are in
[README.md](README.md#observability-conventions).

Do not add tests, build artifacts, logs or generated receipts to the
repository. Show that a change works with the CI results, or with the
commands you ran, in the pull request description.

## Open a pull request

1. Fork the repository, or push a branch if you have write access.
2. Keep each pull request to one change. Large diffs fail the changed-file
   size check; split them.
3. Open the pull request against `main` and fill in the template.
4. Wait for `ci-required` to pass. A maintainer reviews and merges.

## Release notes and breaking changes

Each stable release lists the merged pull requests since the previous stable release, grouped as
Breaking changes, New and Fixes. The list comes from pull request titles and bodies, so write a
title that tells a user what changed.

A pull request is a breaking change when its description has a line that starts with `Breaking:`
followed by what breaks, for example `Breaking: the owner socket moves to owner.sock`. The pull
request template has the line `Breaking: none`. Replace `none` when the change breaks people who
use LastDB, installed apps or the SDKs: a changed command, file format, socket path or API
behavior that needs action from them. The release notes copy your sentence under "Breaking changes".

Titles that start with `fix` or the `bug` label go under Fixes. Titles that start with `chore`,
`ci`, `deps`, `docs` or `refactor` go under Maintenance. Everything else goes under New.

## License

By contributing, you agree that your contributions are licensed under the
[Apache License 2.0](LICENSE).

## Questions and support

Ask questions in [GitHub Discussions, Q&A](https://github.com/EdgeVector/lastdb/discussions/categories/q-a).
Start with "How to get help", which lists what to include. Report bugs with an
[issue](https://github.com/EdgeVector/lastdb/issues/new/choose). Report security problems as
[SECURITY.md](SECURITY.md) describes.

We reply to every question and issue within 2 working days. Working days are Monday to Friday. A
reply may be a request for more detail or a pointer to the docs; it is not a promise to fix the
problem in that time.
