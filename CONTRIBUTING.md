# Contributing to LastDB

To report a problem or ask for a change, follow the
[EdgeVector contributing guide](https://github.com/EdgeVector/.github/blob/main/CONTRIBUTING.md). It
says where to go and how changes land, for this repository and every other
EdgeVector repository.

This page is for people who build LastDB from source: how to build and run it,
where things are, and the checks CI runs.

If you only want to build an app on LastDB, start with the
[app developer guide](docs/develop-app.md) instead: you do not need this
repository's source for that.

## Build and run from source

You do not need to build LastDB to report a problem, but it helps when you want
to try `main` or look into a bug.

- **Platform.** LastDB ships for Apple Silicon Macs. You can also build and run
  the developer tools on Linux ([docs/install-linux.md](docs/install-linux.md)).
- **Rust.** Install [rustup](https://rustup.rs/). The repository pins its
  toolchain and components in `rust-toolchain.toml`; rustup installs them on the
  first build.
- **Python 3.11 or newer** for the source lints in `scripts/lints/`. The
  `python3` that comes with macOS is older; install a current one, for example
  with Homebrew.
- **Node.js 18 or newer** for the TypeScript SDK in `lastdb_app_sdk/`.
- On Linux, a C compiler and `pkg-config`.

From the repository root:

```sh
cargo build -p lastdb_node --bin lastdb --bin lastdbd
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

## Find your way around

- [README.md](README.md#layout) lists the top-level directories. The comments
  on the `members` list in the root `Cargo.toml` say what each crate is for.
  The engine is `fold_db/`, the `lastdb` and `lastdbd` binaries are
  `lastdb_node/`, and the wire and disk contracts are `contracts/`.
- Several crate names, paths and environment variables still say `fold_db`,
  `folddb` or `FOLDDB_*`. Keep those literal names; write "LastDB" in
  user-facing text.
- Read [the app API](docs/app-api.md) and [the home on disk](docs/home-format.md)
  before you reason about a request, a response or a stored format.
- LastDB is a keyed NoSQL database: reads go by primary key, alternate key, a
  range under one hash, or a page of a schema's primary keys. There is no
  filter on a field value.

## The checks CI runs

A pull request merges when the required checks pass: `ci-required`,
`generated-evidence` and `benchmark-complete`. A pull request from a fork runs
CI only after a maintainer approves the run. The faster parts of `ci-required`
run locally:

```sh
cargo fmt --all -- --check
python3 scripts/lints/source_lints.py
cargo clippy --workspace --lib --bins --locked -- -D warnings
```

For `lastdb_app_sdk/`, run `npm ci && npm run typecheck && npm run lint && npm run build`
in that directory. CI also checks the API contracts, the dependency licenses and
advisories (`cargo deny`), unused dependencies, secrets, and the size of the
lines a change touches. The lint rules for logging, redaction and spawned tasks
are in [README.md](README.md#observability-conventions).

### Why there are no tests

This repository has no unit or integration test suite, on purpose. A change is
proved by CI product operations: jobs that build `lastdb` and `lastdbd` and run
them on fresh generated homes. They cover reads and writes on a new home, the
app contract, upgrade and rollback, and sync between nodes through the in-repo
reference relay. [AGENTS.md](AGENTS.md#no-tests) lists each one and the files
it covers. Do not add tests, build artifacts, logs or generated receipts to the
repository.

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
