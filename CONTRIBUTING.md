# Contributing to LastDB

LastDB is open source under the [Apache License 2.0](LICENSE): read it, build
it, fork it and ship it. Changes to this repository come from the maintainers.
The way to contribute is to **open an issue**. Tell us what is wrong or what
you need, and a maintainer opens the pull request.

If you only want to build an app on LastDB, start with the
[app developer guide](docs/develop-app.md) instead: you do not need this
repository's source for that.

Everyone who takes part follows the [code of conduct](CODE_OF_CONDUCT.md).

## Report a problem or ask for a change

| You have | Go to |
|---|---|
| A bug, or something that does not work as documented | [A bug report](https://github.com/EdgeVector/lastdb/issues/new/choose) |
| A change you want in LastDB, the SDKs or the docs | [A change request](https://github.com/EdgeVector/lastdb/issues/new/choose) |
| Friction while you build or publish an app | [An app developer issue](https://github.com/EdgeVector/lastdb/issues/new/choose) |
| A question | [GitHub Discussions, Q&A](https://github.com/EdgeVector/lastdb/discussions/categories/q-a) |
| A security problem | Report it privately, as [SECURITY.md](SECURITY.md) describes |

A good issue says what you ran, what you expected and what you got, with the
exact error and the output of `lastdb --version`. For a change request,
describe the problem you have before the solution you want. A code snippet or
a diff in the issue is welcome when it makes the point clearer. Leave out
record data, keys, recovery phrases and tokens.

We reply to every question and issue within 2 working days. Working days are
Monday to Friday. A reply may be a request for more detail or a pointer to the
docs; it is not a promise to fix the problem in that time.

## How changes land

1. A maintainer picks up the issue and opens a pull request against `main`
   that links it. Maintainers write most changes with coding agents;
   [CLAUDE.md](CLAUDE.md) and [AGENTS.md](AGENTS.md) are the instructions
   those agents follow, and a maintainer answers for every merge.
2. The pull request merges when the required checks pass: `ci-required`,
   `generated-evidence` and `benchmark-complete`. The checks are the gate.
   There is no required reviewer and no review bot.
3. The issue closes with the merge. The change ships in the next nightly, and
   the next stable release lists it in its notes.

### Why there are no tests

This repository has no unit or integration test suite, on purpose. A change is
proved by CI product operations: jobs that build `lastdb` and `lastdbd` and run
them on fresh generated homes. They cover reads and writes on a new home, the
app contract, upgrade and rollback, and sync between nodes through the in-repo
reference relay. [AGENTS.md](AGENTS.md#no-tests) lists each one and the files
it covers. Do not add tests, build artifacts, logs or generated receipts to the
repository.

### Pull requests from outside

We do not expect them, and you never need one to get a change in. If you open
one, we read it as a proposal. We may ask you to move it to an issue, or write
the change ourselves and name you in our pull request. A pull request from a
fork runs CI only after a maintainer approves the run.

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

The required `ci-required` check runs on every pull request. Its faster parts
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

LastDB is licensed under the [Apache License 2.0](LICENSE). Code or text that
you put in an issue, a discussion or a pull request is offered under the same
license.
