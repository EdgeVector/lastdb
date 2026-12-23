# Stability promises

LastDB is alpha software. This page says what you can rely on while it is, and
what you cannot. If you build an app on LastDB, read it before you depend on a
behavior.

## Your data on the stable channel

The **stable** channel is the default for a Homebrew install.
`lastdb upgrade --status` shows `Channel: stable`.

On the stable channel:

- **A home format change never happens silently.** `lastdb upgrade` compares the
  home format your data uses with the format the new build opens. When they
  differ it refuses the release, prints the reason, and leaves your home and
  your current build as they were. A release with a new home format is never
  delivered as an upgrade.
- **Your data stays.** `lastdb upgrade` never converts a home in place, and no
  build reads two home formats. A refused upgrade changes nothing. If a switch
  to a new build starts and the new build fails its start checks or its
  soak period, `lastdb upgrade` rolls back to the previous build on its own.
  You can also run `lastdb upgrade --rollback`.
- **There is one supported way across a format change.** Copy your data once
  into a new home with `lastdb home`, and check the copy with
  `lastdb home verify`. The old home is never written, so you can stop and go
  back at any step. The steps are in [home-format-change.md](home-format-change.md).
- **LastDB Cloud backup moves with the copy.** After the copy, the new home takes
  over the old home's cloud backup with
  `lastdb cloud snapshot --erase-old-backup --wait`. This erases the old
  backup on the relay and cannot be undone, so keep the old home folder until a
  restore of the new backup works for you. Other databases you own get a new id
  in the copy; `lastdb home copy --erase-old-backup` erases their old copies (see
  [other owned databases](home-format-change.md#other-owned-databases-and-the-cloud)).
- **The recovery phrase restores your backup.** You need the recovery phrase to
  restore a home from LastDB Cloud. Without it the backup cannot be read. Keep it
  somewhere safe and outside the machine. LastDB cannot recover it for you.

What these promises do not cover:

- A home format change needs you to run the copy. LastDB does not run it for you.
- Databases you joined from someone else are not copied by `lastdb home`: their data stays with the
  publisher, so you join them again with a new link. Databases you own are copied. See
  [databases you joined](home-format-change.md#databases-you-joined).
- Alpha means bugs exist. Keep your own copy of data you cannot lose.

## How often stable changes

A new stable release is cut every second Monday, starting 14 December 2026. It
is cut only from a `main` commit that passed every gate: CI, benchmarks, security
analysis, and a smoke test of the signed and notarized build. The release notes
list the merged changes. Between those Mondays stable does not move, except for a
security fix, which may be cut sooner.

## The nightly channel gives none of this

The nightly channel changes every day and may change anything, including the
home format, without the care described above. Use it only on a home that you can
lose. Do not point it at data you want to keep. Switching a home back from
nightly to stable is not promised to work.

## The app API and the SDK

An app talks to a node over a local socket. The contract is the `lastdb_api`
crate. Two numbers describe it. Both are in `contracts/lastdb_api/src/version.rs`,
and a node reports the first to an app on `GET /app/v6/version` and both to its own CLI on
`GET /api/v2/version`.

| Number | Today | What it describes |
|---|---|---|
| `app_api_version` | 6 | The app contract: `/app/v6/read`, `/app/v6/write`, and how extensions are served under `/app/v6/x/<name>`. An app declares it in `lastdb-app.json`. |
| `api_version` | 2 | The owner socket and the CLI of one build. |

How they work now:

- There is one version of each and no supported range. A node registers only an
  app that declares its `app_api_version`, and reads registry listings filed under
  that version only.
- App clients check `app_api_version` only. The Rust client's `check_version`
  and the TypeScript SDK's `checkVersion()` refuse a node that serves another one.
  The `lastdb` CLI and the daemon are one build and share one `api_version`; an app
  does not compare it. Rust and TypeScript administrative methods check the
  owner version before each call except health and version discovery.
- Every request, reply and error is a closed contract type. A node refuses a
  request with a member the type does not name.
- Within one `app_api_version`, every route and type of the app API that exists
  stays as it is; LastDB only adds routes, actions and types. `app_api_version`
  changes when something that exists changes or goes away. The socket
  `api_version` follows the same rule for the owner API: additions keep the
  number, and a change or removal raises it. It does not move your app's listing
  in the registry, and your app does not have to move with it.
- A node lists its extensions in `extensions` on `GET /app/v6/version`.
- The behaviors in [What an app may rely on](app-api.md#what-an-app-may-rely-on)
  are checked on every build. Within one app API version that list only grows.
  Rely on a listed behavior, not on something a node happens to do.
- The OpenAPI documents in `contracts/snapshots/` are generated from the same
  types. CI requires a new version when something in a document changes or is
  removed; an addition keeps its version.

### Removal policy

From now on:

- A removal or incompatible change to the app API, the SDK, or a documented
  command is announced in the release notes of a stable release before it
  happens. It then takes effect no earlier than the next stable release.
- A change that raises `app_api_version`
  follows the same rule, and the notes name the apps' republish step.
- Fixing a security problem may be faster. The release notes then say so.
- While LastDB is alpha, a change may still break you in other ways. The
  promise is the notice, not that nothing will change.

Your own apps follow [app versioning](app-versioning.md) for their releases.

## Reporting a problem

If a stable upgrade changes your data in a way this page says it will not, or an
announced rule is broken, [open an issue](https://github.com/EdgeVector/lastdb/issues/new/choose).
Report security problems as [SECURITY.md](../SECURITY.md) describes.
