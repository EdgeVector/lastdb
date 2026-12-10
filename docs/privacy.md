# What leaves your machine

This page lists the network traffic that `lastdb`, `lastdbd` and the app SDKs
create, apart from the LastDB Cloud sync you turn on for your own data. It was
written from the source in this repository. Where the source does not settle a
fact, the page says so.

LastDB has no usage analytics and no product tracking. The SDKs
(`lastdb_app_sdk`, `lastdb_app_client`) only talk to your local node.

## Summary

| What | Sent by | Default | Why | How to turn it off |
|---|---|---|---|---|
| Crash and error reports (Sentry) | `lastdb`, `lastdbd` | **Off** | Find bugs | Leave it off, or `lastdb telemetry off`, `LASTDB_TELEMETRY=0`, `DO_NOT_TRACK=1` |
| Release check and node upgrade | `lastdb upgrade` | On once the service is set up | Fetch the signed release list; install new node versions | Set `auto = "off"` (see below). A manual `lastdb upgrade` always fetches. |
| App registry reads and app updates | `lastdb app ...` | On when you run it | Find, install and update apps | Do not run `lastdb app`. On macOS, unload the updater job (see below). |
| Source and download hosts of an app | `lastdb app` commands | When you use them | Fetch app manifests and release archives from GitHub | Do not install apps from those sources |
| LastDB Cloud account, backup, sharing relay | `lastdbd`, `lastdb cloud ...` | Only after you sign in or enable it | Your own sync and sharing | Not covered by this page |

## Crash and error reports (opt-in)

Nothing is sent unless you opt in. When off, the node does not create a Sentry
client.

- **Turn on:** `lastdb telemetry on` (writes `<home>/telemetry-opt-in`), or set
  `LASTDB_TELEMETRY=1`. Restart the service: `lastdb service restart`.
- **Turn off:** `lastdb telemetry off`, `LASTDB_TELEMETRY=0`, or `DO_NOT_TRACK=1`.
  `DO_NOT_TRACK=1` wins over every on setting.
- **Check:** `lastdb telemetry status`, or the `Telemetry:` line of `lastdb status`.
- **Where:** `ingest.us.sentry.io`, over HTTPS.
- **What a report holds:** the release commit SHA, `environment=user`, the OS name,
  the binary name (`lastdb` or `lastdbd`), an error code, the source location
  (module, file, line) of the failure, an HTTP status code if there is one, code-only
  stack frames from LastDB crates (no file paths or variables), and for a panic
  only the fixed message text compiled into the program.
- **What it never holds:** records, keys, schema or database names, file contents or
  paths, user names, host names, credentials, environment variables, free-form error
  text. The client sets no user and no server name, and turns off Sentry's default
  personal data, breadcrumbs and default integrations.
- **IP address:** any HTTPS request shows your IP address to the receiver. The
  project owner says the Sentry project is set to not store IP addresses. That is a
  server setting; you cannot check it from this source.
- **Build:** the Sentry client is compiled into the default build and the project's
  public client key is in the source (`fold_db/crates/observability/src/release.rs`).
  The runtime switch above controls whether it starts. The build files here do not show whether any release build omits the feature.

The code is in `fold_db/crates/observability`.

## Release check and node upgrade

`lastdb upgrade` reads a signed release list from the LastDB release bucket
(`lastdb_node/environments.json`, key `node_index`). It is two plain `GET` requests
(`<channel>/<target>.json` and `.sig`). The request carries no account, no install
id and no custom header. The bucket sees your IP address, the channel (`stable` or
`nightly`) and your platform target. The list is checked against a key pinned in
the program before it is used. The rollout share of a release is computed on your
machine from a random id kept in the home; the id is not sent.

The service setup installs an hourly check (`lastdb upgrade --auto`). On macOS it
runs from a user job (see the next section); on Linux it is the systemd user timer
`lastdb-upgrade.timer`. To stop the check, put `auto = "off"` in
`<home>/upgrade/config.toml`; the check then returns before any network call. You
can also remove the job or timer. A manual `lastdb upgrade` always fetches the list.

## App registry and app updates

`lastdb app search`, `info`, `install` and `upgrade` read the signed App Registry
lists from the registry bucket in `environments.json` (`registry_index`). They send
plain `GET` requests with no account and no identifying header. Installing from a
GitHub source fetches `raw.githubusercontent.com` and GitHub release archives, so
GitHub sees your IP address and the repository you fetch.

On macOS, installing an app also installs a user job
(`com.edgevector.lastdb-app-registry`) that runs `lastdb app upgrade --all` every 15
minutes and the node check above about hourly. To stop it:
`launchctl bootout gui/$(id -u)/com.edgevector.lastdb-app-registry`. A later
`lastdb app install` can install it again.

On Linux the source installs no app updater job.

Publishing an app (`lastdb app publish ...`) and the LastDB Cloud commands send data
to LastDB Cloud because that is their purpose.

## Not determined from source

- Whether any release build is compiled without the Sentry feature.
- Whether the daemon makes requests to LastDB Cloud before you sign in. The
  cloud and relay code paths were not audited for this page.
- What LastDB Cloud, the registry bucket and Sentry log on their side.
