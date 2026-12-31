# What leaves your machine

This page lists the network traffic that `lastdb`, `lastdbd` and the app SDKs
create, apart from the LastDB Cloud sync you turn on for your own data. It was
written from the source in this repository. Where the source does not settle a
fact, the page says so.

LastDB sends anonymous usage counts to LastDB Cloud unless you turn them off
(see "Anonymous usage counts"). It has no other analytics or tracking. The SDKs
(`lastdb_app_sdk`, `lastdb_app_client`) only talk to your local node.

## Summary

| What | Sent by | Default | Why | How to turn it off |
|---|---|---|---|---|
| Crash and error reports (Sentry) | `lastdb`, `lastdbd` | **Off** | Find bugs | Leave it off, or `lastdb telemetry off`, `LASTDB_TELEMETRY=0`, `DO_NOT_TRACK=1` |
| Anonymous usage counts | `lastdb`, `lastdbd` | **On** | Learn which steps of setup and development work | `lastdb telemetry usage off`, `LASTDB_TELEMETRY=off`, `DO_NOT_TRACK=1`. Off automatically when `CI` is set. |
| App install counts | `lastdb app install` | **On**, with the usage counts | Show in the app store how many people installed an app | The same switches as the anonymous usage counts |
| App ratings | `lastdb app rate` | Only when you run it | Show in the app store how an app is rated | Do not run `lastdb app rate` |
| Release check and node upgrade | `lastdb upgrade` | On once the service is set up | Fetch the signed release list; install new node versions | Set `auto = "off"` (see below). A manual `lastdb upgrade` always fetches. |
| App registry reads and app updates | `lastdb app ...` | On when you run it | Find, install and update apps | Do not run `lastdb app`. On macOS, unload the updater job (see below). |
| Source and download hosts of an app | `lastdb app` commands | When you use them | Fetch app manifests and release archives from GitHub | Do not install apps from those sources |
| LastDB Cloud account, backup, sharing relay | `lastdbd`, `lastdb cloud ...` | Nothing is sent before you sign in, except the cases in "Before you sign in" | Your own sync and sharing | Not covered by this page |

## Before you sign in to LastDB Cloud

On a fresh install where you ran `lastdb setup` and never signed in to LastDB
Cloud, the node sends nothing to any LastDB Cloud service (account API, sync
relay or mailbox) except the anonymous usage counts below, unless you turned
them off. The sync loop has no relay address, so it only waits. The one
EdgeVector-run server it does reach is the release bucket: setup and the hourly
update check fetch the signed release list (see "Release check and node
upgrade"). That request is a plain `GET` with no account and no node key, so
the bucket sees your IP address, the channel and your platform. If you run
`lastdb app` commands, the app registry bucket and GitHub are contacted as
described below.

What decides this:

- **Sync relay.** `lastdbd` starts its sync loop at boot, but the loop only
  sends when a relay address exists. The address comes from the `LASTDB_RELAY_URL`
  environment variable or from saved LastDB Cloud credentials in the home
  (`lastdb_node/src/cloud.rs:110-120`). With neither, the loop sleeps and makes no
  request (`lastdb_node/src/log_sync/spawn.rs:125-137`). The catch-up at start
  skips every database that has no relay address
  (`lastdb_node/src/log_sync/personal/startup.rs:209`).
- **Account and environment.** At start the daemon only reads the saved
  credentials file to pick an environment; with no file it returns at once
  (`lastdb_node/src/cloud/enrollment.rs:117-121`). Registering a device happens
  only in `lastdb cloud setup` and `lastdb cloud restore`.
- **Fresh `lastdb setup`.** Starting the service copies the binaries from the
  unpacked release and writes the service job. The one network call is the
  release-list fetch described above, made to record which release you
  installed (`lastdb_node/src/bin/lastdb/upgrade/service_cmds.rs:77-78`). If it
  fails, setup carries on. `lastdb setup --app <name>` also reads the app
  registry.
- **Update job.** The setup also installs the hourly update check (macOS job or
  Linux timer). On macOS the same job runs `lastdb app upgrade --all` every 15
  minutes; with no apps installed that command makes no request
  (`lastdb_node/src/bin/lastdb/app_cmds/lifecycle.rs:297-299`).

Cases where traffic to LastDB Cloud can happen without your own account:

- **Joined shared database.** If you join a database from a share link, the node
  syncs that database with the LastDB Cloud address of the link's environment
  (`lastdb_node/src/log_sync/mod.rs:88-106`). Its signed headers carry the node
  key.
- **Mailbox.** `lastdb pair` commands and an app that declares the `mailbox`
  extension can read a pairing or app object from the public mailbox host
  without an account (`lastdb_node/src/pairing/transfer.rs:250-258`,
  `lastdb_node/src/exec/app_api/mailbox.rs:110,132`). Only those commands send
  it, and the node does not poll it. Uploading needs a signed-in paid account.

## Anonymous usage counts

On by default. Each event is one small JSON request to the LastDB Cloud API
(`POST /v5/usage`). It tells us that a step happened, so we can see where new
developers get stuck. It never holds your data.

- **What one event holds:** a random install id, the event name, the time, the
  LastDB version and channel (stable, nightly or dev), the OS name (`macos` or
  `linux`) and its major version, the CPU architecture, and for some events a few
  values from a fixed list (for example `nodes: "2"` or `audience: "private"`).
- **The install id:** a random UUID made on first use and stored in
  `<home>/telemetry/install-id`. It is not made from your keys, recovery phrase,
  user name, host name or paths, and LastDB Cloud does not store it with your
  account. There is one exception, described under "The one event the server
  sends". `lastdb telemetry reset-id` makes a new one.
- **What it never holds:** your IP address (LastDB Cloud drops it and does not
  forward it), host or user names, paths, emails, account ids, node or identity
  keys, database ids, app ids, schema names, record contents or counts, exact
  sizes, error messages, URLs or git remotes. The client builds every event from
  one allowlist (`contracts/usage_events`), and LastDB Cloud rejects any request
  outside that allowlist.
- **Where it goes:** LastDB Cloud, which forwards the event to PostHog without
  the IP address and without a person profile.
  The event goes to the LastDB Cloud environment this home uses (the one you
  chose with `--env` or `LASTDB_ENV`, or the one the home is signed up to), so a
  DEV account never sends events to production.
- **How it is sent:** in the background with a 2 second limit. It never delays or
  fails a command, and it is never retried.
- **Events:**
  - Setup: `setup_started`, `setup_done`, `setup_failed`.
  - Developer tools: `dev_init`, `dev_up`, `dev_install`, `dev_check_ok`,
    `dev_check_failed`.
  - LastDB Cloud: `cloud_signup_started`, `cloud_account_created`,
    `cloud_checkout_started`, `cloud_subscription_active` (sent by the server, see
    below), `backup_snapshot_done`, `restore_done`.
  - Apps: `app_publish_dry_run`, `app_publish`, `app_install`, `app_upgrade`,
    `app_uninstall`.
  - Pairing: `device_paired`.
  - Upgrades: `upgrade_rolled_back` (only when you run `lastdb upgrade --rollback`).
  - Health: `command_failed` (the command name and a coarse class such as
    `network` or `auth`, never the error text).
  - Once a day: `daily_active` (buckets such as the number of apps "2-5", and
    whether LastDB Cloud is set up).
- **The one event the server sends:** `cloud_subscription_active` is sent by
  LastDB Cloud, not by your machine, when your paid subscription becomes active.
  So that it can be counted with the earlier steps of the same install, `lastdb
  cloud payment checkout` sends your install id and the version, channel, OS and
  CPU fields of one event along with the checkout request. This happens only when
  usage counts are on for that home. LastDB Cloud hands these values to Stripe as
  metadata on the subscription. It does not write them to your account or payment
  record, and it does not log them. When the subscription turns active, it reads
  them back and sends the one event, with the same allowlist and the same
  forwarding as above: no IP address and no person profile. The event holds no
  account id, email or payment detail. The install id is only joined to your
  subscription inside Stripe's record of that subscription. If usage counts are
  off, nothing is sent with the checkout and no event is sent. Run `lastdb
  telemetry reset-id` before checkout if you want this event to carry a new id.
- **Turn off:**
  - `lastdb telemetry usage off` (and `lastdb telemetry usage on` to undo it).
  - `LASTDB_TELEMETRY=off` (also turns off crash reports).
  - `DO_NOT_TRACK=1` (also turns off crash reports).
  - Throwaway `lastdb dev` nodes, isolated copies and their commands do not
    count as installations. Developer tool events use your existing install
    id and settings. Starting a dev session alone does not create an id.
  - LastDB excludes system and runner temporary directories, local relays,
    GitHub Actions and development builds from production counts. A regular
    home can still count when it is offline or in a custom directory. For a
    disposable home elsewhere, set `LASTDB_TELEMETRY=off` before first use.
  - A fresh DEV setup remembers that scope when a background service starts
    without the original settings. To opt in after moving the home to
    production, run `lastdb telemetry usage on`.
  - DEV traffic stays in DEV. If the command, environment and saved Cloud
    credentials disagree, LastDB skips the event.
  - It is always off when the `CI` variable is set. The first `lastdb` command
    that runs in a home with `CI`, `DO_NOT_TRACK=1` or `LASTDB_TELEMETRY=off` set
    also records the off switch in that home, so the service and the daemon
    stay off when they start without those variables. A later `lastdb telemetry
    usage on` in that home is kept.
- **Check:** `lastdb telemetry status` shows the state, what decided it, and the
  install id. The first `lastdb setup` on a machine prints one line about this.

The code is in `lastdb_node/src/usage.rs` and `contracts/usage_events`.

## App install counts

The first time `lastdb app install` installs an app from the public app registry
on a machine, it tells the registry that the app was installed
(`POST /v5/apps/{app_id}/count`). The registry adds one to the app's total. The
app store shows totals only, and only once a total is large enough to mean
something.

- **What is sent:** the app id and the word `install`. No install id, no node
  key, no version, and no list of your other apps. An app that was installed as a
  dependency is counted the same way.
- **If you are signed in to LastDB Cloud with a paid account:** the request also
  carries a temporary developer API key, issued for this one use and revoked
  straight after. The registry asks LastDB Cloud which account the key belongs
  to and records that this account installed this app. It does that to count one
  install for each account, however many machines the account has. **So the
  registry holds, for a signed-in account, the list of public apps that account
  installed.** It publishes totals only, never who installed what. Such a count
  weighs much more in the store than an anonymous one, because it cannot be
  inflated.
- **If you are not signed in, or the account is not paid:** the request carries
  no credential. The registry adds one to an anonymous total and keeps nothing
  about the sender. As with any request, the registry's web server sees your IP
  address.
- **Never sent for:** an upgrade, an app that is already installed, a private
  app, an app installed from a private list or a local folder, or a dev install.
- **Turn it off:** the count follows the anonymous usage counts. Any of
  `lastdb telemetry usage off`, `LASTDB_TELEMETRY=off` or `DO_NOT_TRACK=1` stops
  it, and it is off when `CI` is set.
- **It cannot break an install:** the count is sent after the install has
  succeeded, and a count that fails is dropped.

The code is in `lastdb_node/src/bin/lastdb/app_cmds/install_count.rs`.

## App ratings

`lastdb app rate <app> <1-5>` sends your rating of an installed app to the app
registry (`POST /v5/apps/{app_id}/ratings`). Nothing is sent unless you run the
command.

- **Who can rate:** a node that is signed in to LastDB Cloud with a paid account
  (or an App Registry alpha grant), for an app it installed from the public
  registry. The command refuses an app that is not installed on the node.
- **What is sent:** the app id, the number of stars, the installed version of
  the app, the time, and a temporary developer API key, issued for this one use
  and revoked straight after. No node key and no list of your other apps.
- **What the registry keeps:** one rating for each account and app. A later
  rating replaces the earlier one. **So the registry holds, for your account,
  which public apps you rated and how.**
- **What is published:** for each app, how many ratings it has at each star
  value, and only once it has enough ratings to mean something. Never who gave
  which rating.
- **The account that owns an app cannot rate it.**

The code is in `lastdb_node/src/bin/lastdb/app_cmds/rate.rs`.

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
`lastdb-upgrade.timer`. To stop the check, run `lastdb upgrade --set-auto off`
(or put `auto = "off"` in `<home>/upgrade/config.toml`); the check then returns before any network call. You
can also remove the job or timer. A manual `lastdb upgrade` always fetches the list.

## App registry and app updates

`lastdb app search`, `recommend`, `info`, `install` and `upgrade` read the signed App Registry
lists from the registry bucket in `environments.json` (`registry_index`). They send
plain `GET` requests with no account and no identifying header. `lastdb app recommend`
fetches the same signed recommendation document for everyone and compares it with the
installed apps on your machine; the list of installed apps is not sent. Installing from a
GitHub source fetches `raw.githubusercontent.com` and GitHub release archives, so
GitHub sees your IP address and the repository you fetch.

On macOS, installing an app also installs a user job
(`com.edgevector.lastdb-app-registry`) that runs `lastdb app upgrade --all` every 15
minutes and the node check above about hourly. To stop it:
`launchctl bootout gui/$(id -u)/com.edgevector.lastdb-app-registry`. A later
`lastdb app install` can install it again. A home other than `~/.lastdb` (one you
chose with `--data-dir`) gets its own job names, the same names with a dash and
eight hex digits added (`launchctl list | grep lastdb` shows them), so set-up of a
second home never replaces the jobs of the first. If a job name is already taken by
another home, `lastdb setup` stops and names the job; `--replace-existing-jobs`
replaces it.

On Linux there is no app updater job. Installed apps update only when you run
`lastdb app upgrade`.

Publishing an app (`lastdb app publish ...`) and the LastDB Cloud commands send data
to LastDB Cloud because that is their purpose.

## Not determined from source

- Whether any release build is compiled without the Sentry feature.
- What LastDB Cloud, the registry bucket and Sentry log on their side.
