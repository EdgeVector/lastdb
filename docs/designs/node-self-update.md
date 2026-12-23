# Contract: LastDB updates itself

Date: 2026-11-27. Status: approved on 2026-11-27 (revision 3 of the design). This file is
milestone M0:
the formats and interfaces that the later milestones build against.

**Built through M7 (2026-11-28).** Every section below is built as written. The maintainers'
primary node runs on `lastdb upgrade` with `auto = "apply"` on nightly since 2026-11-28 (lastdb #1944,
#1948, #1950, #1951, #1952 and #1953 fixed what the first real runs found). A change is
proven by running it, not by waiting for the window: widen `window` for one run, start the
update check, and read `lastdb upgrade --status` and `<home>/upgrade/history.jsonl`.

## 1. Parts and owners

| Part | Owner | Milestone |
|---|---|---|
| `node-release` KMS key and signing-only release role | `EdgeVector/lastdb-app-registry` (`scripts/bootstrap_node_release.py`) | M1, built |
| Pinned public keys | `lastdb_node/environments.json` (prod), runtime DEV config | M1, built |
| Developer ID signing and notarization of the Apple silicon archive | `scripts/release/nightly_package.py`, `scripts/release/macos_sign.py`, release workflows | M2, built |
| `lastdbd --accepted-home-format`, `POST /api/v2/system/prepare-stop` | `lastdb_node` daemon | M3, built |
| List writer, rollout and withdraw workflows | `scripts/release/node_list.py`, `.github/workflows/node-*.yml` | M4, built |
| `lastdb upgrade`, `lastdb service` | `lastdb_node/src/bin/lastdb/upgrade/` | M5, built |
| Updater proof in release CI (built: `scripts/release/node_updater_proof.py`, job `proof` of `node-list-publish.yml`; DEV is listed first, the proof reads that DEV list, PROD is listed only after it passes) | release workflows | M6 |

## 2. Where the lists live

```
<node_index>/<channel>/<target>.json
<node_index>/<channel>/<target>.json.sig
```

- `node_index` per environment:
  - prod: the app registry bucket's base URL for prod + `/node/v2` (`node_index` in `lastdb_node/environments.json`). The tree is versioned by the list grammar. Until move day the writer also writes the same releases and `seq` in the grammar-1 form to the legacy `/v1/node` tree, which released builds read; retire that write and the tree after move day.
  - dev: loaded at runtime from `LASTDB_DEV_ENVIRONMENTS_JSON`, `LASTDB_DEV_ENVIRONMENTS_FILE`, or `~/.config/lastdb/dev-environments.json`. DEV URLs and node release keys must differ from PROD. A deployment that deliberately shares the PROD registry list signing key must explicitly set `registry_list_key_shared_with_prod: true`; this exception applies only to that exact registry key, never a node release key or URL. The release scripts promote a DEV `node_index` that still names the legacy `/v1/node` tree to `/node/v2` so the first post-grammar write seeds the current tree (same dual-write as prod); retire that promotion with the legacy tree.
- `channel`: `stable` or `nightly`.
- `target`: `aarch64-apple-darwin`, the one release target (since 2026-11-29). Each list covers one
  target and validates on its own. Releases before 2026-11-29 also carried Linux archives; no
  Linux list is written any more.
- Objects are public-read, `Content-Type: application/json`, `Cache-Control: max-age=60`.
- A reader uses HTTPS only, follows no redirect, and reads at most 1 MiB per object.

## 3. The list

```json
{
  "kind": "node.list",
  "channel": "stable",
  "target": "aarch64-apple-darwin",
  "generated_at": "2026-12-01T09:00:00Z",
  "expires_at": "2026-12-31T09:00:00Z",
  "environment": "prod",
  "seq": 42,
  "releases": [
    {
      "version": "0.23.29",
      "source_git_oid": "<40 lowercase hex>",
      "published_at": "2026-12-01T08:55:12Z",
      "archive_url": "https://github.com/EdgeVector/homebrew-lastdb/releases/download/v0.23.29/lastdb-aarch64-apple-darwin.tar.gz",
      "archive_sha256": "<64 lowercase hex>",
      "archive_bytes": 31457280,
      "binaries": [
        {"name": "lastdb", "sha256": "<64 lowercase hex>", "size": 40000000},
        {"name": "lastdbd", "sha256": "<64 lowercase hex>", "size": 52000000}
      ],
      "signing": "developer-id",
      "rollout": {"percent": 10, "started_at": "2026-12-01T09:00:00Z"},
      "status": "active",
      "app_api_version": 6
    }
  ]
}
```

Rules. A reader refuses the whole list if any rule fails.
- `kind` is `node.list`; `channel` and `target` equal the path; `environment` is the
  reader's environment; `expires_at` has not passed. The writer gives a list 30 days, and
  the hourly node-rollout job re-signs a list with less than 14 days left.
- The `.sig` envelope's `sig` is Ed25519 over `node.list ‖ 0x00 ‖ SHA-256(list bytes)` by the
  pinned key its `key_id` names.
- `seq` is a positive integer. A reader refuses a `seq` lower than the highest it verified
  for that channel and target. An equal `seq` must have identical bytes.
- `releases` has 1 to 20 entries, ordered by `published_at`, newest first, with no
  duplicate `version`.
- `version`: stable `^\d+\.\d+\.\d+$`; nightly `^\d+\.\d+\.\d+-nightly\.\d{8}\.g[0-9a-f]{9}$`,
  whose last nine characters equal the start of `source_git_oid` (the rule
  `nightly_package.py` already applies).
- `archive_url` starts with `https://github.com/EdgeVector/lastdb/releases/download/` or
  `https://github.com/EdgeVector/homebrew-lastdb/releases/download/` and ends with
  `/lastdb-<target>.tar.gz`. A download may follow GitHub's redirect to its asset host;
  the hash is the check.
- `binaries` names exactly `lastdb` and `lastdbd`. The archive holds exactly these two
  regular files at its top level (the layout `nightly_package.py` writes today).
- `signing`: `developer-id` (Developer ID signed and notarized).
- `rollout.percent` is an integer from 0 to 100.
- `status` is `active` or `withdrawn`. A `withdrawn` entry also carries
  `withdrawn_reason` (one line, at most 200 characters) and `withdrawn_at`.
- `app_api_version` is optional: the app API version the release binds, a positive integer.
  The build writes it into its bundle manifest and the writer copies it from the verified
  manifest; an entry listed before the member existed has none. LastDB does not read it: a
  node knows its own app API. A reader outside LastDB (the App Registry page) uses it to
  choose the app list that the newest release of a channel reads. The legacy tree never
  carries it, because its readers refuse a member they do not know.
- Unknown fields are refused, so a field is never silently ignored.

## 4. The signature

The `.sig` object is the app registry's envelope, unchanged
(`app_identity_crypto::IndexSignature`):

```json
{"alg": "ed25519", "key_id": "<sha256 hex of the 32 public key bytes>",
 "payload_sha256": "<sha256 hex of the exact .json bytes>", "sig": "<base64, 64 bytes>"}
```

- `sig` is an Ed25519 signature over the ASCII bytes of `payload_sha256`, as for the
  registry lists. KMS produces it with `kms:Sign`, `SigningAlgorithm` `ED25519_SHA_512`,
  `MessageType` `RAW`.
- The reader verifies the exact downloaded bytes before it parses them.
- **Pinned keys:** `environments.json` holds prod's `node_release_keys`, and runtime DEV config (`LASTDB_DEV_ENVIRONMENTS_JSON`, `LASTDB_DEV_ENVIRONMENTS_FILE`, or `~/.config/lastdb/dev-environments.json`) holds dev's `node_release_keys` — a list of one or two
  base64 public keys per environment. A list verifies if its `key_id` names one of them.
  Rotation: ship the new key as the second entry in a release, switch the signer, then
  drop the old key in a later release. `lastdb upgrade` accepts no key override and no
  environment override; DEV keys are used only when the binary's environment is DEV.
- **Write order:** the writer uploads `.json`, then `.sig`. A reader that sees a mismatch
  retries once after 2 seconds; a second mismatch means "no update this check", not an
  error.

## 5. Signing role

- One non-exportable KMS key per environment: key spec `ECC_NIST_EDWARDS25519`
  (Ed25519), usage `SIGN_VERIFY`, alias `alias/lastdb-node-release-<env>`.
- One GitHub OIDC role per environment, trusted only for `repo:EdgeVector/lastdb` with
  `environment:node-release` (prod) or `environment:node-release-dev` (dev). It may
  `kms:Sign` that key with `ED25519_SHA_512` and `RAW`, `kms:GetPublicKey` it, and
  `s3:GetObject` / `s3:PutObject` on `node/v2/*` and, until move day, `v1/node/*` in its own
  bucket. Nothing else.
- The `node-release` GitHub environment accepts only protected `main` and holds the role
  ARN and the Apple notarization credentials. No private signing key is stored in GitHub.

## 6. Writers

All writers run `scripts/release/node_list.py`, which:
1. reads and verifies the current list (a missing list starts at `seq` 0);
2. applies one change;
3. writes canonical JSON (the JCS form `app_identity_crypto::canonicalize` produces), with
   `seq` + 1 and a new `generated_at`;
4. asks KMS to sign; uploads `.json` then `.sig`;
5. downloads both again and verifies them with the pinned key before it exits 0.

Changes:
- **publish** (release workflows, after every gate, the attestation check and the asset
  upload): add the entry at the front with `rollout.percent` 100 for nightly and 10 for
  stable; drop entries past the 20th.
- **advance** (`node-rollout.yml`, hourly): for each active stable entry below 100,
  set 50 when `started_at` is at least 24 hours old and 100 when at least 48 hours old.
  `started_at` stays the publish time. A withdrawn entry is never changed.
  A manual dispatch may pass `full_version` to take that one active stable entry to 100
  at once; the owner uses it to skip the wait for one release.
- **withdraw** (`node-withdraw.yml`, dispatch only, inputs `channel`, `version`,
  `reason`): set `status`, `withdrawn_reason`, `withdrawn_at`. Withdrawal is never undone;
  a fixed build is a new version.

Two writers never run at once: every workflow that writes uses the GitHub concurrency group
`node-list-<env>` without cancellation.

## 7. Which release an install takes

- **Install id:** `~/.lastdb/upgrade/install-id`, 16 random bytes as 32 lowercase hex,
  created on first need with mode 0600. It is never sent anywhere.
- **Share:** an install may take an entry when
  `u32_be(sha256(install_id_hex + ":" + version)[0..4]) % 100 < rollout.percent`.
- **Installed release record:** every pair installed from a list keeps its list entry in
  `programs/<version>/release.json`. A pair installed with `--pair` has none.
- **Newer:** an entry is newer than the running pair when its `published_at` is later than
  the `published_at` in the running pair's `release.json`. Version strings are never
  compared: nightly and stable numbers do not sort against each other.
- **Automatic runs** take the newest `active` entry that is newer, in the share, and not
  in `upgrade/rejected`. A running pair with no `release.json` is never replaced
  automatically; `lastdb status` says so.
- **`lastdb upgrade`** (by hand) does the same but ignores the share. `--version` names one
  active entry and ignores the share and `newer`. `--channel` changes the configured
  channel and then behaves like `--version` with that channel's newest active entry.
- **Withdrawn running build:** if the running pair's version is `withdrawn` in a verified
  list, an `apply` install rolls back to `previous` at the next hourly check, outside its
  window. `previous` must not itself be withdrawn; if it is, the install reports and waits.

## 8. Host state

```
~/.lastdb/programs/<version>/lastdb               0555
~/.lastdb/programs/<version>/lastdbd              0555
~/.lastdb/programs/<version>/release.json         0444, the list entry, absent for --pair
~/.lastdb/programs/.staging-<version>-<pid>/      removed on any failure
~/.lastdb/current  -> programs/<version>
~/.lastdb/previous -> programs/<version>
~/.lastdb/upgrade/lock                            flock, non-blocking
~/.lastdb/upgrade/install-id                      0600
~/.lastdb/upgrade/config.toml                     0600
~/.lastdb/upgrade/rejected                        one version per line
~/.lastdb/upgrade/history.jsonl                   one JSON object per attempt
~/.lastdb/upgrade/list-cache/<channel>-<target>.json and .sig   last verified pair
```

`config.toml`:

```toml
channel = "stable"            # stable | nightly
auto = "apply"                # off | check | apply
window = "02:00-05:00"        # local time
service_label = "com.edgevector.lastdbd"
soak_secs = 300
stop_timeout_secs = 600
rss_limit_mb = 16384
```

`lastdb upgrade --set-auto off|check|apply` and `--set-window HH:MM-HH:MM` write `auto` and `window`.

`history.jsonl` fields: `started_at`, `finished_at`, `from`, `to`, `trigger`
(`manual` | `auto` | `withdrawn`), `result` (`upgraded` | `refused` | `rolled-back` |
`needs-human`), `step`, `detail`. No record content, keys of user data, or secrets.

A program folder is removed only when it is neither `current` nor `previous`, only after
a successful upgrade, and never while `previous` is unset.

An automatic run (`auto` or `withdrawn`) that fails after the drain adds its target to
`rejected`, so it is tried once per version. A withdrawn rollback whose `previous` is in
`rejected` only reports. A stop is bounded by the longer of `stop_timeout_secs` and the
job's own stop window plus 120 s (on macOS the window is what launchd granted the loaded job, `exit timeout` of `launchctl print`, never the plist file); when the old process
outlives it, nothing is killed and the old job is started again (or the start is queued on
systemd); exit 4 only when it cannot be.

## 9. Daemon interfaces

### 9.1 `lastdbd --accepted-home-format`

Prints the exact marker text the build opens (today
`format=16\nhome=disk-run\ncas=disk-cas\n`) to stdout and exits 0. It opens no home, takes no
lock and reads no environment. The updater compares the output byte for byte with
the marker of each store, `<home>/databases/<id>/data/laststore-pack-node-v1` (and `<home>/data/laststore-pack-node-v1`, which a home of format 15 or older holds, so that such a home is refused), the node marker that
`fold_db/crates/core/src/storage/disk_pack/run_node.rs` (`read_stopped_node_profile`)
checks. A build without the flag is refused.

### 9.2 `POST /api/v2/system/prepare-stop`

Owner socket only. Request: `{"upload": true, "deadline_ms": 120000, "hold_ms": 300000}`.

The daemon:
1. answers new writes with HTTP 503, `{"error": "upgrading", "retry_after_ms": 5000}`;
2. if `upload` and cloud sync is connected, runs only the send step of the sync turn until
   `acked == head` or `deadline_ms`;
3. answers `200 {"head": n, "acked": n, "cloud": "current" | "behind" | "off", "detail": "..."}`.

Writes stay refused until the process exits, `POST /api/v2/system/prepare-stop/cancel`
arrives, or `hold_ms` passes with no exit; then the daemon accepts writes again. A second
`prepare-stop` while one holds answers with the current state. Held writes stay in the
spool; nothing is dropped.

## 10. `lastdb upgrade`

Verbs: (none), `--check`, `--version <v>`, `--channel <c>`, `--pair <dir>`, `--rollback`,
`--status`, `--auto`, `--clear-rejected <v>`, `--accept-backup-behind`, `--json`.

Exit codes: `0` upgraded or already current; `6` refused before any change (`2` before 2026-12-15); `3` rolled
back; `4` needs a human; `5` busy (another holder of the lock). Each run prints one
sentence that says which.

The switch steps (resolve, download and verify, preflight, drain, strict stop with the
flush receipt, switch, verify, soak, keep or roll back) are as in the design, section 8.
Their order is part of this contract: no step that changes the running service comes
before the drain, and nothing in a download runs before its hashes and signature pass.

The installed apps are part of verify (step `apps`, since 2026-11-30). Before the drain,
on the old build, the upgrade reads through every alternate key that the manifest of each
installed app marks (`via`, a limit of 1, keys only, on the app socket under the app's
id) and runs each app's own probe. It writes nothing. After the new build verifies, each
read the old build served must be served again and each probe that passed must pass
again. If one does not, the upgrade rolls back like a failed verify: the history line has
step `apps` and names the app, the schema and the key, and the version is rejected. A
read or a probe that already failed on the old build is noted and is not held against the
new build. `lastdb app status --check` makes the same reads, so an app whose reads the
node refuses is `red`.

Each build talks only to its own daemon, through its own closed API contract (since
2026-12-12). The program that runs `lastdb upgrade` moves programs, links and the service;
it makes no call to a daemon of another build. It asks the old build's `lastdb` (the one
next to the daemon the job runs) to preflight and drain its daemon and record the apps
(`lastdb upgrade step before`), and writes what that program reports to
`~/.lastdb/upgrade/handoff.json`. After the start, the new build's `lastdb` verifies its own
daemon against the handoff, checks the apps and soaks (`step after`). After a rollback the
old build's `lastdb` checks the old daemon again (`step after --readable`). The handoff and
the step replies are `disk_format::dto_upgrade`; every program in one upgrade must speak the
same `UPGRADE_HANDOFF_VERSION`, checked before anything changes (`step probe`). A build
that has no `lastdb upgrade step`, or another handoff version, is left with that build's
own `lastdb upgrade` (the one `~/.local/bin/lastdb` runs while it is current); this build
refuses with exit 2.

## 11. Service

- **macOS:** `~/Library/LaunchAgents/<service_label>.plist`, `ProgramArguments` =
  `[<home>/current/lastdbd]`, `EnvironmentVariables.LASTDB_HOME` = the home,
  `KeepAlive` true, `RunAtLoad` true, logs in `<home>/logs/`. Default label
  `com.edgevector.lastdbd`, for the default home `~/.lastdb` only. Any other home gets
  `<label>-<8 hex digits of the SHA-256 of its resolved path>` for the service and for the
  update check, unless that home already runs a job under the plain label. Before it loads a
  job, setup refuses a label that launchd holds for another plist or another home
  (`--replace-existing-jobs` overrides). A home other than the default never repoints the
  shared `~/.local/bin/lastdb` link while it points at a working build.
- **Linux:** the CLI still writes `~/.config/systemd/user/lastdbd.service`
  (`ExecStart=<home>/current/lastdbd`, `Environment=LASTDB_HOME=<home>`, `Restart=always`),
  but no Linux release is built or listed since 2026-11-29, so nothing updates it.
- **Update checks:** the existing app-registry job (`com.edgevector.lastdb-app-registry`)
  also runs `lastdb upgrade --auto` every hour. `--auto` only fetches and records outside
  the window, except for a withdrawn running build (section 7).
- **`lastdb service adopt` is deleted (2026-12-13, CLI freeze).** A home that an older
  hand-made or Homebrew job runs moves to the updater by stopping and removing that job,
  then `lastdb setup`. Nothing inside the home moves.
- **Stop window (2026-12-02).** launchd caps `ExitTimeOut` of a user agent at 60 s and then sends
  SIGKILL, whatever the plist file says. `lastdb service install` writes at most 60.
  The updater reads the window from the loaded job (`exit timeout` of `launchctl print`; the file
  value, at most 60, when it cannot), and the preflight refuses a job whose window is below
  `shutdown::NEEDED_STOP_SECS` (50). A clean stop fits: `finish_shutdown` has one budget of 45 s from
  the stop signal (`lastdb_node/src/shutdown.rs`), replacing three independent 180 s waits. A sync
  turn that is in flight ends at the stop signal; what it had not retired stays in the spool and
  goes out after the next start. The handler drain and the background tasks stop 10 s before the end
  of the budget so that the close of the databases keeps its time. The receipt still needs every
  stage to succeed. When the budget runs out, the error names the stage and the node exits by itself.
  Each stage prints `lastdbd: shutdown stage <name>: <ms> ms` to stdout. `lastdb upgrade --status`
  prints the stop window.
- The CLI on PATH (`~/.local/bin/lastdb`) is a link to `<home>/current/lastdb`.

## 12. Release artifacts

- Archives keep today's names (`lastdb-<target>.tar.gz`, `.manifest.json`); the manifest
  `signing` field becomes `developer-id` on macOS.
- macOS binaries: `codesign --force --options runtime --timestamp --sign "Developer ID
  Application: ..."`, then `xcrun notarytool submit --wait` on a zip of the pair. Both
  channels.
- Apple silicon only (since 2026-11-29): both channels build, smoke test and publish only
  `aarch64-apple-darwin`. The stable smoke test (`scripts/release/stable_plan.py smoke`)
  runs that signed, notarized bundle on a macOS arm64 runner. Linux archives are no longer
  built.
- Windows is out of scope.
