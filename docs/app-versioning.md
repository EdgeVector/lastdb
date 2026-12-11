# App versioning

LastDB apps use [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html).
Each app has its own release history. Its version does not track the LastDB
program, SDK, age, or the number of releases in another app.
Registry channels are distribution lanes: an existing `stable` channel may
carry an experimental 0.x app. The explicit compatibility stage and SemVer
number describe its API promise; the channel name does not promote it to 1.0.

## Compatibility promise

An app documents its supported public contract in `VERSIONING.md`: CLI commands
and options, machine-readable output, MCP tools where provided, configuration,
schema identities, keys, and preservation of existing data. Implementation
details, internal counters and independently versioned dependencies have their
own versions.

For stable apps (`1.0.0` and later):

- MAJOR changes the public contract incompatibly. Removing a command or changing
  a JSON envelope, key layout, or supported dependency major requires this review.
- MINOR adds compatible functionality.
- PATCH makes compatible fixes, including documentation and release tooling.

An experimental app uses `0.MINOR.PATCH` and states why its public contract is
still unsettled. Breaking changes increment MINOR; compatible fixes increment
PATCH. Experimental does not mean new, unused, or permitted to lose data.

Promotion to `1.0.0` requires a reviewed contract, no unresolved known critical
or high-severity app defect, and accepted-source CI product operations covering
the supported interfaces and preservation of existing data across an upgrade.
Review the actual results before publication. Source alignment alone cannot
establish readiness. Publish a release only after its normal required gates pass.

## Dependencies

`lastdb-app.json` maps app IDs to npm-style SemVer ranges. Declare the oldest
version actually required, with an upper compatibility boundary. Do not raise
minimums merely to match a release cohort. For example, Org `^1.0.17` accepts a
compatible People `1.0.18`. Under npm caret rules, `^0.13.1` excludes `0.14.0`
and `1.0.0`, while `^1.0.0` accepts compatible `1.x` releases.

When an app supports both the preceding experimental release and a stable
release, publish that support explicitly, for example `^0.13.1 || ^1.0.0`.
Upgrade this parent first, then the dependency. Remove legacy support only in a
later deliberate compatibility change. Native installation resolves transitive
dependencies, retains installed versions satisfying every constraint, and
installs or changes any transitive dependency automatically, with no approval
step (`--exclude-app <app>` refuses an app anywhere in the closure). An
upgrade of an installed app, including from the background updater, also
applies automatically when its install steps or access change. Unresolved
conflicts fail before activation; do not bypass them by editing receipts.

Sources: [npm node-semver range rules](https://github.com/npm/node-semver#ranges),
[dependency installation](app-api.md).

## Source alignment

Every first-party app keeps `app-versioning.json` beside `lastdb-app.json`:

```json
{
  "policy_version": 1,
  "stability": "stable",
  "compatibility_contract": "VERSIONING.md",
  "version_sources": [{"path": "package.json", "keys": ["version"]}]
}
```

The manifest is always checked. List every additional release-version producer
(JSON or TOML) under `version_sources`; use `[]` when the manifest is the sole
producer. Document legacy packages and independent schema/config versions that
are excluded. Runtime version output should derive from a declared source.

Vendor `scripts/check-app-versioning.py` from this repository unchanged and run
it with Python 3.11 or later in the existing source gate. It checks SemVer,
stability, source equality, contract presence, and dependency declaration shape.
The native publisher validates full range syntax and signed dependency
resolution. The source check does not inspect behavior or automatically choose
a release increment; compatibility review remains part of release ownership.

Keep the same app version, source commit and dependency map across environments
and channels. A published version is immutable. Preserve each app's established
channel coverage; a patch does not make an experimental app stable.
