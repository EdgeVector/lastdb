# Security

## Reporting a vulnerability

Please report suspected vulnerabilities privately via GitHub's
[private vulnerability reporting](https://github.com/EdgeVector/lastdb/security/advisories/new)
on this repository. Do not open public issues for security reports.

## Data-at-rest posture

LastDB targets a **password-manager-grade** at-rest posture: all user data
encrypted at rest, no plaintext fallback, a documented key hierarchy, and key
material that clears from memory after use.

Current state, in short:

- A home encrypts every block of its run files with AES-256-GCM.
  Records, alternate entries, field key metadata, and all other entries are
  inside those blocks.
- Each hash in storage is blinded with the blind key of its field key.
- Each record file has its own key, derived from the account key and the
  file's plaintext SHA-256. The sealed file is a row in the `cas_blobs` run
  home, so its bytes are also inside the encrypted run file blocks.
- All data keys come from the plaintext `identity.key` seed (owner-only file
  permissions). A person who obtains the seed can derive every data key.

## Key invariants

- **One key root.** A home opens only with the key that wrote its account-key
  proof. A wrong key gets a refusal; the program does not make a new key.
- **No silent key rotation.** No fallback path writes over an existing key.
- **E2E before egress.** The cloud backup sends the encrypted run files,
  record files included. The cloud stores ciphertext only.

## Telemetry and crash reporting

Sentry fault and panic reporting on user devices (`lastdb` and `lastdbd`) is
**disabled by default** and strictly **opt-in**:

- **Off by default:** No Sentry client is created and no requests are sent to
  `ingest.us.sentry.io` unless opted in via `LASTDB_TELEMETRY=1` (`true`/`yes`/`on`)
  or a regular non-symlink `<home>/telemetry-opt-in` file. Setting
  `LASTDB_TELEMETRY=0` (`false`/`no`/`off`) overrides the marker file.
- **Double-pass allowlist:** Every event is rebuilt from scratch in both
  `fold_db/crates/observability/src/fault.rs` (`event_from_tracing` / `capture_panic`)
  and `before_send` (`finalize`), with `default_integrations: false`,
  `send_default_pii: false`, `attach_stacktrace: false`, `max_breadcrumbs: 0`,
  `server_name: None`, and `user: None`.
- **Fields sent when opted in:** compile-time release git SHA, `environment=user`,
  OS name, binary name (`lastdb` / `lastdbd`), sanitized `fault_code`, callsite
  `module::file:line`, optional numeric HTTP `status_code`, code-only stack frames
  matching LastDB crate prefixes (with `abs_path`, `vars`, and source context
  stripped), and compile-time `&'static str` panic literals only.
- **Fields never sent on user devices:** user records, keys, schema or database
  names, file contents or local paths, usernames, hostnames, credentials,
  breadcrumbs, environment variables (including AWS Lambda env vars), and
  free-form error tags (`reason`, `object_key`, `error_field`, `route` are
  stripped on `FaultSurface::User`).
- **Transport IP handling:** Standard HTTPS requests carry the connecting client
  IP at the network layer; EdgeVector configures Sentry's server-side
  "Prevent Storing of IP Addresses" setting on the receiving project.
