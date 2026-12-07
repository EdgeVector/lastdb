# reference_relay

In-repo, single-process, local-filesystem relay harness implementing `relay_protocol::Route` for `lastdb dev` sessions and isolated CI proofs.

## What it does

- Runs as a single process bound to loopback (`--listen 127.0.0.1:0`, or embedded in-process by `lastdb dev`) and persists logs, segments, blobs, and presign state under a local `--data-dir`.
- Verifies HTTP `nodeSignature` headers and gates log/blob access from a per-database grant index rebuilt on open from publisher-signed `birth` and `grant` entries.
- Supports proof-only fault injection and rate/size simulation flags (`--max-blob-bytes`, `--refuse-first`, upload/download throttling, and `--announce-revision`), and includes the `entry_audit` verification binary.

## Scope ceiling (hard boundary)

`reference_relay` is strictly a single-process, local-filesystem harness for `lastdb dev` and isolated CI proofs (such as `.github/workflows/log-sync-proofs.yml`, `people_reference_sharing`, and `relay_probe`).

**Never add any of the following to `reference_relay`:**

- Multi-tenant authentication or account management
- Billing or eligibility checks
- Durable cloud object-store backends (S3, R2, or similar)
- Horizontal scaling or distributed coordination
- Fleet garbage collection

All hosted, multi-tenant, billing, and durable cloud-storage capabilities belong exclusively in the private `EdgeVector/lastdb-infra` repository.

## Mechanical enforcement

`scripts/lints/source_lints.py` (`_check_reference_relay_ceiling`) enforces this boundary on every PR and `main` push:

- `reference_relay/Cargo.toml` may declare only the local dependencies in `REFERENCE_RELAY_ALLOWED_DEPS` and must not declare `dev-dependencies` or `build-dependencies`.
- `reference_relay/src/**/*.rs` must not contain cloud object-store or AWS SDK/service markers.
