# Encrypted bulletin-board gossip spike

This standalone operation explores encrypted peer discovery and direct gossip
after an archive commit. It uses Node built-ins and synthetic data on an isolated
GitHub Actions runner. It does not activate LastDB's gossip contracts or change
the daemon, ExeMem, a primary home, B2, or a deployed cloud service.

**Production decision, 2026-12-04:** Tom chose DynamoDB with TTL for the small
encrypted discovery board. Peer connections carry normal mutation-log hints;
R2 keeps logs/catch-up/restore, and B2 keeps file blobs. The prototype below
remains a filesystem-backed flow demonstration. Its DynamoDB-free operation
does not establish the selected production backend. TTL cleanup is eventual;
the service must enforce contact expiry and current access immediately.

## Run and evidence

The CI command, from the repository root, is:

```sh
node spikes/gossip-bulletin-board/spike.mjs
```

Run it in **Gossip bulletin-board spike**, defined by
[`gossip-bulletin-spike.yml`](../../.github/workflows/gossip-bulletin-spike.yml).
The job is `encrypted discovery and direct gossip (synthetic)` on Ubuntu 24.04
with Node 22. It runs on scoped pull requests or explicit `workflow_dispatch`;
it has no schedule, cloud credentials, or secrets. This is an additional,
nonrequired CI operation; existing merge gates remain unchanged. Do not run the
runtime operation on Tom's machine. Read its actual CI output before reporting
a result; this README records the operation and its limits, not a successful run.

## What the operation exercises

Three peers use independent keys and HTTP listeners bound to localhost. Each
publishes a signed contact card with per-recipient encrypted envelopes to a bounded
bulletin board. Recipients decrypt their envelopes and learn peer endpoints without a
plaintext address list in the board's stored contact payloads.

The issuer signs short leases. Requests prove possession of their subject key;
the service verifies that proof and the lease offline. No DynamoDB nonce store
or per-message DynamoDB log index participates. This is a bounded demonstration
of the authorization shape, not a production replay-prevention implementation.

A sender writes an immutable synthetic log file to a durable filesystem archive
before the issuer publishes its availability. Only then does the sender enqueue
a peer hint. The receiver obtains the published reference, fetches the archived
bytes, and verifies their exact digest before accepting them. The archive is a
**local R2-shaped provider**, not Cloudflare R2 or a qualified provider adapter.

The operation also queues a disclosure for peer C while C's grant is valid,
waits past its expiry, and attempts the actual send. The send must be dropped
under the current recipient gate. A board read with the stale token must also be
refused. Checking permission when an item enters a queue is insufficient.

The output records discovery, direct deliveries, verified file counts, expired
queue drops and the stale-board response. Read those observations to assess the
spike; signing, decryption, integrity and network errors fail the command. This is
a runnable prototype, without a test suite or fixture harness. The operation closes
its own listeners and removes its generated archive; keys stay in memory only.
It owns no durable customer or cloud resources.

## Earlier implementation

- [ExeMem #8, March 2026](https://github.com/EdgeVector/exemem-infra/commit/a98d93feca920b1cbfdbd1958e515150059eec65)
  introduced an encrypted shared connection pool in PostgreSQL. Nodes polled the
  pool and tried their recipient keys.
- [ExeMem #61](https://github.com/EdgeVector/exemem-infra/commit/57fb4b17bf6ba271e1856967936da567b92b5273)
  extracted the active connection mailbox into a DynamoDB-backed messaging
  service. Restoring that service would restore its message writes and polls.
- [ExeMem #139](https://github.com/EdgeVector/exemem-infra/commit/6ac19b1daed00ced05560c017fd4d537ccead17a)
  added R2 bulletin send/read URLs, a paid-sender gate and seven-day lifecycle.
  [Fold #662](https://github.com/EdgeVector/fold/commit/9bef2f466b6cdcc316f241be147887c5dd1535bf)
  supplied recipient encryption and same-user device sync through R2. The latter
  was an object mailbox, not direct network transport. Discovery of message IDs
  and consumer wiring were explicitly deferred.
- [Fold #16](https://github.com/EdgeVector/fold/commit/a0a6a8b913c64131c43ed9f48294e73a8eee253e)
  removed the R2 bulletin client because it had zero callers; the promised wiring
  never landed. The [unused P2P module was also removed](https://github.com/EdgeVector/fold/commit/917fd661757acb24dfa6426729595da073c5c661).

This spike reuses the encrypted-board idea. It does not restore the old mailbox,
its DynamoDB notification dependency, or its access semantics.

## What remains before production

The spike uses **wire version 0**. The gossip protocol contract was withdrawn
on 2026-12-06, and sync stays on the relay. It uses Node Ed25519
signatures and separate X25519 encryption keys. Production Rust currently seals
to the Montgomery form of an Ed25519 identity in its owner proposal path. A port
must choose and specify contact encryption, key binding, canonical bytes and
domain separation; copying this wire format into a runtime is not integration.

Production work still needs:

- An authenticated R2/ExeMem adapter: registered namespaces, bounded immutable
  uploads, qualified multipart completion and reconciliation, durable admission,
  quota/hold authorities, and exact publication receipts. A local filesystem
  cannot establish R2's conditional or crash behavior.
- Grant and encryption-key bootstrap, rotation and expiry policy. Contacts grant
  no database access. Verify current grants before each disclosure and bind
  peer identity to the actual encrypted transport session.
- A scoped DynamoDB board with conditional updates, bounded membership/cards,
  paginated queries and TTL cleanup. Filter expired contacts and recheck current
  access before responding. Preserve continuation on empty filtered pages, and
  prevent stale-card resurrection when TTL removes a revision. Keep registration,
  renewal and lookup separate from normal peer mutation announcements.
- A NAT and reachability strategy, including endpoint validation and a bounded
  fallback relay when peers cannot connect. Localhost demonstrates none of that.
  [ICE](https://www.rfc-editor.org/rfc/rfc8445.html) documents connectivity checks
  and host, NAT-reflexive and relayed candidates; finding an address is not a connection.
- Integration with canonical signed log files, independent published/pending
  lanes, snapshots, inventories, recovery and the versioned contract. B2 remains
  the file-blob store; this spike has no blob or restore implementation.
- LastDB-owned retention and cleanup policy, with ExeMem performing authorized
  opaque deletion. Contact expiry is not permission to delete archived log files.

The operation supplies no production durability, security, scale, latency or
cost result. Its purpose is to expose the integration work behind the proposed
contact-board and direct-gossip path before committing to that implementation.
