# Implementation plan for the unified cloud relay

**Reuse the personal sync engine for every store. Give ExeMem one access rule.** For each authenticated node, database, resource and operation, look up the owner-authorized permission and check whether it is live. A resource can hold entries, segments, snapshots and files. LastDB gives that resource its meaning. The [relay design](unified-cloud-relay.md) defines the full API and storage model. This plan specifies time-limited access and the order in which to build it.

## Who decides what

| Decision | Owner |
|---|---|
| Which node may fetch or push, and for how long? | The database authority signs a permission update on an owner device. ExeMem verifies it and stores one item per node and database, keyed by `USER#<node public key>` and `DB#<database ID>`. Only an owner-authorized update can add a resource, extend the maximum term or change renewal policy. |
| May this transfer start now? | ExeMem uses authenticated node identity, target database and resource, requested operation, current policy, service time and account eligibility. It applies the same check to stream discovery, log pages, file and snapshot bytes, range requests and durable upload finalization. |
| Which device produced this stream? | The node signs the device ID and stream address. The address is database, resource, writer public key and device ID. The device ID distinguishes streams within a node. Devices sharing a node key share its permissions. Independently revoking one of them would require a distinct credential. |
| May a local mutation count as committed? | LastDB checks the signed membership, schema and record rules and, where required, the owner-issued direct-write lease. Receiving bytes and applying a database mutation are separate operations. |
| What is safe to discard? | LastDB chooses a recoverable checkpoint and exact reclaim set. ExeMem executes the instruction against fenced stream heads and object generations. |

## What a 24-hour grant means

The owner can choose three policies with the same permission row. The dates below are UTC. The two resource lists share a lifetime in the first version and every grant is explicitly revocable.

| Owner intent | Signed policy | Behavior when the owner is offline |
|---|---|---|
| Personal backup or ongoing membership | Omit `expires_at` and `renew_until`. | Current named permissions continue until changed. The owner's recovery identity can fetch its backup after a long absence. |
| One day of access | Set `expires_at` to 24 hours after issuance. Omit `renew_until`. | At the deadline ExeMem denies new transfers. Only a new owner-signed update can extend access. |
| Daily access through a fixed final date | Set an initial `expires_at` and an absolute `renew_until`. | The grantee can ask ExeMem to renew its existing scope for up to another 24 hours, within the owner's signed ceiling. After that ceiling only the owner can grant further access. |

For example, at 10:00 on November 28, the owner gives B one day to fetch R1 and push R2. At 10:00 on November 29 new requests are denied if there is no renewal mandate. If the owner also signed a December 5 ceiling, B can request renewal at 22:00 on November 28 and get access until 22:00 on November 29. Removing B at noon on the 28th defeats that renewal in either case. These times are examples, not scheduled operations.

```json
{
  "fetch": ["R1"],
  "push": ["R2"],
  "expires_at": "2026-11-29T10:00:00Z",
  "renew_until": "2026-12-05T10:00:00Z"
}
```

Use the fixed policy by default when someone asks for “one day.” A holder of the grantee key can keep renewing a renewable grant until its ceiling. The ceiling is the full duration the owner is authorizing unless the owner revokes sooner.

The short IDs stand for opaque resource IDs. The [shared example](database-configurations.json) has full IDs for both a fixed and a renewable grant. The [personal example](database-configurations-personal.json) has a standing grant. An owner update replaces the full named row and records its policy revision. An empty row revokes access and removes renewal authority. An expired or revoked named row continues to override the optional public default.

**Renewal through ExeMem.** Add one control operation, `permissions.renew`. The grantee signs the database, its expected row policy revision and its observed active deadline. Its identity comes from the verified signature. The relay extends the existing row to the earlier of relay time plus 24 hours and the signed ceiling. It cannot change either list, the subject or the ceiling. Persist the effective deadline as `active_until`, initially the signed `expires_at`. Allow renewal in the final 12 hours or after a missed renewal while the mandate still holds. An early request returns the current deadline. A lapse denies data access until the renewal succeeds. A fixed grant requires delivery of a new owner-signed update, which any device may forward. A public default has no self-renewal.

A conditional update matches the current row's owner policy revision, mandate and observed active deadline. It changes only the effective deadline. One device can renew for all devices using the same key. Concurrent retries read back the committed deadline, never compound it, and must recheck current scope. Renewals do not increment the database-wide policy revision or invalidate every other member's transfers. An owner edit advances that revision and replaces the row, including its previous renewal state. A stale signed request cannot recreate permissions after removal. No daily background job, bearer token, new signing key or key rotation is needed.

**Expiry and in-flight work.** A relay uses its synchronized service clock and denies at or after the effective deadline. Use the current time again at authorization of a durable push commit and transactionally fence the policy revision. An operation admitted immediately before the deadline can complete after it. Bound byte-transfer requests by size and duration, and reauthorize each new range, part or continuation. Newly fetched chunks and already-delivered plaintext cannot be recalled. Keep expired and revoked named rows as denies while the database exists. DynamoDB TTL is suitable for disposable nonces and receipts after their retention horizon. Asynchronous deletion cannot enforce these deadlines. [AWS DynamoDB TTL](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html) · [DynamoDB transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html)

**The existing write lease stays in LastDB.** The owner already publishes one database-wide lease covering eligible writers. A node evaluates its signed membership, lease expiry and eventual signed closing positions. ExeMem may transport those encrypted entries, including a renewal issued by an owner device. It cannot issue an offline direct-write lease. A valid relay grant alone lets a member deposit a proposal when authorized. A still-valid local lease alone cannot upload after a cloud revoke. An owner-signed change published before revocation retains its normal history semantics. [Existing lease design](write-leases.md)

### Prepare an owner-signed permission update

The first implementation provides two offline CLI operations. Set the database and user keys and expected revision in a copy of the permission configuration. Sign it using the existing node identity and verify it against a database ID and owner key obtained independently.

```sh
lastdb --data-dir /path/to/owner-home share sign-permissions permissions.json --out signed-permissions.json
lastdb share verify-permissions signed-permissions.json --database-id "$DATABASE_ID" --owner-key "$OWNER_PUBLIC_KEY"
```

The signature covers a dedicated relay-v2 operation domain and the deterministic JSON encoding of the validated database, revision and complete replacement rows. The verifier returns the digest used for an idempotent receipt. A verified file can be forwarded without exposing the owner's private key. Signing and verification perform no cloud operation. A home connected to a scoped relay can register its authority using its existing signed birth, install the signed file, inspect its own current scopes and renew a timed grant. All four requests use the same node identity and device as sync.

```sh
lastdb --data-dir /path/to/owner-home share relay register signed-birth.json
lastdb --data-dir /path/to/owner-home share relay apply signed-permissions.json
lastdb --data-dir /path/to/member-home share relay current "$DATABASE_ID"
lastdb --data-dir /path/to/member-home share relay renew "$DATABASE_ID"
```

These commands manage the scoped permission records. The v1 transfer endpoints still enforce their existing policy until the data-plane cutover. An operator can use the scoped status response to verify staging, but must wait for the transfer fence before announcing that a database has migrated.

## Access without individual grants

Create a database closed. Personal recovery needs only a standing grant for the owner's node. A second device with the same key uses that row and starts its own stream. For a share or organization, use one published resource and one pending resource under the same database ID. An active receiver can fetch published data and may push encrypted proposals even when their local schema write grant is empty. Within a share, only the publisher can fetch pending data. A deliberately fetch-only audience gets no push scope. A local schema grant and a relay push permission answer different questions.

An owner may optionally grant fetch on named resources to any authenticated node. Explicit named rows take precedence, including denials. Public fetch exposes ciphertext to that audience and LastDB still controls decryption. Keep wildcard push disabled for the initial release. It would let arbitrary nodes consume the owner's storage budget. If open submissions become a product requirement, the owner could explicitly sponsor a quota-limited, authenticated, push-only inbox using the same resource API. It would grant no right to alter published history. No anonymous transfer is required for the three use cases.

## Implementation sequence

| Step | Reuse and change | Exit condition |
|---|---|---|
| 1. Define one signed wire contract | Extend `relay_protocol` with resource and device in the signed address, typed fetch/push, owner permission updates and bounded self-renewal. Share the pure permission evaluator between the reference relay and ExeMem. Keep the existing Ed25519 verifier, request timestamps, nonces, log/blob request types and error conventions. | Both relays agree on the signed bytes and policy decision. The signed writer matches the node on every append. The current v1 signing preimage omits the device header, so the new scoped contract explicitly binds it. |
| 2. Admit operations through one relay gate | Adapt ExeMem's storage-service `auth.rs`, `store`, `log.rs`, `segment.rs`, `blob.rs` and existing stream-head transactions. Add the user-keyed permission table, signed revision updates, scoped listing and renewal. Move transfers behind an authenticated streaming endpoint over existing private object storage. | New operations, retries, byte ranges and upload commits enforce scope, expiry and revoke. A push-only caller cannot enumerate the inbox. The old provider URL cannot bypass admission for a migrated database. |
| 3. Generalize the personal engine at the store boundary | Extend `log_sync/personal/database.rs::SyncDatabase` with the selected native store, resource binding, identity, keys and local acceptance rules. Reuse `outgoing`, `incoming`, `apply`, snapshots, restore, reclaim and writer-qualified heads. Scope work scheduling and durable cursors by database/resource. Keep personal recovery-seed derivation at store opening. | Single-node and multi-device operations preserve existing signed histories. The same store entry point handles an owned and a received database. Mutation and outbox entry commit atomically, as do replay position and applied state. |
| 4. Move sharing onto those entry points | Enable native capture in `host/owned/store.rs` and `registered_share/store.rs` together with the switch away from their post-commit mirror. Preserve `mutation_log` grant checks, `lease_publish`, member lease checks and publisher decisions. Publish an accepted proposal with all dependencies available in the published resource. | A member restores using published data alone. A publisher recovers unsettled proposals independently. An owner crash or two owner devices retrying produces only one accepted public mutation. Organization membership changes use the identical path. |
| 5. Cut over and remove the alternatives | Backfill owner-signed policy and verify positions, resource bindings, files and checkpoint digests. At the per-database switch, fence all older routes and drain outstanding provider URLs. Remove the role-derived relay index, shared mirror, JSON cursors and full-history replay after equivalence and fresh recovery are demonstrated. Keep LastDB membership history and both shared logs. | Production has one active cloud API, one payload format and one sync engine. A rollback cannot reopen revoked access. Normal personal, shared and org operations pass the existing CI release gates. |

Steps 2 and 3 can proceed independently after the contract is fixed. Step 4 needs both for its end-to-end proof. Keep production on the current path until the new path meets the cutover criteria. A permission table or a successful relay build alone does not establish recovery correctness.

## What must be demonstrated in CI

Use the existing personal recovery, sharing, lease, People organization and relay product-operation workflows. Record the source revision, operation outcomes and restore comparisons in their normal CI artifacts.

- **Personal.** Back up one node and restore after reclaim. Run independent devices of the same node concurrently, restart, then restore a fresh device and compare records, files and stream heads.
- **Sharing and org.** Exercise a fetch-only reader, a member that can fetch published and push pending, and a leased direct writer. Have a publisher settle a proposal, reclaim, then restore a fresh member with pending fetch denied. Two different writer keys using the same device ID must keep independent positions.
- **Access lifetime.** Show a fixed grant expiring, a bounded renewal while the owner is offline, refusal at the hard ceiling, concurrent renewal by two devices, owner revocation racing renewal and revocation before upload commit or a new byte range. A revoked named user must stay denied even when a public default exists.
- **Cleanup.** Compare the restored checkpoint and tail with live records and files. Confirm receipts and unsettled proposals survive a retry, and the cloud inventory accounts for retained objects. Track any changed operational workflows in the existing failure-review inventory.

The [LastDB integration](https://github.com/EdgeVector/lastdb/pull/1967) and [ExeMem integration](https://github.com/EdgeVector/exemem-infra/pull/1023) are the starting point. Personal multi-device recovery after reclaim has CI evidence. Time-limited relay grants and fresh shared and org recovery after reclaim still need implementation and product evidence.
