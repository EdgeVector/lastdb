# LastDB cloud relay design

**Proposed design.** This design specifies the target for the LastDB node, the reference relay and ExeMem. The current service still derives access from LastDB roles. The [current wire reference](relay-protocol.md) documents that service. The [sharing design](unified-sharing.md) covers the node's grant and moderation rules.

**ExeMem answers one data-access question. May this authenticated user fetch from, or push to, this resource in this database?** DynamoDB holds that answer under the user's key. LastDB uses its existing personal database machinery to sign, encrypt, upload, replay and restore every database. Single-node, multi-device, sharing and organization are LastDB use cases. They do not appear in a relay request or DynamoDB permission row.

The [implementation plan](unified-cloud-relay-plan.md) maps this design to the existing code and specifies 24-hour grants, owner renewal and bounded renewal through ExeMem.

## 1. Identities and ownership

| Identifier | Meaning |
|---|---|
| User key | The public node identity that signed the request. Devices restored from the same personal recovery phrase share this identity. Each device has a distinct device ID. An ExeMem subscription or email address is not the identity of a recipient. |
| Database ID | Stable, self-certifying database identity. Registration establishes the authority that may replace permissions and issue cleanup instructions. The publisher's account pays for storage and transfer under the applicable plan. |
| Resource ID | An opaque identifier, scoped to the database. LastDB creates it, records its purpose in the signed database configuration and distributes the relevant descriptor and keys to authorized devices. |
| Writer stream | A chain identified by database, resource, writer key and device ID. A position includes sequence number, entry hash and order value. Two users can choose the same device ID without sharing a position. |

LastDB owns database keys, record rules, signed membership, direct-write leases, pending decisions, recovery correctness and retention. ExeMem authenticates requests, checks permissions and account eligibility, stores and routes ciphertext, and performs explicitly authorized cleanup. A storage acknowledgement says the bytes are durable. Only a LastDB node can decide that those bytes change a record.

## 2. Permissions and DynamoDB

A permission update names one database and contains one or more **complete user rows**. The only data capabilities are `fetch` and `push`. The example below uses aliases for readability. The checked-in [personal](database-configurations-personal.json) and [shared](database-configurations.json) documents use full identifiers and the [JSON Schema](database-configurations.schema.json).

```json
{
  "database_id": "D",
  "expected_revision": "7",
  "users": {
    "A": { "fetch": ["R1", "R2"], "push": ["R1", "R2"] },
    "B": { "fetch": ["R1"],       "push": ["R2"] },
    "C": { "fetch": ["R1"],       "push": [] }
  }
}
```

User B can download R1 and append to R2. B cannot list R2's entries or retrieve a file from it. LastDB knows that R1 is published history and R2 is pending submissions. ExeMem needs only D, B, the target resource and the operation.

### Physical records and access patterns

A user permission item has the **user** as its partition key and the **database** as its sort key. The authenticated user key comes from signature verification. A user key in a data request body cannot select another user's permissions.

| DynamoDB partition key | Sort key | Contents and use |
|---|---|---|
| `USER#B` | `DB#D` | B's complete `fetch` and `push` lists in D and the revision at which this row last changed. This is the authorization lookup. |
| `DB#D` | `CONTROL` | Control public key, lifecycle state, active policy revision and billing reference. Stores no membership list. |
| `DB#D` | `PUBLIC` | Optional default for authenticated users with no explicit row. Its `push` list must be empty. |
| `DB#D` | `UPDATE#revision` | Digest and receipt of a committed signed update. Supports idempotent retries and conflict diagnosis. |

For example, the DynamoDB item for B above has `PK = USER#B`, `SK = DB#D`, `fetch = [R1]`, `push = [R2]` and `changed_at_revision = 8`. It contains no device list, database type, role or lease duration. A user with access to ten databases has ten permission items. A database with ten thousand members has ten thousand separate user items.

- **Access to a known database.** Read the database control row, explicit user row and optional public default together with a transactional read from the permission authority. If the explicit row exists, use it in full. Otherwise use the public fetch default, if present. Missing permission denies the request. An unavailable authority store fails closed.
- **List my databases.** Query the authenticated user's partition with the `DB#` sort-key prefix and follow pagination. Return only active, nonempty memberships and the caller's own allowed resources. A push-only user can learn a destination ID without seeing its contents. Public links can be opened by known database ID. They do not create a global discoverable catalog. LastDB verifies a signed invitation or catalog before attaching a database.
- **Remove a user.** Replace that user's lists with two empty arrays, retaining the row. This also blocks a public-fetch fallback. A fresh grant can replace the empty row. To return someone to public-only access, the authority must explicitly grant the intended public fetch resources.
- **Data storage.** Keep stream heads, sequence indexes, blob metadata and durable upload reservations in database/resource-scoped storage. Namespace provider object keys by database and resource, then digest. One encrypted object uploaded to two resources has separate access bindings. Knowing a digest grants nothing.

### Time-limited access

The owner can grant standing access, fixed access until `expires_at`, or access renewable in 24-hour windows up to a signed `renew_until`. ExeMem stores these bounds on the named user row and initializes its effective deadline, `active_until`, from `expires_at`. An authenticated renewal can extend that effective deadline only within the unchanged scope and ceiling. An owner update replaces the policy and renewal state. A fixed grant can be extended only by a new owner-signed update. Empty or expired named rows continue to override public fetch. ExeMem checks its clock at transfer and commit admission. The [grant lifecycle](unified-cloud-relay-plan.md#what-a-24-hour-grant-means) specifies concurrency, missed renewals and expiry. LastDB's direct-write lease is independent.

### Updates under concurrency

The authority signs the database ID, protocol, expected revision and exact update body. Each named user row replaces both operation lists. Unnamed users keep their permissions. ExeMem validates identifiers, sizes and ownership, then atomically writes the named rows, checks and advances the control revision, and stores the receipt. Reject duplicate JSON keys or resource IDs and unknown permission names before applying a signature-authorized update. An identical retry returns the original result. A different update against a stale revision returns a conflict. The caller must reconcile with the current signed configuration. Ordinary fetch or push permission confers no authority to edit permissions.

An ordinary membership change costs one user-row write plus the shared revision and receipt. A bounded multi-user update is all-or-nothing. Reject an oversized atomic request before writing anything. For a larger enrollment LastDB sends a sequence of explicitly versioned batches, with each batch visible at its own commit. Create new groups closed and grant access only once their recoverable data and keys are ready. A user row is bounded by the number of resources that user can access in one database, independent of group size.

DynamoDB transactions support at most 100 distinct items and a 4 MB aggregate. Each item is limited to 400 KB. Batch sizing must include the control and receipt items. Authorize using the base table in the authoritative Region. A secondary index, eventually consistent replica or cached positive decision cannot authorize a transfer after a revoke. A permission row's last-change revision may lag the database revision when someone else's row changed. [DynamoDB transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html) · [Item limits](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html) · [Read consistency](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html)

## 3. The three use cases

| LastDB configuration | Fetch | Push |
|---|---|---|
| Single-node, cloud-backed | A can fetch R1 for recovery. | A pushes its changes and snapshots to R1. A local-only node has no relay connection. |
| One person, several devices | Exactly the same row for A. Each device fetches the streams it needs after its saved positions. | Each device signs and pushes on its own stream under A. Adding a device requires no permission update. |
| Shared or organization | The owner fetches R1 and R2. Active members fetch R1. Only the owner fetches R2. | The owner pushes to both. Contributors push to R2. Configured direct writers can push to R1 and can submit through R2. An observer's push list is empty. |

R1 and R2 are labels used in this document. They have the same transport format, the same API and independent positions under one database ID. LastDB maps membership into permissions. An organization can mix observers, contributors and direct writers in the same database. LastDB checks any required lease and schema-specific restrictions before applying an entry. A contributor may deposit an encrypted proposal even when its eventual mutation will be refused.

## 4. One data format and one sync engine

The signed entry, encrypted record/schema payload, segment, file blob and native snapshot formats come from the personal implementation. Every database uses the same encoder, decoder, signer, sender, receiver and restore code. Configuration selects the store, resource bindings, keys and LastDB acceptance rules. All participating implementations use the shared protocol crate. An ExeMem handler never selects a codec based on a database category.

| Stored unit | LastDB responsibility | Relay responsibility |
|---|---|---|
| Entry or segment | Sign the domain, chain position and content. A segment packages an ordered sequence of canonical entries. Seal record and schema bodies and verify entries on receipt. | Store immutable bytes under the signed request's database/resource/stream address. Track sequence, size, digest and committed head. |
| File or snapshot chunk | Encrypt locally, name by digest and publish its reference only after upload acknowledgement. | Store isolated bytes, verify declared size/digest on commit, and apply the resource's transfer permissions. |
| Snapshot and tail | Publish a signed checkpoint of the recoverable native store state and covered stream positions. Verify the checkpoint, install it, then replay the uncovered tail. | Serve committed objects, checkpoint references and tails. Apply a separately authorized trim or deletion plan. |
| Grant, lease, proposal or decision | Sign, encrypt where applicable, validate and apply under LastDB rules. | Handle payload bytes and transfer permissions. No role or entry-kind interpretation is needed for admission. |

A new stream has an end-to-end verifiable binding to its database, resource, writer and device. The target uses a signed stream descriptor covering that tuple and its chain anchor. The owner-signed database configuration identifies the resources. A writer cannot use the same signing chain in two resources: the first entry on a new stream must commit to its scoped descriptor as a signed dependency, and later entries chain to it. The relay checks that the authenticated pusher owns the target stream. A device that can publish and propose uses independent streams. Verify bindings on fetch as well as push. For an existing personal chain, the migration checkpoint binds the exact historical head and resource, preserving previously signed bytes.

**Write and push.** The node validates a mutation, seals its payload, signs it and persists it in the personal engine's spool in the same native transaction as the local write. A sender uploads required blobs, pushes an ordered batch and checks the exact acknowledged head before advancing its durable cursor. A crash after the relay commits but before the local acknowledgement resends identical bytes. The relay acknowledges an identical duplicate and refuses a different hash at the same position. Competing appends condition on the expected previous head. Streams advance independently.

**Fetch and apply.** The node discovers only fetchable resources, pages their streams and resumes at the first unprocessed position. It verifies signatures, resource identity, previous hash, ordering, dependencies and LastDB grants/leases. It decrypts locally and applies the personal engine's conflict rules for the fields, external file and inline file. The applied state and stream head share one native transaction. A gap stops that stream until replay or checkpoint recovery supplies the missing history. A changed hash at an accepted position is a conflict. A relay cannot turn arbitrary stored bytes into an accepted database write.

### A proposal from submission through recovery

1. The contributor seals the proposal to the owner and pushes it to R2. The owner fetches it and applies LastDB's schema, authorship and record rules.
2. All owner devices derive the same opaque operation ID from the proposal identity and hash. A generic conditional append in R2 reserves the decision under that ID and the authenticated owner's key. The first committed decision wins. A retry gets the saved receipt. A competing owner device reloads the chosen decision. A contributor cannot reserve an entry in the owner's namespace.
3. For an acceptance, an owner device pushes a self-contained, publisher-signed change to R1 with the same operation ID in R1's owner namespace. It includes authenticated attribution where record ownership depends on the original author. Its public dependencies are fetchable from R1. A private correlation ID is never a dependency a reader must retrieve.
4. After the R1 acknowledgement, the owner marks the R2 decision settled. If it crashes, another owner device can finish from the recorded decision. The once-only R1 receipt identifies an already published change. A refusal settles privately. Proposals wait while all owner devices are offline.

## 5. Relay API and authorization

Keep a single logical API for metadata and transfers. `fetch` and `push` name permissions across its operations. Existing log/blob operation names can be retained. Requiring a signed resource on data routes changes the v1 contract: introduce the scoped wire as a new protocol major under `/relay/v2/`, generated once from `relay_protocol`. These operation names describe the target API. The installed v1 routes remain the reference during migration.

| Operation | Required check | Result |
|---|---|---|
| Register database | Proof binding database ID to configuration authority and billing eligibility | A new closed scope. Replays with the same binding are idempotent. A different binding conflicts. |
| Apply permissions | Authority signature and matching revision | Atomic update of the specified users. Returns committed revision and receipt. |
| Renew own access | Signed request by the named node, current renewable row and matching policy revision | Extend that row's effective deadline within the existing scope and owner-signed ceiling. Return the effective deadline. |
| List my access | Authenticated caller asking for its own memberships | Paginated database/resource IDs and operation lists. No listing of other users' permissions. |
| List streams, fetch entries/segments, list/fetch blobs | `fetch` on the exact resource | Scoped metadata or verified bytes. A cursor, digest or range request undergoes the same authorization. |
| Append entries/segments, begin/transfer/commit blobs | `push` on the exact resource | Durable acknowledgement for the caller's upload or stream. Push-only responses expose no other writer's state or object-existence oracle. |
| Trim log, drop objects, erase database | Fresh authority-signed instruction with matching inventory/head preconditions | Execute only the authorized deletion. Ordinary pushers cannot overwrite history, settle another party's proposals or erase data. |

A signed data request binds method, path and protocol to the caller's public key, database ID, target resource, body digest, issuance time and nonce. Include the writer/device address, pagination cursor or transfer range in the signed parameters as applicable. Authenticate first, check scope and permission, then touch data. Timestamp bounds and one-use nonces limit replay. A retry signs a new request for the same immutable operation. Data-entry signatures remain independent of the chosen relay.

```mermaid
sequenceDiagram
    participant N as LastDB node
    participant E as ExeMem
    participant D as DynamoDB
    participant O as Private object storage
    N->>E: Signed request for a resource
    E->>D: Read user permissions and policy revision
    alt Permission missing
        E-->>N: Denied
    else Fetch permitted
        E->>O: Open scoped object
        E-->>N: Stream encrypted bytes
    else Push permitted
        E->>O: Stage immutable bytes
        E->>D: Commit metadata if revision and head match
        E-->>N: Durable receipt or conflict
    end
```

A fetch authorization is checked at admission. For durable mutation, transactionally condition the final head or blob-metadata commit on the same active control revision used for the permission decision. If it changed, resolve the current rows again. Where the operation carries an opaque once-only ID, conditionally store its receipt under the database, resource and authenticated author in that same commit. An exact repeat returns the saved result. Conflicting bytes cannot replace it. On such a conflict the same authenticated author may fetch its own receipt and recover the chosen stream position. No append or blob commit can slip through after a completed push revocation using an older authorization. Every continuation, new GET, range retry and multipart commit reauthorizes. A long transfer already admitted may finish. A revoke cannot recall bytes already received.

**Blob delivery.** The current service issues provider URLs valid for up to 15 minutes. Such a URL can outlive relay revocation. The target serves clients through an authenticated streaming endpoint in front of private storage. It checks current permission when a transfer starts, then streams bytes without buffering the complete file in Lambda or handing the client a reusable provider URL. A transfer handle binds user, database, resource, digest, direction and expiry. Staged uploads stay invisible until commit rechecks push. An expired or revoked upload can be discarded. Apply the same rules to segments and snapshot chunks. Revocation changes permission rows and requires no data-key rotation.

## 6. Restore, retention and destruction

Restore requires the database's identity/configuration and the keys appropriate to the caller. Owner recovery can derive the personal identity from the recovery phrase. A member obtains its resource descriptors and decryption material from its signed invitation or recovered LastDB catalog. A membership listing alone cannot decrypt a database.

1. Select the newest complete, authority-signed checkpoint for the resources being restored. Verify its database/resource binding, manifest digest, content hashes and covered positions for each writer and device.
2. Install into a fresh, exclusively reserved destination. A partial download never replaces a working home. Resume verified chunks or restart against the same checkpoint.
3. Replay the tail from each signed position. Without a checkpoint, replay from the authenticated genesis when retained. A cursor below the retained floor returns `410 trimmed` and the client rediscovers a recoverable checkpoint.
4. A member's published checkpoint contains records and verification state visible to that member. The publisher must build it from an isolated published-state store or a verified projection of native files. Copying the owner's entire home would also copy private moderation state. Pending bytes, private proposal dependencies, private manifests and private file references must stay out. An owner recovering moderation state restores its separately scoped pending checkpoint and tail.

### When a cloud object can be removed

LastDB pins a new checkpoint and all referenced files before announcing it. The previous recoverable checkpoint stays available until the replacement checkpoint and its tail are committed. LastDB computes reclaim candidates. Its signed instruction names the resource, committed checkpoint, expected writer/device positions, retention floors and exact digests.

ExeMem compares the instruction with committed heads and an inventory generation that changes when a stream appears, including a stream with a gap. It fences concurrent appends and active upload reservations. If the inventory changed, the operation returns a conflict and LastDB recomputes. Large plans use bounded, individually fenced, idempotent batches. Floors advance monotonically. Physical removal follows a durable tombstone and checks the object generation so that retrying a deletion cannot erase a later upload.

Pending and published retention are independent. LastDB retains unfinished decisions, their attachments and once-only receipts while an owner might retry. An expired upload reservation must revalidate its blobs before the referencing append can commit. ExeMem never decides that a database object is obsolete based on its age or encrypted contents.

## 7. Operations, failure and rollout

Initially each environment uses one authoritative DynamoDB Region for all permission rows. This makes listing a user’s databases a query against one authority. Data storage may be routed elsewhere. The publisher sponsors the database's usage. ExeMem keeps account eligibility and metering separate from transfer permissions. Account state may restrict a permitted operation and cannot grant it. A secondary relay must have independently authenticated current permissions before serving private data. If current policy cannot be established, fail closed. Signed LastDB data stays portable. A failover cannot re-enable a removed user through an older policy.

| Condition | Expected behavior |
|---|---|
| Invalid signature, expired request or reused nonce | Refuse authentication. A client retry uses a fresh signature. |
| Unknown or disallowed private resource | Deny without disclosing contents or existence. Missing objects are distinguishable only after authorization. |
| Changed policy revision, conflicting stream head or stale cleanup fence | Return conflict. Re-read authorized state and recompute. |
| Quota or provider backpressure | Bound retries, retain the durable spool and report the stalled database and operation. |
| Payment restriction or node-side moderation refusal | Report the reason at the responsible layer. A refused proposal never changes a published record. |

Monitor authorization decisions by operation and outcome, revision conflicts, append conflicts, retry age, restore failures and cleanup failures. Record revision and correlation IDs as needed. Keep private payloads, tokens, recovery phrases and body contents out of logs. DynamoDB storage, object authorization and billing stay isolated by environment.

### Cutover order

1. Finish moving shared stores onto the personal engine's native spool, replay and checkpoint code. Preserve recoverability of existing personal histories.
2. Bind separate, independently positioned public and private streams to their resources. Verify that a member can apply an acceptance and perform a fresh restore with pending fetch denied.
3. Provision the user-keyed DynamoDB permission table and authenticated transfer endpoint. Register each database closed, install signed user rows and verify its reachable heads, snapshots and file digests against the source.
4. Switch each database to the scoped API only after fencing every previous database-wide data path. Drain or invalidate outstanding provider URLs before declaring immediate revocation. Permit rollback only to a path that enforces equally restrictive permissions.
5. Retire v1 role parsing, database-wide access and the legacy shared outbox once every retained history has a verified recovery path. All database configurations then use one active API and data format.

### Release evidence

| Product operation | Required evidence |
|---|---|
| Single-node backup and recovery | New home restores the expected records, files and checkpoint tail after reclaim. |
| One user on multiple devices | Two or more devices with the same user key converge through concurrent edits and restarts. Fresh restore agrees with replay. |
| Shared and organization | A fetch-only member and a push-only contributor receive exactly their permitted operations. A leased direct write and an accepted proposal converge. A fresh member restore after reclaim uses zero private fetches. |
| Permission changes | Revoke between listing and fetching, upload begin and commit, and before a new byte-range request. Reject stale updates. Confirm no permission change rotates the database key. |
| Integrity and cleanup | Different writers can reuse a device ID without sharing a position. Competing appends fence cleanup. Compare restored keys, records, files and stream positions and account for leftover cloud objects. |

The earlier [personal and sharing runs](https://github.com/EdgeVector/lastdb/actions/runs/46174033884) and [People organization operations](https://github.com/EdgeVector/people/actions/runs/46174075836) are the baseline. The new DynamoDB permission path and fresh private-log-isolated shared restore still need end-to-end evidence.

**Implementation boundary.** The common encoding and transport work is on [LastDB #1967](https://github.com/EdgeVector/lastdb/pull/1967) and [ExeMem #1023](https://github.com/EdgeVector/exemem-infra/pull/1023). This document and its configuration examples describe the target. Resource-scoped runtime authorization, the transfer endpoint, the remaining native shared-store cutover and post-reclaim shared restore require implementation and end-to-end evidence before deployment.
