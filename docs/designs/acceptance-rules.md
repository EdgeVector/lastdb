# Design and plan: acceptance rules for proposals

Date: 2026-11-30. Author: Claude, for Tom. Status: the three layers (section 3) are agreed.
Tom's decisions of 2026-11-30 are in the box below. Sections 5 to 7 describe later work that is
**not approved for building**.

> **Decided (Tom, 2026-11-30).**
> - "Let's do layers 1 and 2 for now. I think the rules that we have are okay." Layer 1 and
>   layer 2 stay as they are today. Layer 2 keeps its one fixed rule (section 2, step 3); it gets
>   no per-schema choices now. Layer 3 waits.
> - The grant stays as it is. LastDB Cloud reads only layer 1 of it.
> - Every device knows every rule and applies the same check; LastDB Cloud applies layer 1 only.
>   Built (#2041): a member's device runs the layer-2 check on its own proposal before it sends
>   it (section 3a).

Related: `one-database-type.md` (one type of database, one grant contract), `unified-sharing.md`
section 5 (moderation), `shared-databases.md`, `cloud-api.md` ("Proposals are sealed to the
owner"). Earlier decisions this builds on: members only propose and the owner accepts
(`decision-2026-11-22-lastdb-sharing-members-propose-publisher-accepts`), write leases and
member direct writes are retired (D9 of `design-lastdb-cloud-definitive`), standard comments are
protected by their original author (`decision-2026-11-14-lastdb-standard-comments-author-owned`).

The description of today is from `main` at `c50819327`. It was read, not run.

## 1. The question

Tom, 2026-11-30: "How do the mutations from other, like non-publisher mutations, get applied?
Because they're sealed to the publisher ... give me a design for how to do that within the
whole framework of being agnostic and allowing the apps to have as much control over that as
possible."

## 2. How it works today

1. A member whose grant gives `submit` or `write` writes a **proposal** on its own stream. The
   proposal is sealed to the owner's node key. Other members and the relay see that it exists,
   when, and its size. They cannot read it.
2. An owner device reads it and keeps it as an inbox row. After the read of each sync turn the
   device decides every inbox row, once, in order (`lastdb_node/src/log_sync/incorporate.rs`).
3. The decision is one built-in rule (`mutation_log::proposal_may_write`):
   - with `write`, the member may change any record;
   - with `submit`, the member may create a record, or change one it created;
   - the record must still be in the state the proposer saw (the stamp of the write that won it);
   - the change must fit the schema.
4. **Accepted:** the owner device writes the change as its own entry, which cites the proposal.
   That entry is sealed with the database's read key, so every member reads and applies it.
5. **Not accepted:** the owner device signs a small `heads` entry that cites the proposal. The
   proposer sees `not_accepted`.

Nobody applies a member's change directly. Every node applies the owner's entry, and only the
owner's key signs entries that count. Proposals wait while every owner device is offline.

**The gap.** The rule in step 3 is fixed in LastDB. An app cannot say "members may add comments
but not edit the title", or "hold new posts until I approve them".

## 3. Three layers

Tom, 2026-11-30: "Can we think of this in terms of layers? The first layer is just whether or not
someone can write a proposal or write to the DB itself ... The second layer is when ... the
publisher is working through the proposals ... that's where you get the 'can you update' or 'can
you insert someone else's' kind of rule ... LastDB Cloud will never have to know about the second
layer." And: "The third layer is any app-specific guidance, so we apply them in layers. LastDB Cloud
has the first layer. LastDB applies the first and second layers, just in case LastDB Cloud is
untrustworthy, and then applies the third layer as well after it has gone through the first two."

| | Layer 1: access to the log | Layer 2: the record rule | Layer 3: the app's guidance |
|---|---|---|---|
| The question | May this node read the database, deposit a proposal, or write to it directly? | May this proposer create, change or delete this record? | Does the app that owns this schema want this proposal applied, refused or held? |
| Decided from | The birth (who the owner is) and the signed grants | The proposer's role, the record's creator, the record's state, the schema | What the app declared or decides: protected fields, hold for review, later a program |
| Applied by | LastDB Cloud and the reference relay; and again by every node, which trusts no relay | Owner devices, which decide; and a member's device on its own proposal before it sends it (section 3a) | Owner devices, after layers 1 and 2 passed |
| Who knows it | LastDB Cloud, the reference relay, every node | Nodes only | Nodes only |
| Set by | People, through the node's grant call | LastDB's rule, with the per-schema choices of section 5 | The app that brings the schema; the owner can change it |
| Built | Yes (the grant contract) | As one fixed rule (section 2). This design makes its choices settable | No. This design adds it |

**The layers are applied in order, and each can only narrow.** A proposal reaches layer 2 only if
layer 1 allows it, and layer 3 only if layer 2 allows it. Layer 2 cannot allow what the grant
does not. Layer 3 cannot allow what layer 2 refused. Layer 3 can refuse, or hold.

**LastDB applies layer 1 itself and does not rely on the relay.** This is already how it works:
a node decides what counts from the signed grants it holds (`mutation_log::admit` and the grant
book), whatever the relay let through. A relay that admitted an entry it should have refused
changes nothing: the node refuses it. At worst a relay withholds.

**A relay never knows layers 2 and 3.** Proposals are sealed to the owner, so a relay cannot read
a record, its creator, or a rule.

What layer 1 holds today, exactly (`mutation_log/src/admission.rs`):

| A node may | When |
|---|---|
| Read | It is the owner, or holds any grant (or the database has an `any read` grant) |
| Deposit a proposal | It holds `submit` or `write` |
| Attach a file to a proposal | It holds `write` |
| Write directly, publish the snapshot, run cleanup | It is the owner |

**One place where the layers are mixed today.** The difference between `submit` and `write` is
partly a layer-2 matter. At layer 1 the only difference is attaching files. "A `write` member may
change any record, a `submit` member only its own" is a layer-2 question, yet it is carried in
the layer-1 grant. **Decided (Tom, 2026-11-30): the grant stays as it is.** "You can keep the
grant as it is now, and LastDB Cloud just reads layer 1 of that grant, so it doesn't matter." A relay
reads from a grant only what layer 1 needs (may read, may propose, may attach files). Layer 2
reads the same role as one of its inputs.

## 3a. Every device applies the same checks (built, #2041)

Tom, 2026-11-30: "Maybe every single device should know every single rule and just selectively
only apply the ones. LastDB Cloud only applies layer 1, but all the devices apply the other ones, so
they all stay ... synced."

| | Holds the grants | Applies layer 1 | Applies layer 2 |
|---|---|---|---|
| LastDB Cloud, the reference relay | Yes | Yes | No. It cannot read a proposal |
| An owner device | Yes | Yes | Yes: it decides every proposal |
| A member's device, before #2041 | Yes | Yes | No: it sent any proposal and learned later that it was not accepted |
| A member's device, since #2041 | Yes | Yes | Yes, for its own proposals, before it sends them |

The change: before a member's device signs a proposal, it runs the same function the owner's
device runs (`mutation_log::proposal_may_write`) on what its own store holds: its role now, the
record's creator, and the record's state. A proposal the owner would not accept is refused at
once, with the reason, and is not sent.

- It is the same function on both sides, so the member's answer and the owner's cannot drift.
- It is a prediction, not the decision. The owner's device still decides, because the record can
  change between the member's check and the owner's. A proposal that passed the member's check
  can still come back `not_accepted`.
- A member cannot see other members' proposals (they are sealed to the owner), so it can check
  only its own.
- While the layer-2 rule is fixed in the code, "the same rule on every device" means the same
  build. If the rule becomes settable later (section 5), it is stored in the database and
  travels like a grant.

**As built (#2041).**

- Both sides build the rule's inputs in one place, `lastdb_node/src/log_sync/proposal/rule.rs`:
  the live record (its revision, the stamp of the write that won it, its creator, where a record
  no proposer created counts as the owner's) and the expected state. The owner's decision
  (`incorporate::plan`) and the member's submit (`proposal::submit`) both call it, and it calls
  `mutation_log::proposal_may_write`. There is no second rule and no branch on a kind of database.
- The two sides differ in one input, as the design says: the owner uses the proposer's role at the
  proposal's order value; the member uses its role now, because the proposal has no order value
  before it is signed.
- The function answers yes or no. The reason of a refusal comes from the same function: a refusal
  that it lifts for a `write` role is about the creator; any other is about the record's state.

| The member's device refuses | Status | Code |
|---|---|---|
| A `submit` member's replace or delete of a record another node created | 403 | `not_record_creator` |
| A change whose expected state the replica's record does not have: a create of a record that exists, a replace or delete at a revision the record is not at or of a record that is gone | 409 | `expected_state_mismatch` |

The one write call, `POST /v1/write`, answers this way on every database (`docs/app-api.md`). Nothing is
signed, so nothing is in the spool, nothing reaches a relay, and the status call answers `unknown`
for the id. A refusal is never `pending` or `submitted`, and it is not a `5xx`.

One consequence: an owner device no longer receives, from a node with this change, a `submit`
member's proposal against another node's record. The owner's rule still refuses one (a node from
an older build, or a member that changed its node, can send it).

Proof: step 5 of the shared database proof (`scripts/operations/shared_proof_rule.py`), on the
reference relay and on the LastDB Cloud DEV relay. At the write call, a member's replace and delete of a record
another member created are refused on its own device on both routes, and a create of an existing
record and a replace at a stale revision are refused; each refused id is `unknown`; after two more
changes of another member crossed the relay and reached every node, the refusing member's stream
on the relay has not moved and the owner signed no `heads` entry. The member's change to its own
record is sent and published. With a `write` grant the same change is sent and published. An
owner's inbox row cannot be read from outside the node: the proof shows instead that the relay
holds nothing new for the owner to read and that the owner signed no decline. The owner's decision
for every case that is sent is unchanged (steps 3, 4, 6 and 8).

## 4. Principles

1. **Only the owner's entries count.** This does not change. An acceptance rule decides which
   proposals the owner's devices turn into owner entries. It gives nobody a way to write directly.
2. **The rule lives in the database.** A database can have several owner devices, and any of them
   may decide a proposal. They must give the same answer, so the rule is data in the database
   that every owner device holds, and not something inside an app on one machine.
3. **A rule only narrows.** The grant decides whether a node may propose at all (`submit` or
   `write`), and the relay enforces that. A rule can refuse or hold what the grant allows. It can
   never allow what the grant does not.
4. **No kind.** A rule belongs to a schema in a database. The same code runs for every database.
   A database with no grants has no proposers, so there is nothing to decide.
5. **The relays never know layer 2.** A rule is decided on owner devices from content the relay
   cannot read. LastDB Cloud, the reference relay and the grant contract are untouched.
6. **The app sets the rule.** An app declares the rule for the schemas it brings. The owner can
   change it.

## 5. Later, not approved: the rule of a schema (layers 2 and 3)

A rule is stored per schema, per database. For each of the three things a member can propose it
says who may do it, and whether an allowed proposal is applied at once or held.

| Part | Values | Meaning |
|---|---|---|
| `create` | `nobody`, `submit`, `write` | The lowest role that may create a record. `nobody` means the owner only |
| `update` | `nobody`, `creator`, `write` | `creator`: a member may change a record it created. `write`: a `write` member may change any record, and a `submit` member one it created |
| `delete` | `nobody`, `creator`, `write` | As `update` |
| `protected` | A list of field names | Fields a member's proposal may not set or change. Only the owner writes them |
| `hold` | A list from `create`, `update`, `delete` | An allowed proposal of that kind is not applied. It waits for a decision (section 6) |

Which layer each part belongs to:

| Part | Layer |
|---|---|
| `create`, `update`, `delete` | Layer 2. The same vocabulary for every schema and every app |
| `protected`, `hold`, and later a program | Layer 3. The app's own guidance |

They are stored together as one row per schema, and checked in layer order.

**The default rule is today's behaviour**, so a database with no rule set behaves exactly as now:
`create: submit`, `update: write`, `delete: write`, nothing protected, nothing held.

Examples:

| An app wants | Rule |
|---|---|
| Comments anyone can add and edit their own; only the owner removes others' | `create: submit`, `update: creator`, `delete: creator` |
| A read-mostly page that members can suggest edits to, each one reviewed | `create: nobody`, `update: write`, `hold: [update]` |
| Members add items but cannot change the price field | `create: submit`, `update: creator`, `protected: [price]` |
| New posts wait for approval, edits by the author go straight in | `create: submit`, `update: creator`, `hold: [create]` |

### How a proposal is decided

An owner device takes a proposal through the layers in order. The first refusal ends it.

| Layer | Check | If it fails |
|---|---|---|
| 1 | The proposer's role at the proposal's order value is `submit` or `write` (as today; the relay checked this too, and the node checks it again) | Not accepted |
| 2 | The `create`, `update` or `delete` choice of the schema's rule, **as it stood at the proposal's order value**, allows this proposer to do this to this record | Not accepted |
| 2 | The record is in the state the proposal expects, and the change fits the schema (both as today) | Not accepted |
| 3 | The proposal touches no protected field | Not accepted |
| 3 | The rule does not hold this operation | Held for a decision (section 6) |

A proposal that passes every row is accepted: the owner device writes it as its own entry.

Using the rule as it stood at the proposal's order value is what makes every owner device give
the same answer, the same way the role is read today.

The checks are one function beside `proposal_may_write` in `mutation_log`, which the node calls.
There is no second place that decides.

### Where the rule is stored

As a signed row in the database that an owner entry carries, keyed by the schema's name, the same
way the store already keeps grants and decisions as signed-log rows. So:

- it travels to every owner device and every member through the normal stream and the snapshot;
- members can read it, so an app on a member's device can hide a button the rule would refuse;
- a change of rule is an owner write with an order value, which is what step 2 above needs.

It is not part of the schema's definition. The same schema can be used in two databases with
different rules, and changing a rule must not make a different schema.

Whether this needs a new kind of entry on the wire, or can ride on an ordinary owner entry as the
other signed-log rows do, is settled when it is built. The intent is no change to the wire.

### How a rule is set

- **By the app, as a default.** An app's declaration of a schema may carry a rule. When the app's
  schema is first installed in a database, that rule is written.
- **By a call.** One call on the node sets the rule of a schema in a database this node owns.
  The reply names what is now in force.
- **Read by anyone who can read the database**, through the same call family.

## 6. Later, not approved: layer 3, hold for review

When the rule holds an allowed proposal, the owner device does not decide it. The inbox row stays,
marked `held`.

- **Listing.** One call on an owner device lists the held proposals of a database: the proposer,
  the schema, the operation, the record key, the proposed change, and when it was proposed. Only
  owner devices can open a proposal, so only they can list them.
- **Deciding.** One call accepts or declines a held proposal by its hash. Accepting runs the
  layer 2 state and schema checks of section 5 again at that moment, then writes the owner entry, exactly as an automatic
  acceptance does. Declining signs the same `heads` entry as today.
- **Two owner devices.** The first decision wins, which is how two owner devices already behave:
  the entry of the device that decided first takes the proposal out of the other's inbox.
- **What the proposer sees.** Its proposal stays `pending` until it is `published` or
  `not_accepted`. Nothing new.
- **What other members see.** Nothing until the owner's accepting entry arrives.
- **No time limit.** A held proposal waits until someone decides it. The snapshot already carries
  undecided proposals, so they survive cleanup.

This is the part of layer 3 that gives an app full control: its own screen, its own logic, a person or a
program deciding. The cost is that an owner device with that app must be running.

## 7. Later, not approved: layer 3, a program in the database

Tom's idea: the app pushes a small piece of code into the database, and the database runs it to
decide each proposal.

It fits this design as one more form of layer 3, one more value of the rule: `decide: program`, naming a program stored in
the database as a file. Every owner device would run the same program on the same inputs (the
proposal, the current record, the proposer's key and role, the record's creator) and get accept,
decline or hold.

It is not in this plan because it is the largest piece and sections 5 and 6 should show first
which cases need it. What it would add:

- a sandboxed runtime inside LastDB that can read only its inputs: no network, no clock, no files;
- a limit on time and memory for each decision, and a defined answer when a program exceeds it;
- a version of the runtime that every owner device agrees on, so they give the same answer;
- a rule for what happens when the program is replaced while proposals are waiting.

The table of section 5 is shaped so this can be added without changing what is already there.

## 8. What does not change

- The grant contract, both relays, and what a member may deposit.
- The proposal's sealing and its wire format.
- The statuses a proposer sees.
- A database with no rule set.

## 9. Questions for Tom (for the later work of sections 5 to 7; open)

| | Question | Recommendation |
|---|---|---|
| A | Build sections 5 and 6 now, and leave the program of section 7 for later? | Yes |
| B | Store the rule per schema per database, apart from the schema's definition? | Yes. The same schema can then carry different rules in different databases |
| C | Is the default rule today's behaviour, so nothing changes until an app sets a rule? | Yes |
| D | Who may set a rule and decide held proposals on an owner device: any app with database access, as for grants today, or only apps given a separate permission? | The same answer as for grants. Decide the two together |
| E | Should a rule be able to protect fields, or is who-may-create-change-delete enough for a first version? | Include protected fields. Without them an app cannot keep a member from changing one field of a record it may otherwise edit |
| F | The standard comments rule (the original author owns a comment) is fixed in LastDB today. Should it become the default rule that the comments schema declares? | Yes. One mechanism instead of a special case |
| G | Separate the layers fully, so the grant no longer also means "own records" or "any record"? | **Decided: no. The grant stays as it is.** LastDB Cloud reads only layer 1 of it; layer 2 reads the role as an input |

## 10. Plan for the later work (not approved)

Four changes, in order, each proven in CI on real nodes with synthetic data and each job under
ten minutes. They start after step 7 of `one-database-type.md` (routes by permission), because
that step changes the same routes.

| Step | Change | Proof |
|---|---|---|
| 1 | **The rule and its check.** The rule row, the default rule, and one function in `mutation_log` that replaces `proposal_may_write`. The node reads the rule as it stood at the proposal's order value. No call to set a rule yet, so behaviour is unchanged | Every existing proof passes unchanged. `relay_probe` or the shared proof shows the default rule gives today's answers for each role and operation |
| 2 | **Setting and reading a rule.** The call on the node; the rule in an app's schema declaration; the rule in the snapshot | Shared proof: the owner sets each example rule of section 5; members with `submit` and `write` propose; each proposal is accepted or not as the table says, on two owner devices, with the same answer. A rule changed while a proposal is in flight is judged by the rule at the proposal's order value. A fresh member restored from the snapshot reads the rule |
| 3 | **Hold for review.** The `held` mark, the list call, the decide call | Shared proof: a held proposal is listed on both owner devices; one accepts and the other's inbox clears; a declined one shows `not_accepted`; a held proposal survives a snapshot and cleanup and an owner device restart |
| 4 | **The comments rule as a declared rule** (question F), People and Social use the calls, documents | People's DEV sharing checks; the comments behaviour is unchanged |

Rules that bind the work: one place decides (no second copy of the check); no branch on the kind
of database; no change to the relays; no migration code; tests stay retired, so proof is the CI
proof jobs; no local builds.

## 11. Not known yet

- Whether the rule row needs a new kind of entry on the wire (section 5).
- How large a list of held proposals can grow before the list call needs pages.
- Whether the proposer should be told a proposal is held, as distinct from pending. Today it
  would see `pending` for both.
