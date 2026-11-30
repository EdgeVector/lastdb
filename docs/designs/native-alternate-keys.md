# Design and plan: native alternate keys, computed by LastDB from fields

Date: 2026-11-30. Author: Claude, for Tom. Status: approved by Tom on 2026-11-30 ("Let's go with
native, LastDB computing keys from fields"), with the answers of section 8. Step 0 of the plan is
in progress; nothing else here is built.

Related: `../app-api.md` (the write call and the `alternate-keys` call), `../home-format.md`,
`one-database-type.md`. Decision record:
`decision-2026-11-30-lastdb-alternate-keys-native-computed-from-fields`. It withdraws the storage
half of `decision-2026-11-28-lastdb-alternate-keys-in-local-sidecar` and supersedes the draft
`design-lastdb-alternate-keys-from-fields-20261128`.

Statements about today's code come from reading `main` at `ddcd09f14`. They were not measured.

## 1. The decision

An alternate key lets an app find the same records by another key: papercuts by state, brain
records by status, goals by parent.

- **The entries are native.** They live inside the database, are written in the same transaction
  as the record, and are part of the database's files and its snapshot.
- **LastDB computes them.** The schema says which fields make up each key. The app sends no
  finished key values.
- **A key can change.** Because LastDB can compute a key for any record, a key can be added to,
  changed on, or removed from a schema that already holds records.

## 2. Why, after trying the other two

| | Native, the app sends the value (until 2026-11-30) | Local sidecar, declared at run time (2026-11-28 design) | Native, LastDB computes from fields (this design) |
|---|---|---|---|
| A read right after a write | Always correct | Can wait 2 s, then be refused | Always correct |
| A read while the key is first built | — (never built later) | Refused | Waits, within a limit (section 6) |
| After a restore or on a new device | Ready: it came with the snapshot | Every key is rebuilt; each app declares again | Ready: it came with the snapshot |
| Is the key known before the app runs | Yes, in the schema | No | Yes, in the schema |
| Adding or changing a key later | Refused | Any time | Any time, with a fill |
| What the app must do | Compute and send every value on every write; the full set on a delete | Declare at run time; handle "building" and "catching up" | Name the fields once, in the schema |
| Moving parts | The index | The index, a background worker, a change-list follower, rebuild rules | The index |
| Storage and cloud | The entries | Nothing | The entries |

The sidecar's cost showed on 2026-11-30: lastdb #2043 removed the native index before any app
had moved to the sidecar, and the next nightly broke `brain list`, `papercut list` and
`loom goal list` on the primary. Nothing in the sidecar builds a key until an app asks, so a
caller cannot be routed to it without the caller's help.

Native as it was built had four costs beyond storage, and all four come from the app computing
the value:

1. a key cannot change once records exist, because LastDB cannot compute it for old records;
2. every app carries the composing logic and must send the complete set on every write and delete;
3. replay trouble when another device's entries predate a key (an open p1 papercut);
4. in a shared database, key values ride in members' proposals.

With LastDB computing the key from fields, none of the four remains.

## 3. Declaring a key

The schema states how each key is built. The vocabulary is the one that exists already for the
sidecar (`schema_types::AlternateKeyRecipe`), so there is one definition of a recipe:

```
"record_keys": {
  "primary": { "kind": "hash" },
  "alternates": {
    "by_state":   { "hash": { "field": "state" },
                    "range": [ { "field": "severity" }, { "field": "slug" } ] },
    "by_symptom": { "hash": { "field": "symptom_hash" } },
    "by_goal":    { "hash": { "field": "goal_slug" }, "range": [ { "field": "slug" } ],
                    "missing": "omit" },
    "recent":     { "hash": { "literal": "all" },
                    "range": [ { "field": "updated_at", "order": "newest_first" },
                               { "field": "slug" } ] } } }
```

- The hash is one field, or a literal.
- The range is a list of parts: a field, a field ordered newest first (or largest first), or the
  record's own primary range.
- **Each part is ordered by its field's type** (Tom, 2026-11-30: "ordered by typed range, the
  fields are already typed (or should be)"). A number part orders numerically, a time part by
  time, a text part by text, a boolean false before true. Parts compare left to right. A range
  bound or a prefix in a read names values of those types, one per part, and a prefix is a
  leading run of whole parts. LastDB already orders primary range keys by type; the same
  encoding is used, part by part, so there is one definition of typed order.
- Every field a key names must have a declared type. A schema that names an untyped field in a
  key is refused.
- A record that has no text for a part has no entry under that key. `"missing": "omit"` says
  that is expected (today's `allow_absent`).
- Limits as today: 16 keys per schema, 8 range parts, 1024 bytes for a hash or a range.
- The key's kind (`hash` or `hash_range`) follows from the recipe: no range parts means `hash`.

A key is made of whole field values. A key that needs a derived value (a prefix, a bucket) gets
that value as a field of the record. The papercuts keys fit as they are (checked on the primary:
the sidecar built the same four keys from fields, 346 entries for 346 records). Brain's keys
have not been checked (section 10).

The sidecar's recipe joined the parts' text with `#` and ordered by that text. That rule does
not carry over: with typed parts there is no separator a value could collide with, and a value
may contain `#`. An app that reads a range today by a text prefix such as `p0#` reads the same
range as "first part equals `p0`".

## 4. Writing

- A `create`, `replace` or `delete` names only the record and its fields. LastDB computes each
  key's address from the record as it will be after the write, and adds, moves or removes the
  index entries **in the same transaction**. There is no moment at which a record and its entries
  disagree.
- The app sends no `alternates`. A write that sends one for a computed key is refused, so an app
  cannot believe it controls the value.
- A delete needs only the primary key. LastDB reads the stored record to find the entries to
  remove.
- Applying another device's entry, a snapshot's records, or an accepted proposal goes through the
  same computation, from the record as merged (the newest stamp wins for each part of a record,
  then the keys are computed once from the result). Every device holds the same entries for the
  same records. A proposal carries no key values.

## 5. Reading

Unchanged for the caller: a `/v1/read` with `via` and the key's name, an exact hash, an exact
hash and range, a prefix under one hash, or a start and end under one hash; `keys_only`, counts,
pages and cursors as today's native read.

A read through a key never waits for a background worker and is never refused for "catching up":
the entries were written with the record.

## 6. Adding, changing and removing a key

A schema update may add a key, change a key's recipe, or remove a key, whatever the schema
already holds.

- **Remove:** the entries are deleted. Reads through the name are refused as an unknown key.
- **Add or change:** LastDB fills the key from the records. The fill is the same operation as the
  index rebuild of plan step 0: clear the key's entries, walk the schema's records, write the
  entries.
- **During a fill** the key is marked filling. Writes keep the entries of records they touch
  correct, so the fill only has to reach the records nobody writes. A read through that key
  waits for the fill, up to a limit, and past the limit is refused with a clear, retryable
  answer. Reads through other keys and by primary key are not affected.
- **A fill survives a stop:** it saves its place and resumes.
- **Other devices:** the schema update travels in the database's log like any schema change.
  Each device fills when it applies the update. A device that restores from a snapshot taken
  after the fill gets the entries with it.
- The call that reports a schema also reports each key's state (ready, or filling with how far),
  for an app that wants to show progress. Nothing is pushed.

## 7. What goes away

- **The app-sent form.** Once every app has moved (plan step 3), `alternates` on a write, the
  "complete current set on a delete" rule, and the rule "a schema that already has alternate keys
  cannot add, change or remove one" are removed.
- **The sidecar.** `PUT` and `GET /v1/x/alternate-keys`, the `data/local/alt-keys/` folder, the
  background follower, and the wait for lookups at the end of a catch-up
  (`catch-up-at-startup.md`) are removed once nothing uses them. With them goes the device-only
  key: a key that one device declares for itself and no other device has (section 8, question C).
- On the primary, the four keys declared by hand in the sidecar for `papercuts/Defect` on
  2026-11-30 are removed in the same step.

## 8. Decisions (Tom, 2026-11-30: "ordered by typed range, the fields are already typed (or should be). All else go with recommendation")

| | Question | Decision |
|---|---|---|
| A | Order within a key: by the text of the joined parts, or by typed range | **By typed range.** Each part is ordered by its field's type (section 3). The recommendation was text order; Tom chose typed |
| B | A read through a key that is being filled | It waits, up to a limit, then is refused with a retryable answer. The limit is set from a measurement (section 10) |
| C | Retire the sidecar completely, so there are no device-only keys | Yes |
| D | While apps move one at a time, both forms exist | Yes, until plan step 4 removes the app-sent form |
| E | A write that still sends `alternates` for a computed key | Refused |

## 9. Plan

Each step is proven in CI on real nodes with synthetic data, each job under ten minutes, and by
the installed-apps gate that is being added to CI and to `lastdb upgrade` (it installs every
registry app on the build and reads through every key each app declares).

| Step | Change | Proof | Status |
|---|---|---|---|
| 0 | **Restore the native index** that #2043 removed. Add `lastdb admin alternate-keys check` and `rebuild`: report, and repair, entries that do not match the records. Run them on the primary for the records written while it had no index | The three kinds of damage (a record with no entry, a stale entry, an entry with no record) are reported, reads are refused, the rebuild clears them, reads are exact. On the primary: the check before and after, then every app's list command | In progress |
| 1 | **A recipe in the schema, computed on write, ordered by type.** A schema may give a key a recipe; LastDB computes that key on every write, replay and accepted proposal, in the transaction, and orders each range part by its field's type. Keys without a recipe work as today | A fresh schema with computed keys, including a number part, a time part, a newest-first part and a text part that contains `#`: writes send no values; reads, whole-part prefixes, typed bounds, counts and pages are exact and in typed order; a field change moves the entry; a delete removes it; two devices and a restored device hold the same entries; a proposal carries none | Not started |
| 2 | **Change a key on a schema with records.** Add, change and remove; the fill; reads wait during a fill; the fill resumes after a stop; another device fills when it applies the update. A schema moves from app-sent keys to computed keys by the same path | A schema with thousands of records gains a key, changes one, loses one; reads are exact after each; a read during the fill waits and then answers; the time of a fill is printed | Not started |
| 3 | **The apps move, one at a time:** papercuts first (its keys fit as they are), then brain, Loom, routines, last-corp, lastseek. Each names its fields in its schema, stops sending values, is published, and is installed on the primary | Each app's own checks; the installed-apps gate; on the primary, each app's list commands before and after | Not started |
| 4 | **Remove the app-sent form and the sidecar** (section 7). Documents | No route, field or folder of either is left; the catch-up proofs pass without the lookups wait | Not started |

Rules that bind the work: one definition of a recipe; no branch on the kind of database; no
migration code (the fill and the rebuild are a rebuild of derived data from the records, and
change no record); tests stay retired, so proof is the CI proof jobs; no local builds; nothing
is removed from the node while an installed app still uses it.

## 10. Not known yet

- Whether every installed app's keys can be written as whole typed fields. Papercuts: yes.
  An app whose key holds a time as text in its own format needs that field typed as a time. Brain's `recent`, `by_status` and `by_design`, Loom's, last-corp's, lastseek's and
  routines' keys are not checked.
- Whether a schema that gains a recipe stays the same schema for the schema service and the app
  registry, or becomes a new definition that apps must publish.
- How long a fill takes on the primary's largest schema, which sets the wait of question B.
- The size of the entries on disk and in a snapshot for the primary. The old index held the same
  entries until 2026-11-30, so this is a return to that size, not a new cost.
- Whether computing keys on replay closes the open papercut about entries that predate a key.
  It should, since nothing is read from the entry; it needs a proof.
- How an app's existing text-prefix reads (for example a range that starts with `p0#`) are
  rewritten as whole-part prefixes, app by app, in plan step 3.
- Which fields in the installed apps' schemas are untyped today. Each field a key names needs a
  type before that app can move.
