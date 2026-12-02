# Design and plan: native alternate keys, computed by LastDB from fields

Date: 2026-11-30. Author: Claude, for Tom. Status: approved by Tom on 2026-11-30 ("Let's go with
native, LastDB computing keys from fields"), with the answers of section 8. Every step of the plan
is built; step 4, the removal of the app-sent form and the sidecar, is this PR (#2064). Section 9
holds the status of each step. Sections 1 to 8 are the design as it was decided; where they speak
of the app-sent form or the sidecar as still present, section 7 says what was removed.

Related: `../app-api.md` (the write call), `../home-format.md`,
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
- **LastDB computes them.** The schema marks a field as an alternate key, or as sorted, and may
  say which fields the records are ordered by. The app sends no finished key values.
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
| What the app must do | Compute and send every value on every write; the full set on a delete | Declare at run time; handle "building" and "catching up" | Mark the fields once, in the schema |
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

## 3. Declaring a key: a mark on a field

There are no key names. A field is marked, and a read names the field (Tom, 2026-11-30: "we
don't even need to name the alternate key name ... the alternate keys should just be kind of
features on the schema's field, like this field is an alternate key").

The mark sits where a field's type and its other properties sit. In the field-object form of an
app manifest it is a property of the field:

```
"fields": {
  "state":      { "type": "String",
                  "alternate_key": { "order_by": [ "severity",
                                                   { "field": "updated_at", "order": "largest_first" },
                                                   "slug" ] } },
  "symptom":    { "type": "String",   "alternate_key": true },
  "goal_slug":  { "type": { "OneOf": ["String", "Null"] }, "alternate_key": { "order_by": ["slug"] } },
  "updated_at": { "type": "DateTime", "sorted": "largest_first" },
  "severity":   { "type": "Integer" },
  "slug":       { "type": "String" } }
```

In the stored form (the field list with `field_types` and the other `field_*` maps) the same
marks are the map `field_keys`, one entry for each marked field:
`"field_keys": { "symptom": { "alternate_key": true }, "updated_at": { "sorted": "largest_first" } }`.

- `"alternate_key": true` finds records by the field's value. The value is the hash.
- `"alternate_key": { "order_by": [ ... ] }` does the same and orders the records under one value
  by other fields. A part is a field name, or `{ "field": f, "order": "largest_first" }`. For a
  time, largest first is newest first. At most 8 parts.
- `"sorted": "ascending" | "largest_first"` is "all records, in this field's order" (brain's
  recent list). There is no value to match: a read names the field and gives no hash.
- One key for each field. A field is an alternate key or sorted, not both. A schema has at most
  16 keys. (Named keys, which once counted too, are removed: section 7.)
- **Each part is ordered by its field's type** (Tom, 2026-11-30: "ordered by typed range, the
  fields are already typed (or should be)"). A number orders numerically, a time by the instant
  whatever offset it is written with, a date by the day, text by text, a boolean false before
  true. Parts compare left to right. LastDB already orders primary range keys by type; the same
  encoding is used, part by part, so there is one definition of typed order.
- **Ties come in the order of the primary key.** After the parts, every entry holds the record's
  primary key (its hash as text, then its typed range when the schema has one). Records that tie
  on every part, and all records under a key with no `order_by`, have one stable order on every
  device.
- Every field a mark names must be a declared field with a declared type. Integer, Date,
  DateTime, Boolean and String are allowed (a `OneOf` of one of them with Null too). A Float or a
  Number field cannot be a key or an order part for now; the declaration is refused with that
  reason. Largest first is offered for Integer, Date, DateTime and Boolean, not for text.
- **A record with no value for the marked field or for an `order_by` part has no entry under
  that key.** No value means the field is absent, null or empty text. The write is never refused
  for it, so there is no `missing` setting. A value whose hash, or whose parts together, pass
  1024 bytes also gets no entry.
- A schema names no key in `record_keys.alternates` (section 7). A declaration that does is refused
  with a message that says to mark a field.

**The mark is not part of the schema's identity.** Two things identify a schema: the catalog
`identity_hash` (the name, the field names, `record_keys`, the file requirement) and the
definition id (those plus each field's type, description and version). Neither reads
`field_keys`. Marking or unmarking a field leaves both as they are, so an app adds a key without
publishing a new schema definition. Because the id does not change, an install compares the
marks beside the id and posts the declaration again when they differ. The schema's entry in the
database's log does carry the marks, so every device has them.

**How a range is stored.** The parts are joined with no separator. An Integer is 16 hex digits,
a Date 6, a DateTime 18, a Boolean one: fixed widths, so the next part starts at a known place.
A text part is its text followed by the character U+0001; inside the text, U+0001 and U+0002
are written with U+0002 before them, and no text holds a NUL. The end mark sorts below every
character a text can continue with, so `a` sorts before `ab`, and no value of one part can read
as the start of the next: a value may contain `#` or anything else. A part ordered largest first
writes the complement of each digit. A prefix of a read is a leading run of whole parts, and
that is a text prefix of every stored range that starts with those values. The 1024 byte limit
is on the hash and on the parts; the primary key that follows is not counted, and the stored key
stays far inside the store's 64 KiB key bound.

**Each key's entries are addressed by that key alone**: the schema's name, the field's name and
the field's own mark. Adding, changing or removing one key leaves the entries of every other key
where they are.

A key is made of whole field values. A key that needs a derived value (a prefix, a bucket) gets
that value as a field of the record.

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

A `/v1/read` with `via` and the field's name. The hash is the field's value, as text; a sorted
field takes no hash. `prefix`, `start` and `end` are lists of typed values, one for each
`order_by` part from the left: a leading run of whole parts. `start` is included and `end` is
not, both in the key's own order, and either may be left out. `keys_only`, pages and cursors as
today's native read. A read names a marked field; no other name is a key.

A read through a key never waits for a background worker and is never refused for "catching up":
the entries were written with the record.

## 6. Adding, changing and removing a key

A schema update may mark a field, change a field's mark, or remove a mark, whatever the schema
already holds.

- **Remove:** the entries are deleted. Reads through the field are refused as an unknown key.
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

## 7. What was removed (plan step 4)

- **The app-sent form.** `alternates` on a write, the "complete current set on a delete" rule, the
  named keys of `record_keys.alternates`, reads `via` a named key, the stored value of a named key in
  a record, and the named-key part of the fill and of `lastdb admin alternate-keys check|rebuild`.
  A declaration that names a key is refused, with a message that says to mark a field. A write that
  sends `alternates` is refused. The app API version rose by one, and the minimum an app must speak
  is that version, so an app built for the named form is refused by version.
- **The sidecar.** `PUT` and `GET /v1/x/alternate-keys`, the `data/local/alt-keys/` folder, the
  background follower, device-declared keys in `via` resolution, and the wait for lookups at the end
  of a catch-up (`catch-up-at-startup.md`). With them went the device-only key (section 8, question C).
- **Old bytes.** A named key in a stored schema, or in a schema of a database's log or a snapshot,
  is dropped when it is read. A value stored for a named key in a record, and an `alternates` member
  in another device's entry or proposal, are ignored. No entry, index or behaviour is kept for them.
- **Left on disk in an old home.** The folder `data/local/alt-keys/` and the `ak:` rows of named
  keys are never read (`../home-format.md`).
- The four keys declared by hand in the sidecar for `papercuts/Defect` on 2026-11-30 went with the
  sidecar; papercuts 0.4.0 marks its fields.

## 8. Decisions (Tom, 2026-11-30)

First round: "ordered by typed range, the fields are already typed (or should be). All else go
with recommendation".

| | Question | Decision |
|---|---|---|
| A | Order within a key: by the text of the joined parts, or by typed range | **By typed range.** Each part is ordered by its field's type (section 3). The recommendation was text order; Tom chose typed |
| B | A read through a key that is being filled | It waits, up to a limit, then is refused with a retryable answer. The limit is set from a measurement (section 10) |
| C | Retire the sidecar completely, so there are no device-only keys | Yes |
| D | While apps move one at a time, both forms exist | Yes, until plan step 4 removes the app-sent form (done, section 7) |
| E | A write that still sends `alternates` for a key LastDB computes | Refused |

Second round, on how a key is declared: "we don't even need to name the alternate key name ...
the alternate keys should just be kind of features on the schema's field, like this field is an
alternate key." Tom then approved these five as put to him:

| | Decision |
|---|---|
| 1 | **A mark on the field.** `"alternate_key": true`, or `"alternate_key": { "order_by": [...] }` with each part a field name or `{ "field": f, "order": "largest_first" }`. No key names: a read names the field. One key for each field |
| 2 | **`"sorted": "ascending"` or `"largest_first"`** on a field is "all records, in this field's order". The read gives no hash. Ties are ordered by the record's primary key, which ends every entry |
| 3 | **A record with no value** for the marked field or for an `order_by` part has no entry under that key. The write is never refused for it. There is no `missing` setting |
| 4 | **The mark is outside the schema's identity.** Marking or unmarking a field does not make a new schema definition. Each key's index address depends only on that key, so adding or changing one key fills only that key |
| 5 | **A Float or Number field cannot be a key or an order part** for now: refused at declaration with a clear reason. Integer, Date, DateTime, Boolean and text are allowed |

## 9. Plan

Each step is proven in CI on real nodes with synthetic data, each job under ten minutes, and by
the installed-apps gate that is being added to CI and to `lastdb upgrade` (it installs every
registry app on the build and reads through every key each app declares).

| Step | Change | Proof | Status |
|---|---|---|---|
| 0 | **Restore the native index** that #2043 removed. Add `lastdb admin alternate-keys check` and `rebuild`: report, and repair, entries that do not match the records. Run them on the primary for the records written while it had no index | The three kinds of damage (a record with no entry, a stale entry, an entry with no record) are reported, reads are refused, the rebuild clears them, reads are exact. On the primary: the check before and after, then every app's list command | Done (#2053, #2054). The run on the primary is not part of this document. The CI proof that made the damage with a pinned old nightly (`alternate_index_proof.py`) went with the named keys: that nightly knew no marked field |
| 1 | **A field marked as an alternate key or as sorted, computed on write, ordered by type.** LastDB computes the key of a marked field on every write, replay and accepted proposal, in the transaction, and orders each part by its field's type. The named keys of `record_keys.alternates` work as today | A fresh schema with marked fields, including a number part, a time part, a newest-first part and a text part that contains `#`: writes send no values; reads, whole-part prefixes, typed bounds, counts and pages are exact and in typed order; a field change moves the entry; a delete removes it; two devices and a restored device hold the same entries; a proposal carries none | Done (#2057) |
| 2 | **Change a key on a schema with records.** Add, change and remove; the fill; reads wait during a fill; the fill resumes after a stop; another device fills when it applies the update. A schema moves from app-sent keys to computed keys by the same path | A schema with thousands of records gains a key, changes one, loses one; reads are exact after each; a read during the fill waits and then answers; the time of a fill is printed | Done (#2058, #2059). One node: `key_change_proof.py`. Several devices and snapshots: part `keys` of the personal database proof, with the notes below |
| 3 | **The apps move, one at a time:** papercuts first (its keys fit as they are), then brain, Loom, routines, last-corp, lastseek. Each marks its fields in its schema, stops sending values, is published, and is installed on the primary | Each app's own checks; the installed-apps gate; on the primary, each app's list commands before and after | Done: papercuts 0.4.0, routines 0.3.0, loom 0.3.0, lastcorp 0.2.0, brain 0.11.0, lastseek 0.3.2. Kanban and situations are switched off on the owner's machine and their source still uses named keys, so they cannot be installed on a build after step 4 until they are moved to marked fields |
| 4 | **Remove the app-sent form and the sidecar** (section 7). Documents | No route, field or folder of either is left; the catch-up proofs pass without the lookups wait | Done in this PR (#2064) |

How step 2 is built:

- **One id for each key.** The entries of a key are addressed by an id of that key alone (section
  3). When a schema is stored, the id of each key before and after is compared, and each id that
  came or went gets one work row in the same transaction: a fill, or a removal.
- **The work rows are rows of the store** (`../home-format.md`): `ak:<work id>:<key id>`. A
  snapshot carries them, and a build without them never reads that id.
- **One worker for each store** does a page of one row at a time and saves its place in the row
  in the write scope of the page. A fill is the rebuild of step 0 for one key: count the records,
  delete each entry no record owns, write the entry of each record that lacks it. It starts again
  from the rows when the store opens. A page does nothing when its row was replaced by a later
  update.
- **Reads.** A schema update marks its new keys as filling in memory before its transaction
  commits, and the mark goes after the commit that ends the fill. A read through a marked key
  waits, at most 10 seconds, then is refused with the code `key_filling` and the message `alternate key filling; ... read again`. A read
  whose view was taken while any fill of the store began or ended is taken again.
- **The limit of 10 seconds.** The CI proof prints the time of a fill of 8000 records on a debug
  build. A fill commits about 128 entries at a time, so most schemas fill well inside the limit
  and their readers see one slower read. The limit is far below the 30 seconds a client waits,
  so a reader of a very large schema gets the refusal and reads again, not a timeout.
- **A named key became a marked field in one update** (coordinator's decision, 2026-11-30): while
  both forms existed, a schema update could remove a named key, not add one beside others or change
  one. Plan step 4 removed the named form. A value for a name the schema does not declare, in a
  stored record or in another device's entry, is dropped and never blocks the write or the replay.
  A local write that sends `alternates` is refused.
- **The report.** `GET /api/schemas` and `GET /api/schema/<name>` show `key_states`; the reply of
  `lastdb admin alternate-keys check --json` shows the work rows left.
- **Other devices** (proven by part `keys` of `personal_database_proof.py`, steps K0 to K6 of
  `personal_proof_keys.py`, on real nodes and a reference relay). A schema update that reaches a
  device from the log is stored by the same call as a local one, so it stages the same work rows
  and the device fills. A record entry carries no value for a marked field: a device computes the
  entry from the record whenever it applies the entry, before or after it holds the mark, so an
  entry that was written before a mark is never skipped or refused for it.
- **Snapshots.** A fill signs nothing: its commits add no entry to the device's stream. A
  snapshot is cut under the write gate, where a page of a fill and the place its work row saves
  are one commit, so a cut holds whole pages and the row that says where the fill is. A device
  that restores from a cut taken during a fill finds the row when its store opens and goes on
  from that place. A snapshot is published again when the files differ from the last one, also
  when no entry was signed between them, so a snapshot asked for after a fill holds the filled
  key. No snapshot is taken on its own for a fill (the automatic one counts signed entries): until
  the next snapshot a restoring device gets the cut from during the fill, and finishes it.

Rules that bind the work: one definition of typed order; no branch on the kind of database; no
migration code (the fill and the rebuild are a rebuild of derived data from the records, and
change no record); tests stay retired, so proof is the CI proof jobs; no local builds; nothing
is removed from the node while an installed app still uses it.

## 10. Not known yet

- Whether every installed app's keys can be written as whole typed fields. Papercuts: yes.
  An app whose key holds a time as text in its own format needs that field typed as a time. Brain's `recent`, `by_status` and `by_design`, Loom's, last-corp's, lastseek's and
  routines' keys are not checked.
- Decided, no longer open: a schema that marks a field stays the same schema for the schema
  service and the app registry (section 3, and decision 4 of section 8).
- How long a fill takes on the primary's largest schema. The wait of question B is 10 seconds
  (section 9); the CI proof prints the time for 8000 records.
- The size of the entries on disk and in a snapshot for the primary. The old index held the same
  entries until 2026-11-30, so this is a return to that size, not a new cost.
- Decided, no longer open: computing keys on replay closes the papercut about entries that
  predate a key, for marked fields (step K1 of the device proof). An entry of another device that
  lacks the value of a named, app-sent key was not applied while that form existed; the named form
  went away in plan step 4, and such a value is now ignored.
- How an app's existing text-prefix reads (for example a range that starts with `p0#`) are
  rewritten as whole-part prefixes, app by app, in plan step 3.
- Which fields in the installed apps' schemas are untyped today. Each field a key names needs a
  type before that app can move.
