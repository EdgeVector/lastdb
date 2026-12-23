# LastDB SDK changes

## 7.23.0 · Deletion time on `payment_required`

- **Show the time when it is there.** A `sync_notice` in state
  `payment_required` can now include `billing_after_ms`, for example after free
  months end with no subscription. No type changes.
- **Owner status.** `status.cloud_sync` can now include `free_until_ms`, the end
  of a free period. Apps don't read it.

## 7.21.0 and 7.22.0 · No change for apps

7.21.0 adds `lastdb app recommend`, an owner command. 7.22.0 rewords contract comments.

## 7.20.0 · Error codes on unlisted statuses

[Merged December 21, 2026 in #2714](https://github.com/EdgeVector/lastdb/pull/2714) · App API 6

- **Handle these as refusals.** The TypeScript, Rust and Python clients now
  return an API error for a known error code on a status the route doesn't
  list, as long as the status belongs to that code. App routes used to report
  a contract mismatch.
- **Keep checking for mismatches.** A known code on any other status is still
  a contract mismatch.
- **Regenerate Python.** [Build the client](app-api.md#python-apps) again from
  a checkout that includes #2714.

## 7.19.0 · No change for apps

Developer payout additions to owner commands and their output types only.

## 7.18.0 · Finding the billing host

[Merged December 20, 2026 in #2704](https://github.com/EdgeVector/lastdb/pull/2704) · App API 6

- **Read the optional host.** A `sync_notice` can now include `billing_host`,
  a public hostname without a path or credentials. It can be absent.
- **Check it before you link to it.** Accept only the Cloud
  domain or a direct subdomain of it, as [databases](app-api.md#databases)
  describes. If the host is absent or unfamiliar, point the person to the owner
  CLI commands.

## 7.17.0 · No change for apps

The owner command for payment status gains a help link. Apps don't call it.

## 7.16.0 · Cloud sync notices

[Merged December 20, 2026 in #2695](https://github.com/EdgeVector/lastdb/pull/2695) · App API 6

- **Show the notice if there is one.** The `list` action of
  [databases](app-api.md#databases) can return `sync_notice`. Its `state` can be
  `off`, `payment_failed`, `payment_required` or `unavailable`. Ignore values
  you don't know.
- **Warn about deletion when a time is given.** `billing_after_ms` is the
  earliest time cloud copies may be deleted for nonpayment, in Unix
  milliseconds. It can be absent.
- **Don't read silence as healthy.** No notice is no guarantee about sync or
  payment. A socket bound to a database never receives one.

## 7.15.0 · Missing and recovered files

[Merged December 19, 2026 in #2684](https://github.com/EdgeVector/lastdb/pull/2684) · App API 6

- **Check for `missing`.** A record's `file` information can now include
  `missing: true`: the version was found neither on the device taking the
  snapshot nor in cloud backup. With no local copy, `local` and a requested
  `path` are null. The field is left out otherwise.
- **Use the returned path.** When a linked original is gone or changed, a read
  with `file: true` can export the backed-up file to your app's data folder.
  The path then differs from the original's. Your grant must name the data
  folder. See [files](app-api.md#files).
- **Still handle `not_found`.** A read can return it when there is neither a
  usable original nor a backup.

## 7.14.0 · No change for apps

Adds an owner output type that lists an account's cloud databases.

## 7.13.0 · Checking optional request fields

[Merged December 16, 2026 in #2619](https://github.com/EdgeVector/lastdb/pull/2619) · App API 6

- **Check before using a newer field.** The features reply can now include
  `request_options`, which lists optional request fields by operation, such as
  `via` under `read` and `inline_file` under `write`. A missing map, operation
  or field means support has not been established.
- **Use the TypeScript helper.** After `checkVersion()`, pass the
  `appFeatures()` reply, the operation and the field to `requireRequestOption`.
  It throws if the node does not list the field.
- **Keep older nodes working.** If feature discovery returns 404, send requests
  without the option. A listed field still requires permission. See
  [feature discovery](app-api.md#discover-optional-operations).

## 7.12.0 · New error statuses and retry rules

[Merged December 16, 2026 in #2617](https://github.com/EdgeVector/lastdb/pull/2617) · App API 6

- **Expect unfamiliar errors.** An error code your client doesn't know, on a
  new 4xx or 5xx status, now reaches you as a refusal. It needs a valid error
  body. Keep a fallback for unknown codes. See [errors](app-api.md#errors).
- **Retry only when told to.** If you retry by hand, including in Python, check
  `retryable`. A 503 or a `Retry-After` header alone does not mean a write is
  safe to repeat. For `share_configuration_unconfirmed`, wait and check the
  current grants or connection before you make a new request.
- **Drop cursor handling for database and schema lists.** The `list`, `grants`,
  `heads`, `relays` and `schemas` actions return everything and accept no
  cursor. `heads` now returns `next_cursor: null`; older nodes leave it out.
- **Regenerate Python.** [Build the client](app-api.md#python-apps) again from
  a checkout that includes #2617.

## 7.11.0 · Discovering actions and handling errors

App API 6 stays in place. Existing apps can keep their manifest version.

- **Discover actions.** A new node lists actions under the operation that
  provides them. Older nodes can omit this information. Keep using the
  original API 6 operations and check support before using a newer action.
  A listed action still requires permission. See [feature discovery](app-api.md#discover-optional-operations).
- **Respect retry delays.** Rust and TypeScript keep successful reads and retry
  only the items that can succeed later. If one asks for a second and another
  asks for two seconds, the group waits two seconds. If that exceeds your
  configured limit, the SDK returns the refusals. Python leaves retries to you.
- **Find the bad read.** When a node can parse the list, it reports the position
  of the first malformed item. The first position is zero.
- **Handle invalid values.** TypeScript and Python reject malformed known
  values, such as an object where an error code must be text. They still
  accept unfamiliar error names in replies. Check requests before upgrading
  if you send values outside the documented choices.

## 7.10.0 · Editing records and checking numbers

[Merged December 16, 2026 in #2612](https://github.com/EdgeVector/lastdb/pull/2612) · App API 6

**Use `update` when an app edits only part of a record.** Existing `replace`
calls still replace the whole record. Upgrading alone won't change them.
The new number checks apply automatically to record reads and writes, even
if your app never calls `update`.

Keep `app_api_version` at `6`. The upgrade requires no database migration.
Server operations and the way devices sync stay the same.

### Edit a note without losing fields

Suppose an older app knows about `title` and `text`. A newer app has added
`color`. If the older app rebuilds the note from the two fields it knows and
sends a replacement, it can erase the color even with the correct revision.

| What the app does | Title | Text | Color |
| --- | --- | --- | --- |
| Reads the original note | Draft | Buy milk | Blue |
| Replaces it with only the title and text | Groceries | Buy milk | Lost |
| Uses `update` on the original note to change the title | Groceries | Buy milk | Blue |

Pass the **complete row returned by the read**, including its key, revision and
all fields. Keep the original row separate from any form that shows only some
fields. The SDK can preserve only what you give it.

These examples use a note in the default database. For a named database, pass
the same `database` you read from or set `edit.database` in Rust.

**TypeScript** · `@lastdb/app-sdk` 7.10.0

```ts
const reply = await client.update({
  schema: 'notes/Note',
  current: row,
  set: { title: 'Groceries' },
});
```

**Python** · [Regenerate the client](app-api.md#python-apps) from a checkout
that includes #2612.

```python
reply = client.update(
    schema="notes/Note", current=row, set={"title": "Groceries"}
)
```

**Rust** · `lastdb_app_client` 7.10.0

```rust
use lastdb_app_client::{lastdb_api::SchemaName, CallOptions, RecordUpdate};

let mut edit = RecordUpdate::new(SchemaName("notes/Note".into()), &row);
edit.set.0.insert("title".into(), "Groceries".into());
let reply = client.update(edit, &CallOptions::NONE)?;
```

### Choose what to change

| Intent | TypeScript example | Result |
| --- | --- | --- |
| Leave a field alone | Leave `color` out of `set` and `remove` | Keeps its current value |
| Set a value | `set: { color: 'green' }` | Replaces the whole field, including any nested object or list |
| Store an explicit null | `set: { color: null }` | Stores null if the schema allows it |
| Remove a field | `remove: ['color']` | Omits the field from the replacement |

Name at least one field. A field cannot appear in both `set` and `remove`.
Both file attachments stay in place. Use [`write` with `replace`](app-api.md#write)
when you intend to supply the entire record or change an attachment.

### Handle a competing edit

The SDK copies the original fields, applies the edit and sends one full
replacement with the original key and revision. It makes no extra read.
The usual [write outcomes](app-api.md#write) apply.

- **Applied** means this node saved the record.
- **Pending** means the node submitted a proposal. Check `write_status` before
  telling the user it was saved.
- **Revision conflict** means the local record changed. Read it again, compare
  the changes and decide whether to reapply the edit. Simply copying the new
  revision onto the old record can erase someone else's changes.

Two offline devices can each save a different edit to the same note. When
they reconnect, one version of the record fields wins. A title edit on one
device and a color edit on another can still overwrite each other.

### Check numbers before upgrading

A numeric ID such as `9007199254740993` can become `9007199254740992` in
JavaScript. The TypeScript SDK now refuses the read instead of handing the
app a changed ID. This can surface when the app edits an unrelated field.

| Client | What happens to record numbers |
| --- | --- |
| TypeScript | Rejects integers outside −9,007,199,254,740,991 through 9,007,199,254,740,991, plus `NaN` and infinities. `ContractMismatchError` identifies the field. |
| Python | Rejects integers below −2⁶³ or above 2⁶⁴ − 1, plus `NaN` and infinities. `ContractError` identifies the field. Individual schemas can impose narrower limits. |
| Rust | Copies existing JSON integers exactly. When building a value from a float, check `serde_json::Number::from_f64` first. The SDK cannot detect a value already converted to null. |

The TypeScript and Python checks include nested objects and lists. For large
IDs shared with JavaScript, use a string field and keep the digits as text
from the source. For an existing numeric ID, recover the exact value with a
client that can read it before moving it to a string field. Turning an already
rounded number into a string cannot recover the missing digits.
