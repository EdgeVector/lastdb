# LastDB SDK changes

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
