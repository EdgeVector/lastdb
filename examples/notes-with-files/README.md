# Notes with files

Notes in notebooks, where a note can carry one attached file. It shows how to
use LastDB's key model:

- **A HashRange key.** The notebook is the hash and a time-ordered note ID is the
  range. One range read lists a notebook, oldest first.
- **One alternate key.** `note_tag` is marked `"alternate_key": true`, so
  `via: 'note_tag'` finds every note with a tag, in any notebook.
- **No filter on a field value.** To go through every note, list the keys
  (`keys_only`), then read them by key in batches of up to 64.
- **Batches.** Four notes go in with one `write`. Many notes come back with one `read`.
- **A file blob.** A write names a file by path, and LastDB keeps a reference to
  it. A read with `file: true` returns the path of the bytes. The file stays where it is.

## Run it

You need a [LastDB release](../../README.md#install-on-an-apple-silicon-mac),
Python 3 and [Bun](https://bun.sh/) 1.2 or newer.

```sh
cd examples/notes-with-files
bun install
lastdb dev up
lastdb dev install owner .
lastdb dev exec --as-app example-notes-files owner -- ./bin/example-notes-files roundtrip
```

The round trip prints each step and ends with `notes-with-files round trip ok`.
Try the commands one at a time:

```sh
lastdb dev exec --as-app example-notes-files owner -- ./bin/example-notes-files add trip "Pack" --tag ideas --file ./package.json
lastdb dev exec --as-app example-notes-files owner -- ./bin/example-notes-files list trip
lastdb dev exec --as-app example-notes-files owner -- ./bin/example-notes-files tagged ideas
```

Then check the manifest and the publish listing without publishing anything.
Publishing needs a clean git checkout with an HTTPS `origin` (see
[Publish a release](../../docs/develop-app.md#publish-a-release)).

```sh
lastdb dev check --json
lastdb dev exec owner -- lastdb app publish --manifest lastdb-app.json --channel next --dry-run --json
lastdb dev down --delete
```

## Files

- `lastdb-app.json` declares the `Note` schema, the access the app needs and the launcher.
- `notes.ts` has the reads and writes. `roundtrip.ts` runs and checks every step. `app.ts` is the command line.
