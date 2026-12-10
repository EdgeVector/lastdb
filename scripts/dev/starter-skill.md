---
name: notes-usage
description: Create a note and verify its readback in the LastDB starter app.
---

# Use @APP_ID@

Check the installed app and version with `lastdb app run @APP_ID@ @APP_ID@ --version`.
When the user asks you to create a note and verify it, run:

```sh
lastdb app run @APP_ID@ @APP_ID@ roundtrip 'Note text'
```

Replace the sample text with the requested note. This command creates a new
record and prints the exact text it read back. Run it once and compare the
output. If the result is uncertain, check the records before retrying because
each invocation creates a new note. Record which database you used when
reporting the result.

From the source checkout, use the isolated developer session instead:

```sh
lastdb dev exec --as-app @APP_ID@ owner -- ./bin/@APP_ID@ roundtrip 'Note text'
```

Start the session and install the checkout on its owner node before running
the command. The workflow uses the app's declared access.
