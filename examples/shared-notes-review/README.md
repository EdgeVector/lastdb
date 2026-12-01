# Shared notes on an ephemeral Org

This small Node.js app uses the public `@lastdb/app-sdk` to create notes, read them and follow a writer's pending mutation. It expects a LastDB CLI with `dev`, Node.js 18 or later and the matching SDK package.

From the app directory with the SDK installed:

```sh
lastdb dev up --preset org
lastdb dev exec owner -- node notes.mjs init
lastdb dev stop owner
lastdb dev exec writer -- node notes.mjs write welcome "Hello from the writer"
lastdb dev exec reader -- node notes.mjs show welcome
lastdb dev start owner
lastdb dev exec writer -- node notes.mjs status <mutation-id>
lastdb dev exec reader -- node notes.mjs show welcome
lastdb dev down
```

The writer prints a mutation ID. Poll its status until published, then read the note as the reader. All code passes the Org database ID from the session to each record operation.

For this review, `walkthrough.py` also runs the app on the restricted app socket. `register.py` gives each member's node the app's declared access. The reviewed CLI's ordinary `dev exec` opens the selected member's owner socket.
