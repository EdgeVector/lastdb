"""The apps' own commands, run through the installed command links.

One table, no code per app. Each row is a command of an installed app that is
cheap and reads or writes LastDB the way a person or an agent uses it: the
app's setup, a write, and a listing. The command link in `~/.local/bin` starts
the `lastdb` launcher, so the app talks to the app socket under its own grant.
An app with no row here is covered by the generic manifest check alone.

`{home}` is the LastDB home of the node under test.
"""
import subprocess

BODY = "Installed apps proof record\n"
SECRET = "generated-nonsecret-ci-value"


def step(name, argv, stdin=None, expect=None, quiet=False):
    return {"name": name, "argv": argv, "stdin": stdin, "expect": expect, "quiet": quiet}


COMMANDS = {
    "brain": [
        step("init", ["brain", "init"]),
        step("put concept", ["brain", "put", "ci-app-gate", "--type", "concept"], stdin=BODY),
        step("get concept", ["brain", "get", "ci-app-gate", "--type", "concept"], expect=BODY.strip()),
        step("put design", ["brain", "put", "ci-app-gate-design", "--type", "design"], stdin=BODY),
        step("get design", ["brain", "get", "ci-app-gate-design", "--type", "design"], expect=BODY.strip()),
        step("list", ["brain", "list"], expect="ci-app-gate"),
        step("list designs", ["brain", "list", "--type", "design"], expect="ci-app-gate-design"),
    ],
    "lastsecrets": [
        step("init", ["lastsecrets", "init"]),
        step("put", ["lastsecrets", "put", "ci-app-gate", "--label", "CI app gate", "--provider", "ci",
                     "--purpose", "proof", "--env", "dev", "--value-stdin"], stdin=SECRET),
        step("get", ["lastsecrets", "get", "ci-app-gate"], expect=SECRET, quiet=True),
        step("list", ["lastsecrets", "list"], expect="ci-app-gate"),
    ],
    "papercuts": [
        step("ping", ["papercut", "ping"]),
        step("file", ["papercut", "file", "--slug", "ci-app-gate", "--title", "CI app gate",
                      "--symptom", "a synthetic symptom from the installed apps proof",
                      "--component", "ci", "--severity", "p3", "--text", "synthetic"]),
        step("list", ["papercut", "list"], expect="ci-app-gate"),
        step("census", ["papercut", "census"]),
    ],
    "loom": [
        step("ping", ["loom", "ping"]),
        step("goal list", ["loom", "goal", "list"]),
    ],
    "routines": [step("list", ["routines", "list"])],
    "configurations": [
        step("init", ["configurations", "init"]),
        step("put", ["configurations", "put", "ci-app-gate", "--title", "CI app gate", "--kind",
                     "freeform", "--body", "installed apps proof"]),
        step("get", ["configurations", "get", "ci-app-gate"], expect="installed apps proof"),
        step("list", ["configurations", "list"], expect="ci-app-gate"),
    ],
    "state-machine": [
        step("init", ["sm", "init"]),
        step("list", ["sm", "list", "--status", "running"]),
    ],
    "people": [
        step("check", ["people", "--data-dir", "{home}", "check"]),
        step("person list", ["people", "--data-dir", "{home}", "person", "list"]),
    ],
    "reconciler": [step("status", ["reconciler", "status", "--owner"])],
    "remote": [step("init", ["ra", "init"]), step("list", ["ra", "list"])],
    "lastcorp": [step("agents", ["lastcorp", "agents"])],
}


def run_app(app, links, home, environment, output, timeout=120):
    """Run the rows of one app. Returns (rows run, failures)."""
    done, failures = [], []
    for row in COMMANDS.get(app, []):
        argv = [str(links / row["argv"][0]), *(part.replace("{home}", str(home)) for part in row["argv"][1:])]
        label = f"{app}-cmd-{row['name'].replace(' ', '-')}"
        try:
            result = subprocess.run(argv, env=environment, cwd=str(output), input=row["stdin"], text=True,
                                    capture_output=True, timeout=timeout)
            code, out, err = result.returncode, result.stdout, result.stderr
        except subprocess.TimeoutExpired:
            code, out, err = None, "", f"no result within {timeout} seconds"
        except OSError as error:
            code, out, err = None, "", f"could not start: {error}"
        (output / (label + ".log")).write_text(("" if row["quiet"] else out) + "\n--- stderr\n" + err)
        shown = " ".join(row["argv"])
        done.append(shown)
        if code != 0:
            tail = " | ".join((err or out).strip().splitlines()[-4:])
            failures.append({"command": shown, "error": f"exit {code}: {tail[:600]}"})
        elif row["expect"] and row["expect"] not in out:
            failures.append({"command": shown, "error": f"the output does not contain {row['expect']!r}"
                             if not row["quiet"] else "the output is not the value written"})
    return done, failures
