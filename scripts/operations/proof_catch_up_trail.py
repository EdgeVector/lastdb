"""What one catch-up leaves in the log of a node, and the rule that it is the same for every database.

A node prints one line when the catch-up of a database moves on (`lastdbd: catch-up of <database>:
<phase>`) and one line each time it re-launches itself in place. The personal database, a shared database
the node owns and one it received take the same steps with the same code, so a device of each kind in the
same case must leave the same phases and the same number of re-launches. `side_by_side` prints them next
to each other and fails when one differs from another or from `EXPECTED`. The shared proof and the personal
proof are separate jobs: both hold their devices to `EXPECTED`, so the kinds are equal across the jobs too.

A start that installed a snapshot closes every store and opens them again in the same process, once
(`REOPENED`). It does so only after nothing holds a closed store. `HELD` are the lines a node prints when a
store of the first open was still held: the trail of every device must hold none.

A device that joins a database has no store of it yet. The snapshot is installed before the store opens for
the first time, so the node neither re-launches nor opens a store again, and it serves the whole time. The
joined database itself answers no request before its lookups are ready: the node holds it back and prints
`OPENS` when it lets requests in. So "lookups ready before it served" is asked of every case: of the node
for a start, of the database for a join.
"""
import re

from record_runs import require

RESTARTING = "lastdbd: restarting in place"
PHASE = re.compile(r"lastdbd: catch-up of ([0-9a-f]+): ([a-z]+)")
SERVING = "lastdbd serving the owner socket"
OPENS = "lastdbd: database {} opens to requests"
REOPENED = "lastdbd: every store closed; the start opens them again"
HELD = ("lastdbd: a closed store is still held", "another owner holds the home",
        "the alternate-key sidecar did not open", "a store that is still open")
CAUGHT_UP = ["behind", "replacing", "applying", "done", "lookups"]
# case -> (the phases of the mark in order, the re-launches in place, how often the stores open again).
EXPECTED = {
    # A device that was stopped when it fell behind, with one unsent entry: its start installs the
    # snapshot, opens the stores again so the files move in, and serves. No re-launch.
    "stopped": (CAUGHT_UP, 0, 1),
    # A running device with one unsent entry: one re-launch when it reads behind.
    "running": (CAUGHT_UP, 1, 1),
    # A device that joined a database after a sweep has no store of it: the snapshot is installed before
    # the store opens for the first time. No re-launch, no second open, and nothing of its own to apply.
    "joined": (["replacing", "done", "lookups"], 0, 0),
    # A running device that loses the relay after it installed the snapshot: it serves the snapshot with
    # its own stream once the relay does not answer, and a turn applies its own entries when the relay is back.
    "cut_off": (["behind", "replacing", "applying", "lookups", "done"], 1, 1),
}


def position(log):
    """Where the log of a node ends now, in bytes."""
    return log.stat().st_size if log.is_file() else 0


def trail(log, start, database):
    """The phases of the mark of `database` and the re-launches in the log after `start`."""
    text = log.read_bytes()[start:].decode(errors="replace")
    phases = []
    for found, phase in PHASE.findall(text):
        if found == database and phases[-1:] != [phase]:
            phases.append(phase)
    # `lookups` says the alternate-key lookups of the new store are ready. The node serves after it.
    ready = text.rfind(f"lastdbd: catch-up of {database}: lookups")
    # What lets requests reach the database after the catch-up: the node begins to serve, or, on a node that
    # serves already, the database that joined opens to requests.
    served = max(text.rfind(SERVING), text.rfind(OPENS.format(database)))
    return {"phases": phases, "relaunches": text.count(RESTARTING),
            "lookups_before_serving": 0 <= ready < served,
            "reopens": text.count(REOPENED), "held": sum(text.count(line) for line in HELD)}


def said(log, start, line):
    """True when the log of a node holds `line` after `start`."""
    with log.open("rb") as file:
        file.seek(start)
        return line.encode() in file.read()


def replacing(database):
    """The line a node prints once the snapshot is installed beside the store and its own stream is kept."""
    return f"lastdbd: catch-up of {database}: replacing"


def side_by_side(case, rows):
    """Print the trail of each device of `case` next to the others; fail when they are not the same."""
    phases, relaunches, reopens = EXPECTED[case]
    print(f"catch-up, {case} and behind (expected: {' > '.join(phases)}; {relaunches} re-launch(es); the stores "
          f"open again {reopens} time(s) in the process, and none is held):", flush=True)
    for label, row in rows.items():
        print(f"  {label:<40} {' > '.join(row['phases']):<50} re-launches {row['relaunches']}, lookups ready "
              f"before it served: {row['lookups_before_serving']}, stores opened again {row['reopens']}, "
              f"held {row['held']}", flush=True)
    for label, row in rows.items():
        require(row == {"phases": phases, "relaunches": relaunches, "lookups_before_serving": True,
                        "reopens": reopens, "held": 0},
                f"{label} did not catch up as every database does ({case}): {row!r}")
    return rows
