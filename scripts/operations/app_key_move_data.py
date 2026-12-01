"""Synthetic data and reads of each app the key move proof covers, through the app's own commands.

One entry for each app id, in `APPS`:

- `source`: the GitHub checkout URL of the app.
- `write(run, records)`: fills the database through the installed commands of the version to move
  from. Returns the number of commands it ran.
- `reads(run)`: every list and read command of the app, as `{label: [items in the order returned]}`.
  The proof runs it before and after the move and compares each label.
- `after(run)`: new writes, closes and reads on the moved database. Returns one line for each check.

`run(argv, stdin=None, retries=0)` starts one installed command and returns its stdout. It raises
when the command fails. app_key_move_proof.py supplies it.

Papercuts is the first entry. Add an app here when it moves its keys.
"""
from concurrent.futures import ThreadPoolExecutor
import json

WRITERS = 3
READERS = 8


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


# --- papercuts -------------------------------------------------------------------------------

STATES = ("open", "partial", "fixed", "verified", "wontfix", "retired", "duplicate")
SEVERITIES = ("p0", "p1", "p2", "p3")
# Names that share a start, and the characters a component may hold.
COMPONENTS = ("ci", "ci-tools", "ci.tools", "cli/sub", "node", "apps_x")
GOALS = ("goal-alpha", "goal-alpha-two", "goal-beta")


def slug(n):
    return f"km-{n:04d}"


def planned(n):
    """What record `n` holds after `write`: its fields that a key reads."""
    state = ("open", "open", "open", "open", "partial", "fixed", "verified", "wontfix", "retired", "duplicate")[n % 10]
    if n % 20 in (6, 8):
        state = "open"  # a sighting on a verified or a retired papercut opens it again
    return {"component": COMPONENTS[n % len(COMPONENTS)], "severity": SEVERITIES[(n // 3) % 4], "state": state,
            "goal": "" if n % 4 == 0 else GOALS[n % 3]}


def papercuts_write(run, records):
    """`papercut file` for each record, then goals, closes and sightings, as an agent uses the app."""
    require(records >= 40, "the papercuts data needs at least 40 records")
    run(["papercut", "ping"])
    # A new home has no count records. The version to move from writes them once.
    run(["papercut", "recount"])
    done = [2]

    def one(n):
        plan, name, count = planned(n), slug(n), 0

        def step(*argv):
            nonlocal count
            # A count record that another writer changed makes the command give up after its own retries.
            run(["papercut", *argv], retries=4)
            count += 1

        step("file", "--slug", name, "--new", "--title", f"Key move proof papercut {n}",
             "--symptom", f"synthetic symptom number {n} of the key move proof", "--component", plan["component"],
             "--severity", plan["severity"], "--repo", "EdgeVector/synthetic", "--reporter", "key-move-proof",
             "--tags", f"proof,batch-{n % 7}", "--text", f"synthetic detail {n}: " + "x" * (n % 50))
        if plan["goal"]:
            step("set", name, "--goal", plan["goal"], "--note", "joined a repair goal")
        kind = n % 10
        if kind == 4:
            step("set", name, "--state", "partial", "--note", "half repaired")
        elif kind == 5:
            step("close", name, "--state", "fixed", "--evidence", "synthetic fix", "--fixed-by", f"EdgeVector/synthetic #{n}")
        elif kind == 6:
            step("close", name, "--state", "verified", "--evidence", "synthetic check", "--verified-by", "a synthetic live check")
        elif kind == 7:
            step("close", name, "--state", "wontfix", "--evidence", "accepted", "--decision-ref", "decision-key-move-proof")
        elif kind == 8:
            step("close", name, "--state", "retired", "--evidence", "stale by age")
        elif kind == 9:
            step("close", name, "--state", "duplicate", "--evidence", "the same defect", "--duplicate-of", slug(n - 9))
        if n % 5 == 0 or n % 20 in (6, 8):
            # On a fixed papercut this marks after_fix. On a verified or a retired one it opens it again.
            step("see", name, "--text", f"seen again {n}", "--reporter", "key-move-proof")
        if n % 15 == 0:
            step("see", name, "--type", "evidence", "--text", f"more evidence {n}", "--ref", f"run-{n}")
        return count

    # A duplicate names an earlier papercut, so the papercuts it names are written first.
    first = [n for n in range(records) if n % 10 != 9]
    with ThreadPoolExecutor(max_workers=WRITERS) as pool:
        done += list(pool.map(one, first))
        done += list(pool.map(one, [n for n in range(records) if n % 10 == 9]))
    return sum(done)


def _list(run, *arguments):
    reply = json.loads(run(["papercut", "list", *arguments, "--limit", "100000", "--json"]))
    require(reply["truncated"] is False, f"papercut list {' '.join(arguments)} was cut short")
    return reply["papercuts"]


def papercuts_reads(run):
    """Every list and read command, with every argument form that reads through a different key."""
    jobs = {}
    for state in STATES:
        jobs[f"list --state {state}"] = lambda state=state: _list(run, "--state", state)
        for severity in SEVERITIES:
            jobs[f"list --state {state} --severity {severity}"] = (
                lambda state=state, severity=severity: _list(run, "--state", state, "--severity", severity))
        for component in COMPONENTS:
            jobs[f"list --component {component} --state {state}"] = (
                lambda state=state, component=component: _list(run, "--component", component, "--state", state))
    jobs["list --state open --severity p0,p1"] = lambda: _list(run, "--state", "open", "--severity", "p0,p1")
    for goal in (*GOALS, "goal-none"):
        jobs[f"list --goal {goal}"] = lambda goal=goal: _list(run, "--goal", goal)
        jobs[f"list --goal {goal} --state open"] = lambda goal=goal: _list(run, "--goal", goal, "--state", "open")
    jobs["census"] = lambda: [json.loads(run(["papercut", "census", "--json"]))]
    jobs["count --state open --severity p0,p1"] = lambda: [json.loads(
        run(["papercut", "count", "--state", "open", "--severity", "p0,p1", "--json"]))]
    jobs["count --state " + ",".join(STATES)] = lambda: [json.loads(
        run(["papercut", "count", "--state", ",".join(STATES), "--json"]))]
    with ThreadPoolExecutor(max_workers=READERS) as pool:
        found = dict(zip(jobs, pool.map(lambda job: job(), jobs.values())))
        # One read by primary key and one range read for every papercut the lists returned.
        slugs = sorted({item["slug"] for state in STATES for item in found[f"list --state {state}"]})
        found[f"show <slug>, each of {len(slugs)} papercuts"] = list(pool.map(
            lambda name: json.loads(run(["papercut", "show", name, "--json"])), slugs))
        found[f"sightings <slug>, each of {len(slugs)} papercuts"] = list(pool.map(
            lambda name: json.loads(run(["papercut", "sightings", name, "--limit", "1000", "--full", "--json"])), slugs))
    return found


def papercuts_after(run):
    """New writes, closes and reads through each marked field, on the database the move converted."""
    lines = []
    census = json.loads(run(["papercut", "census", "--json"]))
    held = {state: {item["slug"] for item in _list(run, "--state", state)} for state in STATES}
    require({state: len(names) for state, names in held.items()} == {state: census[state] for state in STATES},
            f"the lists by state do not hold the counts of the census: {census!r}")
    total = census["total"]
    opened = sorted(held["open"])
    require(len(opened) >= 12, "the moved database holds fewer than 12 open papercuts")

    # New papercuts, with and without a goal.
    for n in range(20):
        name = f"km-new-{n:02d}"
        run(["papercut", "file", "--slug", name, "--new", "--title", f"New after the move {n}",
             "--symptom", f"a symptom first seen after the key move {n}", "--component", COMPONENTS[n % 3],
             "--severity", SEVERITIES[n % 4], "--reporter", "key-move-proof", "--text", "written by the candidate"])
        if n % 2:
            run(["papercut", "set", name, "--goal", "goal-after-move"])
    in_goal = {item["slug"] for item in _list(run, "--goal", "goal-after-move")}
    require(in_goal == {f"km-new-{n:02d}" for n in range(20) if n % 2}, f"the new goal lists {sorted(in_goal)!r}")
    lines.append("20 new papercuts filed; the 10 given a goal are listed through `goal_slug`, the others are not")

    # The exact dedupe reads through `symptom_hash`: a record the old version wrote, and a new one.
    for name, symptom in ((slug(1), "synthetic symptom number 1 of the key move proof"),
                          ("km-new-00", "A symptom first seen AFTER the key move 0!")):
        reply = json.loads(run(["papercut", "file", "--title", "The same again", "--symptom", symptom,
                                "--component", "ci", "--reporter", "key-move-proof", "--json"]))
        require(reply.get("result") == "known" and reply.get("slug") == name,
                f"a papercut with the symptom of {name} was not found through symptom_hash: {reply!r}")
    lines.append("`papercut file` with the symptom of an old and of a new papercut answers `known` (read through `symptom_hash`)")

    # State changes move a record between the values of `state` and inside `component`.
    fixed, partial, moved = opened[:3]
    cleared = next(name for name in opened[3:] if json.loads(run(["papercut", "show", name, "--json"]))["goal_slug"])
    run(["papercut", "close", fixed, "--state", "fixed", "--evidence", "fixed after the move", "--fixed-by", "EdgeVector/synthetic #1"])
    run(["papercut", "set", partial, "--state", "partial"])
    run(["papercut", "set", moved, "--component", "moved-component", "--severity", "p0"])
    run(["papercut", "set", cleared, "--goal", ""])
    now = {state: {item["slug"] for item in _list(run, "--state", state)} for state in ("open", "partial", "fixed")}
    require(fixed in now["fixed"] and fixed not in now["open"], f"{fixed} was closed and the lists by state do not show it")
    require(partial in now["partial"] and partial not in now["open"], f"{partial} is partial and the lists do not show it")
    there = [item["slug"] for item in _list(run, "--component", "moved-component", "--state", "open")]
    require(there == [moved], f"the list of the new component holds {there!r}, expected {moved}")
    old_component = json.loads(run(["papercut", "show", fixed, "--json"]))["component"]
    listed = {item["slug"] for item in _list(run, "--component", old_component, "--state", "fixed")}
    require(fixed in listed, f"{fixed} is not listed as fixed under its component {old_component}")
    require(moved in {item["slug"] for item in _list(run, "--state", "open", "--severity", "p0")},
            f"{moved} is not listed under its new severity")
    for goal in (*GOALS, "goal-after-move"):
        require(cleared not in {item["slug"] for item in _list(run, "--goal", goal)},
                f"{cleared} has no goal and the list of {goal} still holds it")
    lines.append("a close, a state change, a component and severity change and a cleared goal each moved the "
                 "record in the lists by state, component, severity and goal")

    # The counts follow, and a recount from the keys changes nothing.
    census = json.loads(run(["papercut", "census", "--json"]))
    require(census["total"] == total + 20, f"the census counts {census['total']} papercuts, expected {total + 20}")
    recount = json.loads(run(["papercut", "recount", "--json"]))
    require(recount["counts"] == recount["previous"], f"a recount from the keys changed the counts: {recount!r}")
    gate = json.loads(run(["papercut", "count", "--state", "open", "--severity", "p0,p1", "--json"]))["count"]
    wanted = len(_list(run, "--state", "open", "--severity", "p0,p1"))
    require(gate == wanted, f"count says {gate} open p0 and p1 papercuts, the list holds {wanted}")
    lines.append(f"the census holds {census['total']} papercuts, `recount` from the keys changes no count, and "
                 f"`count` agrees with the list ({gate} open p0 and p1)")
    return lines


APPS = {
    "papercuts": {"source": "https://github.com/EdgeVector/papercuts.git", "write": papercuts_write,
                  "reads": papercuts_reads, "after": papercuts_after},
}
