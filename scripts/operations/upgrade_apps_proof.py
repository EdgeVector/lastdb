#!/usr/bin/env python3
"""`lastdb upgrade` rolls back when an installed app stops working, and keeps a build that serves it.

Three builds of the commit under test, made by the CI job:

  base   the build under test: it is installed as a service and it runs each `lastdb upgrade`
  bad    the same source with one change (`refuse` below): the node refuses every read through
         an alternate key, as the build of the 2026-11-30 incident did
  good   the same source under another version

The home is a fresh synthetic one under /tmp of a CI runner. Brain is installed from the PROD
registry with `lastdb app install`, and its manifest declares alternate keys.

  refuse   edit the checked-out source so the next build is the bad one
  run      1. install base as a service, install Brain, and declare each alternate key of its
              manifest on this device, so the node serves the reads through them
           2. `lastdb app status --check` is current; with one key removed it is red and names
              the key; with the key back it is current again
           3. `lastdb upgrade --pair bad`: exit 3, step `apps`, the reason names the app and the
              key, base runs again, the version is rejected, `--status` shows it
           4. `lastdb upgrade --pair good`: exit 0, the good build runs, the app is current
"""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from node_updater_host import (Fail, Host, call, read_record, require, running_build,  # noqa: E402
                               say, seed_and_write)

APP = "brain"
READ_SOURCE = Path("lastdb_node/src/exec/app_api/read.rs")
ANCHOR = "    let owner_dir = file_dir(host, &item)?;\n"
REFUSAL = "alternate key is not declared"
KEYS = "/v1/x/alternate-keys"


def summary(text):
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as stream:
            stream.write(text + "\n")


def cmd_refuse(_args):
    """One change to the source: a read through an alternate key is refused."""
    text = READ_SOURCE.read_text()
    require(text.count(ANCHOR) == 1,
            f"{READ_SOURCE} no longer holds the line this proof changes; update ANCHOR in {Path(__file__).name}")
    refusal = f'    if item.via.is_some() {{\n        return Err(bad("{REFUSAL}"));\n    }}\n'
    READ_SOURCE.write_text(text.replace(ANCHOR, refusal + ANCHOR))
    say(f"{READ_SOURCE}: every read through an alternate key is now refused")


def version_of(host, folder):
    done = host.manager(str(folder / "lastdbd"), "--version")
    require(done.returncode == 0, f"{folder}/lastdbd --version failed")
    return done.stdout.split()[-1]


def app_state(host, base):
    done = host.lastdb(base, "app", "status", APP, "--check", "--json")
    rows = json.loads(done.stdout)
    require(len(rows) == 1 and rows[0]["app"] == APP, f"app status printed {done.stdout[:300]}")
    return rows[0]


def wait_current(host, base, seconds=60):
    """A key that the node still builds is refused for a moment after a start."""
    deadline = time.monotonic() + seconds
    while True:
        state = app_state(host, base)
        if state["state"] == "current":
            return
        require(time.monotonic() < deadline, f"{APP} is {state['state']}: {state.get('probe')}")
        time.sleep(2)


def manifest_keys(host):
    """{schema: {key name: a device definition}} for each alternate key of the installed manifest."""
    manifest = json.loads((host.apps / APP / "current/source/lastdb-app.json").read_text())
    found = {}
    for entry in manifest["schemas"]:
        names = (entry.get("record_keys") or {}).get("alternates") or {}
        fields = entry["fields"]
        first = sorted(fields)[0] if isinstance(fields, dict) else fields[0]
        if names:
            schema = entry["name"] if "/" in entry["name"] else f"{APP}/{entry['name']}"
            found[schema] = {name: {"hash": {"literal": name}, "range": [{"field": first}], "missing": "omit"}
                             for name in names}
    require(found, f"the {APP} manifest declares no alternate key")
    return found


def declare(host, schema, keys):
    """PUT the device keys of one schema on the owner socket."""
    from node_updater_host import Unix
    conn = Unix(host.sock)
    try:
        conn.request("PUT", KEYS, json.dumps({"schema": schema, "keys": keys}),
                     {"Content-Type": "application/json", "X-LastDB-Client": "upgrade-apps-proof"})
        reply = conn.getresponse()
        raw = reply.read()
    finally:
        conn.close()
    require(reply.status == 200, f"PUT {KEYS} {schema}: HTTP {reply.status}: {raw[:300]!r}")


def wait_ready(host, schema, seconds=60):
    deadline = time.monotonic() + seconds
    while True:
        keys = call(host.sock, f"{KEYS}?schema={quote(schema, safe='')}")["keys"]
        if all(key["state"] == "ready" for key in keys):
            return
        require(time.monotonic() < deadline, f"the keys of {schema} did not build: {keys!r}")
        time.sleep(0.5)


def step_install(host, base, results):
    say("1. install the build under test as a service, install Brain, declare its alternate keys")
    done = host.lastdb(base, "service", "install", "--json")
    require(done.returncode == 0, f"service install exited {done.returncode}")
    host.set_soak(5)
    note = f"proof-{os.urandom(6).hex()}"
    seed_and_write(host.sock, note)
    done = host.lastdb(base, "app", "install", APP, "--env", "prod", "--channel", "next", "--accept-install",
                       "--json", timeout=600)
    require(done.returncode == 0, f"lastdb app install {APP} exited {done.returncode}")
    keys = manifest_keys(host)
    for schema, names in keys.items():
        declare(host, schema, names)
    for schema in keys:
        wait_ready(host, schema)
    count = sum(len(names) for names in keys.values())
    results.append(f"1 service, {APP} and {count} alternate keys of {len(keys)} schemas on the device: ok")
    return note, keys


def step_status(host, base, keys, results):
    say("2. lastdb app status --check reads through every declared alternate key")
    wait_current(host, base)
    schema = sorted(keys)[0]
    removed = sorted(keys[schema])[0]
    declare(host, schema, {name: spec for name, spec in keys[schema].items() if name != removed})
    state = app_state(host, base)
    problem = str(state.get("probe"))
    require(state["state"] == "red" and schema in problem and removed in problem and REFUSAL in problem,
            f"with {schema} {removed} removed the status is {state['state']}: {problem}")
    declare(host, schema, keys[schema])
    wait_ready(host, schema)
    wait_current(host, base)
    results.append(f"2 status --check: current; red and naming {schema} {removed} with that key removed; current again: ok")


def step_bad(host, base, bad, note, results):
    version, good_link = version_of(host, bad), host.link("current")
    say(f"3. lastdb upgrade --pair to a build that refuses the app's reads ({version})")
    started = time.monotonic()
    done = host.lastdb(base, "upgrade", "--pair", str(bad), "--json")
    require(done.returncode == 3, f"upgrade --pair exited {done.returncode}, not 3 (rolled back)")
    last = host.history()[-1]
    require(last["result"] == "rolled-back" and last["step"] == "apps" and last["to"] == version,
            f"history says {last!r}")
    require(APP in last["detail"] and REFUSAL in last["detail"], f"the reason does not name the app and the refusal: {last['detail']}")
    require(host.link("current") == good_link, f"current is {host.link('current')}, not {good_link}")
    require(running_build(host.sock) == version_of(host, base), "the old build does not run after the rollback")
    require(version in host.rejected(), f"{version} is not in upgrade/rejected: {host.rejected()}")
    status = host.lastdb(base, "upgrade", "--status").stdout
    rejected = re.search(r"^Rejected:.*$", status, re.M)
    require(rejected is not None and version in rejected[0], f"--status does not list {version} as rejected: {status}")
    require(REFUSAL in status, f"--status does not show the reason: {status}")
    require(read_record(host.sock)["note"] == note, "the known record changed after the rollback")
    wait_current(host, base)
    timing = [line.strip() for line in done.stderr.splitlines() if "apps before the switch" in line]
    results.append(f"3 upgrade to {version} rolled back at step apps in {int(time.monotonic() - started)} s, "
                   f"the old build serves the app, the version is rejected: ok")
    results.append(f"  reason: {last['detail'][:400]}")
    results.extend(f"  {line}" for line in timing)


def step_good(host, base, good, note, results):
    version = version_of(host, good)
    say(f"4. lastdb upgrade --pair to a build that serves the app's reads ({version})")
    started = time.monotonic()
    done = host.lastdb(base, "upgrade", "--pair", str(good), "--json")
    require(done.returncode == 0, f"upgrade --pair exited {done.returncode}, not 0")
    last = host.history()[-1]
    require(last["result"] == "upgraded" and last["to"] == version, f"history says {last!r}")
    require(running_build(host.sock) == version, "the good build does not run")
    require(version not in host.rejected(), f"{version} is rejected")
    require(read_record(host.sock)["note"] == note, "the known record changed")
    wait_current(host, good)
    timing = [line.strip() for line in done.stderr.splitlines() if "apps " in line and " ms)" in line]
    results.append(f"4 upgrade to {version} kept in {int(time.monotonic() - started)} s, the app is current: ok")
    results.extend(f"  {line}" for line in timing)


def cmd_run(args):
    require(os.environ.get("GITHUB_ACTIONS") == "true", "run this product exercise in CI")
    host, results = Host(), []
    host.apps = host.root / "apps"
    host.env["LASTDB_APPS_ROOT"] = str(host.apps)
    try:
        host.prepare()
        note, keys = step_install(host, args.base, results)
        step_status(host, args.base, keys, results)
        step_bad(host, args.base, args.bad, note, results)
        step_good(host, args.base, args.good, note, results)
    except BaseException:
        host.diagnostics()
        summary("### Upgrade and installed apps: FAILED\n\n" + "\n".join(f"- {r}" for r in results))
        raise
    finally:
        host.cleanup()
    summary("### Upgrade and installed apps: passed\n\n" + "\n".join(f"- {r}" for r in results))
    for line in results:
        say(line)
    say("passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("refuse").set_defaults(run=cmd_refuse)
    run = sub.add_parser("run")
    for flag in ("--base", "--bad", "--good"):
        run.add_argument(flag, type=Path, required=True)
    run.set_defaults(run=cmd_run)
    args = parser.parse_args()
    try:
        args.run(args)
    except Fail as error:
        print(f"upgrade_apps_proof: FAILED: {error}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
