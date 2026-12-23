#!/usr/bin/env python3
"""`lastdb upgrade` rolls back when an installed app stops working, and keeps a build that serves it.

Three builds of the commit under test, made by the CI job:

  base   the build under test: it is installed as a service and it runs each `lastdb upgrade`
  bad    the same source with one change (`refuse` below): the node refuses every read through
         an alternate key, as the build of the 2026-11-30 incident did
  good   the same source under another version

Each home is a fresh synthetic one under /tmp of a CI runner. The installed app is a sample app
of this repository, written by upgrade_proof_sample_app.py: one schema with one field marked as
an alternate key, a shell launcher and a probe. The real `lastdb app install` installs it from a
signed local registry: a folder that holds the listing `lastdb app publish --dry-run` builds,
signed by keys made for the run. No registry app is installed and no registry is read
(Tom, 2026-12-07: LastDB CI installs no apps).

  refuse   edit the checked-out source so the next build is the bad one
  run      0. upgrade a home written by the pinned Homebrew release and read its known record
           1. a home that the bad build serves (a plain process): `lastdb app status --check`
              is red and names the app, a schema, a key and the refusal
           2. a home whose service runs base, with the sample app installed: the status is current
           3. `lastdb upgrade --pair bad`: exit 3, step `apps`, the reason names the app and the
              key, base runs again, the version is rejected, `--status` shows it
           4. `lastdb upgrade --pair good`: exit 0, the good build runs, the app is current
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from node_updater_host import (Fail, Host, call, read_record, require, running_build,  # noqa: E402
                               say, seed_and_write)
from upgrade_format_proof import prove_format_guard  # noqa: E402
from upgrade_cross_format import accepted_format  # noqa: E402
from node_updater_proof import prove_refusal, sha256, step_install  # noqa: E402
from upgrade_proof_sample_app import install_command, publish_sample_app  # noqa: E402

# The stable release current when the strict contract landed (the alpha install's channel).
# Its upgrader waits on owner.sock only (the one socket a strict-contract daemon serves).
# Keep the writer fixed after it ages out.
HOME_WRITER = "0.23.104"
HOME_WRITER_SHA256 = "2a627f4a569b64f123de45681277455a9fdf989e0618ab5787ef5457d7de744b"
APP = "upgrade-proof-app"
APP_VERSION = "0.1.0"
# The listing must name a public GitHub source. Nothing reads this address: a git rule of the
# run sends it to the checkout that `publish_sample_app` commits.
ORIGIN = f"https://github.com/lastdb-ci/{APP}.git"
APP_SCHEMA = "Item"
APP_KEY = "tag"
READ_SOURCE = Path("lastdb_node/src/exec/app_api/read.rs")
ANCHOR = "    let owner_dir = file_dir(host, &shared)?;\n"
REFUSAL = "alternate key is not declared"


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
    refusal = f'    if shared.via.is_some() {{\n        return Err(bad("{REFUSAL}"));\n    }}\n'
    READ_SOURCE.write_text(text.replace(ANCHOR, refusal + ANCHOR))
    say(f"{READ_SOURCE}: every read through an alternate key is now refused")


def version_of(host, folder):
    done = host.manager(str(folder / "lastdbd"), "--version")
    require(done.returncode == 0, f"{folder}/lastdbd --version failed")
    return done.stdout.split()[-1]


def app_state(host, base):
    done = host.lastdb(base, "app", "status", APP, "--check", "--json")
    rows = json.loads(done.stdout)["items"]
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


def reserve_app_links(host, folder, index):
    """Reserve commands from the real native consent plan before app activation."""
    done = host.lastdb(folder, *install_command(APP, index), timeout=600)
    require(done.returncode != 0, "the sample app install did not stop for consent")
    pending = json.loads(done.stdout)
    require(pending.get("state") == "needs_install_consent",
            f"the sample app install did not stop for consent: {done.stdout[:300]}")
    plan = pending.get("plan", {})
    changes, selected = plan.get("changes"), plan.get("selected")
    require(isinstance(changes, list) and len(changes) == 1 and isinstance(changes[0], dict)
            and isinstance(selected, list) and len(selected) == 1 and isinstance(selected[0], dict),
            "the native install plan is not a single sample app installation")
    change, entry = changes[0], selected[0].get("listing", {})
    source, revision = entry.get("source"), entry.get("sha")
    require(entry.get("app_id") == APP and source == ORIGIN
            and isinstance(revision, str) and re.fullmatch(r"[0-9a-f]{40}", revision)
            and isinstance(entry.get("app_version"), str) and entry["app_version"]
            and change.get("app") == APP and change.get("sha") == revision
            and change.get("to") == entry["app_version"] and change.get("from") is None
            and change.get("listing") == entry,
            "the install plan does not name the signed sample app listing")
    require(entry.get("dependencies", {}) == {}, "the sample app listing names a dependency")
    links = change.get("install", {}).get("links")
    require(isinstance(links, list) and links and all(isinstance(link, dict)
            and isinstance(link.get("command"), str) for link in links), "the sample app command links are malformed")
    require("plan_hash" not in plan and "accept_dependency_plan" not in pending,
            "the native install plan still carries a dependency-plan approval hash")
    host.reserve_links([link["command"] for link in links])
    return entry, links


def install_app(host, folder):
    """The sample app from the signed local registry. Returns the count of fields its manifest marks as keys."""
    index = publish_sample_app(host, folder, APP, APP_VERSION, ORIGIN, APP_SCHEMA, APP_KEY)
    entry, links = reserve_app_links(host, folder, index)
    # --accept-install is the only consent; no dependency plan is approved.
    done = host.lastdb(folder, *install_command(APP, index, "--accept-install"), timeout=600)
    require(done.returncode == 0, f"lastdb app install {APP} exited {done.returncode}")
    current = host.apps / APP / "current"
    require(current.resolve(strict=True).name.startswith(entry["sha"] + "-"),
            "the installed sample app source differs from its plan")
    receipt = json.loads((current / "lastdb-app-install.json").read_text())
    require(receipt.get("version") == 1 and receipt.get("trust") == "pinned" and receipt.get("trust_key"),
            f"the install receipt records trust {receipt.get('trust')!r}, not a pinned registry key")
    manifest = json.loads((current / "source/lastdb-app.json").read_text())
    require(manifest.get("app_id") == APP and manifest.get("version") == entry["app_version"]
            and manifest.get("source") == entry["source"] and manifest.get("install", {}).get("links") == links,
            "the installed sample app source or command links differ from the reserved plan")
    # The fields `lastdb upgrade` reads through: each one that the manifest marks as an
    # alternate key or as sorted.
    marks = [field.get("key") or {} for schema in manifest["schemas"] for field in schema["fields"].values()]
    keys = sum(1 for mark in marks if mark.get("alternate_key") not in (None, False) or mark.get("sorted"))
    require(keys > 0, f"the {APP} manifest marks no field as an alternate key")
    return keys


def healthy(host):
    try:
        reply = call(host.sock, "/health")
        return reply.get("status") == "ok"
    except (Fail, OSError, ValueError):
        return False


def step_red(bad, results):
    """The refusing build as a plain process on its own home: no service, so no second job of one label."""
    say("1. lastdb app status --check on a build that refuses the app's reads")
    host = new_host()
    daemon = None
    try:
        host.make_launcher(bad / "lastdb")
        environment = {**host.env, "LASTDB_ISOLATED_COPY": "1", "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1",
                       "RUST_MIN_STACK": "16777216"}
        with (host.root / "daemon.log").open("w") as log:
            daemon = host.track_process(subprocess.Popen(
                [str(bad / "lastdbd"), "--data-dir", str(host.home), "--socket-path", str(host.sock)],
                env=environment, stdin=subprocess.DEVNULL, stdout=log, stderr=log))
            deadline = time.monotonic() + 90
            while not healthy(host):
                require(daemon.poll() is None and time.monotonic() < deadline, "the refusing build did not start")
                time.sleep(0.5)
            keys = install_app(host, bad)
            state = app_state(host, bad)
            problem = str(state.get("probe"))
            require(state["state"] == "red" and f"{APP}/{APP_SCHEMA} through {APP_KEY}" in problem
                    and REFUSAL in problem,
                    f"on the refusing build the status is {state['state']}: {problem}")
    except BaseException:
        try:
            print("\n".join((host.root / "daemon.log").read_text(errors="replace").splitlines()[-30:]))
        except OSError:
            pass
        raise
    finally:
        original = sys.exception()
        try:
            if daemon is not None and daemon.poll() is None:
                daemon.terminate()
                daemon.wait(60)
        except Exception as error:
            failure = Fail(f"owned plain daemon stop failed: {type(error).__name__}")
            if original is not None:
                raise BaseExceptionGroup("Updater operation and daemon stop failed", [original, failure]) from None
            raise failure from None
        finally:
            host.cleanup()
    results.append(f"1 status --check on the refusing build: red ({keys} alternate keys declared): ok")
    results.append(f"  {problem[:400]}")


def step_current(host, base, results):
    say("2. install the build under test as a service and the sample app; lastdb app status --check is current")
    done = host.lastdb(base, "setup", "--non-interactive", "--json")
    first = json.loads(done.stdout)
    require(done.returncode == 0 and first["ready"] and first["database"]["action"] == "installed",
            "setup did not install the service")
    require(first["database"]["build"].split()[0] == version_of(host, base), "setup reported a different daemon")
    host.set_soak(5)
    note = f"proof-{os.urandom(6).hex()}"
    seed_and_write(host.sock, note)
    again = host.lastdb(base, "setup", "--non-interactive", "--json")
    require(again.returncode == 0 and json.loads(again.stdout)["database"]["action"] == "reused",
            "setup did not reuse the service")
    require(read_record(host.sock)["note"] == note, "setup changed the stored record")
    keys = install_app(host, base)
    wait_current(host, base)
    results.append(f"2 service on the build under test, {APP} with {keys} alternate keys, status --check current: ok")
    return note


def step_bad(host, base, bad, note, results):
    version, good_link = version_of(host, bad), host.link("current")
    say(f"3. lastdb upgrade --pair to a build that refuses the app's reads ({version})")
    started = time.monotonic()
    done = host.lastdb(base, "upgrade", "--pair", str(bad), "--json")
    require(done.returncode == 3, f"upgrade --pair exited {done.returncode}, not 3 (rolled back)")
    last = host.history()[-1]
    require(last["result"] == "rolled-back" and last["step"] == "apps" and last["to"] == version,
            f"history says {last!r}")
    require(f"{APP}/{APP_SCHEMA} through {APP_KEY}" in last["detail"] and REFUSAL in last["detail"],
            f"the reason does not name the app, the key and the refusal: {last['detail']}")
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


def new_host(*, default_home=False):
    """A fresh home with its own apps root, so `lastdb upgrade` finds the apps of this home."""
    host = Host(default_home=default_home)
    host.apps = host.root / "apps"
    host.env["LASTDB_APPS_ROOT"] = str(host.apps)
    return host


def step_published_home(candidate, results):
    """A build that claims the published format must read a home made by that release."""
    url = (f"https://github.com/EdgeVector/homebrew-lastdb/releases/download/v{HOME_WRITER}/"
           "lastdb-aarch64-apple-darwin.tar.gz")
    say(f"0. prove compatibility with the home written by {HOME_WRITER}")
    with tempfile.TemporaryDirectory() as tmp:
        writer = Path(tmp)
        archive = writer / "release.tar.gz"
        subprocess.run(["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "3",
                        "--output", str(archive), url], check=True, timeout=180)
        require(sha256(archive) == HOME_WRITER_SHA256, f"{HOME_WRITER} archive checksum mismatch")
        with tarfile.open(archive) as bundle:
            bundle.extractall(writer, filter="data")
        published = accepted_format(writer / "lastdbd")
        proposed = accepted_format(candidate / "lastdbd")
        base = {"version": HOME_WRITER}
        host = new_host()
        try:
            version = version_of(host, candidate)
            old = re.match(rb"format=([1-9][0-9]*)\n", published)
            new = re.match(rb"format=([1-9][0-9]*)\n(?:min_reader=[1-9][0-9]*\n)?", proposed)
            require(old is not None and new is not None,
                    f"accepted-home-format unreadable: published={published!r} proposed={proposed!r}")
            old_n, new_n = int(old[1]), int(new[1])
            if new_n != old_n:
                require(new_n > old_n, "a changed home format must be a higher number")
                # A stable of home format 32 or older compares the marker byte for byte and
                # refuses; from format 33 a newer build opens the home when its minimum reader
                # is at most the home's writer, so the upgrade below runs.
                if old_n < 33:
                    prove_refusal(host, base, writer, {"version": version}, candidate, results)
                    return
            host.prepare()
            note = step_install(host, base, writer, False, "stable", results)
            done = host.lastdb(writer, "upgrade", "--pair", str(candidate), "--json")
            require(done.returncode == 0,
                    f"{version} claims a home format that opens the {HOME_WRITER} home but upgrade failed")
            host.locate_socket(candidate)
            require(running_build(host.sock) == version, "the candidate did not take over the published home")
            require(read_record(host.sock)["note"] == note,
                    f"{version} could not read the record written by {HOME_WRITER}")
            results.append(f"{version} opened the {HOME_WRITER} home and read its encrypted record: ok")
        except BaseException:
            host.diagnostics()
            raise
        finally:
            host.cleanup()


def cmd_run(args):
    require(os.environ.get("GITHUB_ACTIONS") == "true", "run this product exercise in CI")
    results = []
    try:
        step_published_home(args.base, results)
        step_red(args.bad, results)
    except BaseException:
        summary("### Upgrade and installed apps: FAILED\n\n" + "\n".join(f"- {r}" for r in results))
        raise
    host = new_host(default_home=True)
    try:
        host.prepare()
        note = step_current(host, args.base, results)
        stock = host.root / ".agents/skills/lastdb-data/SKILL.md"
        edited = host.root / ".claude/skills/lastdb-data/SKILL.md"
        missing = host.root / ".agents/skills/lastdb-dev/SKILL.md"
        legacy = host.root / ".claude/skills/lastdb-dev/SKILL.md"
        original = stock.read_bytes()
        local = edited.read_bytes().replace(b"\n# ", b"\nLocal instructions\n\n# ", 1)
        require(local != original, "could not edit the installed skill")
        edited.write_bytes(local)
        legacy.write_bytes(legacy.read_bytes().rsplit(b"\n<!-- LastDB ", 1)[0])
        missing.unlink()
        if args.next_format is not None:
            prove_format_guard(host, args.base, args.good, args.next_format, note, results)
        step_bad(host, args.base, args.bad, note, results)
        require(stock.read_bytes() == original and edited.read_bytes() == local and not missing.exists(),
                "a refused upgrade changed agent skills")
        step_good(host, args.base, args.good, note, results)
        version = version_of(host, args.good).encode()
        require(all(version in path.read_bytes() for path in (stock, legacy, missing)) and edited.read_bytes() == local,
                "skill refresh or local edit preservation failed")
        results.append("The CLI refreshed stock and legacy skills, restored a missing one and kept the edited copy.")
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
    run.add_argument("--next-format", type=Path, default=None)
    run.set_defaults(run=cmd_run)
    args = parser.parse_args()
    try:
        args.run(args)
    except Fail as error:
        print(f"upgrade_apps_proof: FAILED: {error}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
