#!/usr/bin/env python3
"""`lastdb upgrade` rolls back when an installed app stops working, and keeps a build that serves it.

Three builds of the commit under test, made by the CI job:

  base   the build under test: it is installed as a service and it runs each `lastdb upgrade`
  bad    the same source with one change (`refuse` below): the node refuses every read through
         an alternate key, as the build of the 2026-11-30 incident did
  good   the same source under another version

Each home is a fresh synthetic one under /tmp of a CI runner. The installed app is a sample app
of this repository, written by `publish_sample_app` below: one schema with one field marked as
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
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # noqa: E402
from dev_session_quickstart import encode, sign_entry, write_catalog  # noqa: E402
from node_updater_host import (Fail, Host, call, read_record, require, running_build,  # noqa: E402
                               say, seed_and_write)
from upgrade_format_proof import prove_format_guard  # noqa: E402
from upgrade_cross_format import accepted_format  # noqa: E402
from node_updater_proof import prove_refusal, sha256, step_install  # noqa: E402

# First stable release with the final format-16 layout and sealing (homebrew-lastdb#218).
# Keep the writer fixed even after it ages out of the signed release lists.
HOME_WRITER = "0.23.63"
HOME_WRITER_SHA256 = "3d716cd02ae23785ae318427b7ae44721cfdfd92ff31e4b47a0a40bcc8232132"
APP = "upgrade-proof-app"
APP_VERSION = "0.1.0"
# The listing must name a public GitHub source. Nothing reads this address: a git rule of the
# run sends it to the checkout that `publish_sample_app` commits.
ORIGIN = f"https://github.com/lastdb-ci/{APP}.git"
APP_SCHEMA = "Item"
APP_KEY = "tag"
READ_SOURCE = Path("lastdb_node/src/exec/app_api/read.rs")
ANCHOR = "    let owner_dir = file_dir(host, &item)?;\n"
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


def sample_manifest():
    """One schema with one field marked as an alternate key, a launcher and a probe. No dependency."""
    schema, launcher = f"{APP}/{APP_SCHEMA}", f"bin/{APP}"
    return {
        "app_id": APP,
        "version": APP_VERSION,
        "source": ORIGIN,
        "audience": "public",
        "dependencies": {},
        "access": {"read": [schema], "write": [schema], "extensions": []},
        "schemas": [{
            "name": APP_SCHEMA,
            "purpose_statement": "An item of the sample app that the LastDB upgrade proof installs.",
            "schema_type": "Hash",
            "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
            "fields": {
                "item_id": {"type": "String", "description": "Stable opaque identifier of this item."},
                APP_KEY: {"type": "String", "description": "Label that finds the items that carry it.",
                          "alternate_key": True},
            },
        }],
        "install": {
            "links": [{"source": launcher, "command": APP}],
            "probe": [{"argv": [f"./{launcher}", "--version"], "timeout_s": 10}],
        },
    }


def git(host, directory, *args):
    done = subprocess.run(["git", "-C", str(directory), *args], env=host.env, capture_output=True, text=True,
                          timeout=120, check=False)
    require(done.returncode == 0, f"git {args[0]} exited {done.returncode}: {done.stderr.strip()[-300:]}")
    return done.stdout.strip()


def publish_sample_app(host, folder):
    """Commit the sample app and sign its listing into a local registry folder of this home.

    The listing is the one the build in `folder` makes with `lastdb app publish --dry-run`, so
    its access, API version and build come from the product. A publisher key and a registry key
    made here sign it. `host.env` gives the CLI the public half of the registry key as the DEV
    registry key at run time, so the install checks the signed list against a pinned key and the
    builds under test are not rebuilt with a CI key. Returns the registry folder.
    """
    source = host.root / "source" / APP
    launcher = source / "bin" / APP
    launcher.parent.mkdir(parents=True)
    launcher.write_text(f"#!/bin/sh\necho '{APP} {APP_VERSION}'\n")
    launcher.chmod(0o755)
    (source / "lastdb-app.json").write_text(json.dumps(sample_manifest(), indent=2) + "\n")
    # Git of this home reads one configuration file that the run owns, inside the owned root.
    host.env.update(GIT_CONFIG_GLOBAL=str(host.root / "gitconfig"), GIT_CONFIG_NOSYSTEM="1",
                    GIT_TERMINAL_PROMPT="0")
    git(host, source, "init", "-q")
    git(host, source, "remote", "add", "origin", ORIGIN)
    git(host, source, "add", ".")
    git(host, source, "-c", "user.name=LastDB CI", "-c", "user.email=lastdb-ci@example.invalid",
        "commit", "-qm", f"Release {APP_VERSION}")
    revision = git(host, source, "rev-parse", "HEAD")
    done = host.lastdb(folder, "app", "publish", "--manifest", str(source / "lastdb-app.json"),
                       "--channel", "next", "--dry-run", "--json")
    require(done.returncode == 0, f"lastdb app publish --dry-run exited {done.returncode}")
    report = json.loads(done.stdout)
    listing = report.get("listing", {})
    require(report.get("ok") is True and listing.get("app_id") == APP and listing.get("sha") == revision
            and listing.get("source") == ORIGIN and listing.get("app_version") == APP_VERSION
            and listing.get("dependencies") == {} and listing.get("access", {}).get("read"),
            f"the dry run did not list the sample app at its commit: {done.stdout[:300]}")
    # The dry run needs the public origin. The install reads the same address from this checkout.
    git(host, source, "config", "--global", f"url.{source.as_uri()}.insteadOf", ORIGIN)
    registry, publisher = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    entry = sign_entry(listing, publisher)
    index = host.root / "index"
    write_catalog(index, registry, entry["api_version"], 1, [entry], [entry])
    host.env["LASTDB_DEV_ENVIRONMENTS_JSON"] = json.dumps(
        {"registry_list_key": encode(registry.public_key().public_bytes_raw())})
    return index


def install_command(index, *flags):
    return ("app", "install", APP, "--env", "dev", "--channel", "next", "--index", str(index), *flags, "--json")


def reserve_app_links(host, folder, index):
    """Reserve commands from the real native consent plan before app activation."""
    done = host.lastdb(folder, *install_command(index), timeout=600)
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
    plan_hash = plan.get("plan_hash")
    require(isinstance(plan_hash, str) and re.fullmatch(r"[0-9a-f]{64}", plan_hash),
            "the native install plan has no valid consent hash")
    host.reserve_links([link["command"] for link in links])
    return entry, links, plan_hash


def install_app(host, folder):
    """The sample app from the signed local registry. Returns the count of fields its manifest marks as keys."""
    index = publish_sample_app(host, folder)
    entry, links, plan_hash = reserve_app_links(host, folder, index)
    done = host.lastdb(folder, *install_command(index, "--accept-install", "--accept-dependency-plan", plan_hash),
                       timeout=600)
    require(done.returncode == 0, f"lastdb app install {APP} exited {done.returncode}")
    current = host.apps / APP / "current"
    require(current.resolve(strict=True).name.startswith(entry["sha"] + "-"),
            "the installed sample app source differs from its plan")
    receipt = json.loads((current / "lastdb-app-install.json").read_text())
    require(str(receipt.get("trust", "")).startswith("pinned:"),
            f"the install receipt records trust {receipt.get('trust')!r}, not a pinned registry key")
    manifest = json.loads((current / "source/lastdb-app.json").read_text())
    require(manifest.get("app_id") == APP and manifest.get("version") == entry["app_version"]
            and manifest.get("source") == entry["source"] and manifest.get("install", {}).get("links") == links,
            "the installed sample app source or command links differ from the reserved plan")
    # The fields `lastdb upgrade` reads through: each one that the manifest marks as an
    # alternate key or as sorted.
    keys = sum(1 for schema in manifest["schemas"] for mark in schema["fields"].values()
               if mark.get("alternate_key") not in (None, False) or mark.get("sorted"))
    require(keys > 0, f"the {APP} manifest marks no field as an alternate key")
    return keys


def healthy(host):
    try:
        reply = call(host.sock, "/health")
        return reply.get("status") == "ok" or reply.get("ok") is True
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


def new_host():
    """A fresh home with its own apps root, so `lastdb upgrade` finds the apps of this home."""
    host = Host()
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
            if proposed != published:
                old = re.match(rb"format=(\d+)\n", published)
                new = re.match(rb"format=(\d+)\n", proposed)
                require(old and new and int(new[1]) > int(old[1]),
                        "a changed home marker must raise the home format number")
                prove_refusal(host, base, writer, {"version": version}, candidate, results)
                return
            host.prepare()
            note = step_install(host, base, writer, False, "stable", results)
            done = host.lastdb(writer, "upgrade", "--pair", str(candidate), "--json")
            require(done.returncode == 0,
                    f"{version} claims the same home format as {HOME_WRITER} but upgrade failed")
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
    host = new_host()
    try:
        host.prepare()
        note = step_current(host, args.base, results)
        if args.next_format is not None:
            prove_format_guard(host, args.base, args.next_format, note, results)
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
