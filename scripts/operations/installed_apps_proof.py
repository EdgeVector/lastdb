#!/usr/bin/env python3
"""The apps people run must work on this build.

Starts the LastDB build under test on a fresh generated home. For every app in
the PROD registry list of a channel (read with `lastdb app list`, the way a
machine reads it), installs the listed version with `lastdb app install`, then
runs the generic manifest check (installed_apps_generic.py) and the app's own
commands (installed_apps_commands.py), and last `lastdb app status --check`.

Any refusal fails the run and names the app, the schema and the key. An app
that cannot be covered is listed with its reason, never skipped silently, and
an app named in installed_apps_covered.json that is not covered fails the run.

Synthetic data only. The home, the apps root and the OS home are generated and
removed. Environment: APP_PRIVATE_INDEX is the address of a private list
(optional), APP_SOURCE_TOKEN reads private app repositories (optional).
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.node import Node  # noqa: E402
from harness import append_step_summary, save_json  # noqa: E402
import installed_apps_commands as commands  # noqa: E402
import installed_apps_generic as generic  # noqa: E402

BASELINE = Path(__file__).with_name("installed_apps_covered.json")
RECEIPT = "lastdb-app-install.json"
# Installed with --inactive: the registry runs no probe and no post_install step.
INACTIVE = {
    "routines": "its post_install step installs services on the machine",
    "remote": "its post_install step installs services on the machine",
    "lastseek": "its probe needs the embedder model files",
}
# Installed before the others: other apps read their schemas.
FIRST = ("brain",)
INSTALL_SECONDS = 420
# What `lastdb app list` answers for a channel that has no list (NO_LIST_PREFIX).
NO_LIST = "the registry has no "
TOKENS = ("GH_TOKEN", "GITHUB_TOKEN", "ACTIONS_ID_TOKEN_REQUEST_TOKEN", "ACTIONS_RUNTIME_TOKEN",
          "LASTDB_APP", "APP_PRIVATE_INDEX", "APP_SOURCE_TOKEN")


class Home:
    """The generated OS home, apps root and command environment beside one node."""

    def __init__(self, node, cli, output):
        self.node, self.cli, self.output = node, cli, output
        self.os_home, self.apps = node.root / "os-home", node.root / "apps"
        self.links = self.os_home / ".local" / "bin"
        self.links.mkdir(parents=True, mode=0o700)
        self.apps.mkdir(mode=0o700)
        (node.root / "tmp").mkdir(mode=0o700, exist_ok=True)
        # A command link of a restricted app points at ~/.local/bin/lastdb, the launcher.
        (self.links / "lastdb").symlink_to(cli)
        self.private = os.environ.get("APP_PRIVATE_INDEX", "").strip()
        self.secrets = [value for value in (self.private, os.environ.get("APP_SOURCE_TOKEN", "").strip()) if value]
        base = {name: value for name, value in os.environ.items()
                if name not in TOKENS and not name.startswith(("LASTDB", "FOLD"))}
        path = os.pathsep.join((str(self.links), str(cli.parent), base.get("PATH", "/usr/bin:/bin")))
        self.environment = {**base, "PATH": path, "HOME": str(self.os_home),
                            "LASTDB_HOME": str(node.home), "LASTDB_APPS_ROOT": str(self.apps),
                            "TMPDIR": str(node.root / "tmp"), "ENVIRONMENT": "dev", "EXEMEM_ENV": "dev",
                            "EXEMEM_API_URL": "http://127.0.0.1:9", "LASTDB_ISOLATED_COPY": "1",
                            "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1"}
        self._toolchains()
        self._source_access()

    def _toolchains(self):
        """A prepare step that builds from source finds the runner's Rust under the generated home."""
        real = Path(os.environ.get("HOME", "/nonexistent"))
        for name in (".cargo", ".rustup"):
            if (real / name).is_dir():
                (self.os_home / name).symlink_to(real / name)

    def _source_access(self):
        """Install steps run with a cleared environment, so git and gh read the token from files."""
        token = os.environ.get("APP_SOURCE_TOKEN", "").strip()
        if not token:
            return
        config = self.os_home / ".gitconfig"
        config.touch(mode=0o600)
        config.write_text(f'[url "https://x-access-token:{token}@github.com/"]\n\tinsteadOf = https://github.com/\n')
        hosts = self.os_home / ".config" / "gh" / "hosts.yml"
        hosts.parent.mkdir(parents=True, mode=0o700)
        hosts.touch(mode=0o600)
        hosts.write_text(f"github.com:\n    oauth_token: {token}\n    git_protocol: https\n    user: x-access-token\n")

    def lastdb(self, name, arguments, private=False, timeout=120):
        """One `lastdb app ...` command. Returns (exit code, stdout); stderr goes to a log."""
        environment = dict(self.environment)
        if private:
            environment["LASTDB_REGISTRY_INDEX"] = self.private
        argv = [str(self.cli), "--data-dir", str(self.node.home), "app", *arguments]
        with (self.output / (name + ".log")).open("w") as log:
            try:
                result = subprocess.run(argv, env=environment, stdin=subprocess.DEVNULL, text=True,
                                        stdout=subprocess.PIPE, stderr=log, timeout=timeout)
            except subprocess.TimeoutExpired:
                log.write(f"\nno result within {timeout} seconds\n")
                return None, ""
            log.write("\n--- stdout\n" + result.stdout)
        return result.returncode, result.stdout

    def tail(self, name, lines=6):
        text = (self.output / (name + ".log")).read_text(errors="replace").split("\n--- stdout")[0]
        return self.scrub(" | ".join(text.strip().splitlines()[-lines:]))[:900]

    def scrub(self, text):
        for value in self.secrets:
            text = text.replace(value, "[removed]")
        return text

    def scrub_output(self):
        """No log or result keeps the private list address or the source token."""
        for path in self.output.iterdir():
            if path.is_file():
                text = path.read_text(errors="replace")
                if any(value in text for value in self.secrets):
                    path.write_text(self.scrub(text))


def listed(home, channel):
    """Every app in the PROD lists of one channel: {app: (source, entry)}. The public list wins."""
    found, problems = {}, []
    for source in ("public", "private"):
        if source == "private" and not home.private:
            continue
        code, out = home.lastdb(f"list-{source}", ["list", "--env", "prod", "--channel", channel, "--json"],
                                private=source == "private")
        if code != 0:
            # A channel with no list has no apps. The baseline still names the apps it expects.
            if NO_LIST not in home.tail("list-" + source):
                problems.append(f"the {source} {channel} list could not be read: {home.tail('list-' + source)}")
            continue
        for entry in json.loads(out)["apps"]:
            if entry.get("status", "listed") == "listed":
                found.setdefault(entry["app_id"], (source, entry))
    return found, problems


def install(home, app, source, channel):
    """Install one listed app exactly as a machine does. Returns (seconds, error or None)."""
    arguments = ["install", app, "--env", "prod", "--channel", channel, "--accept-install", "--json"]
    if app in INACTIVE:
        arguments.append("--inactive")
    started = time.monotonic()
    code, _ = home.lastdb(f"{app}-install", arguments, private=source == "private", timeout=INSTALL_SECONDS)
    seconds = round(time.monotonic() - started, 1)
    current = home.apps / app / "current"
    if code != 0 or not (current / RECEIPT).is_file():
        return seconds, f"lastdb app install exited {code}: {home.tail(app + '-install')}"
    return seconds, None


def exercise(home, app, row):
    """The generic manifest check and the app's own commands for one installed app."""
    current = home.apps / app / "current"
    receipt = json.loads((current / RECEIPT).read_text())
    manifest = json.loads((current / "source" / "lastdb-app.json").read_text())
    row.update(sha=receipt["sha"], version=receipt["version"])
    found = generic.check_app(home.node.socket, app, manifest, receipt["listing"].get("access"),
                              home.node.root / "tmp" / f"{app}-file.txt")
    row["generic"] = {name: found[name] for name in ("schemas", "alternate_keys", "checks", "skipped")}
    for failure in found["failures"]:
        row["failures"].append(f"{failure['schema']} {failure['check']}: {failure['error']}")
    done, failures = commands.run_app(app, home.links, home.node.home, home.environment, home.output)
    row["commands"] = done
    for failure in failures:
        row["failures"].append(f"`{failure['command']}`: {home.scrub(failure['error'])}")
    row["covered"] = bool(found["checks"] or done) or not manifest.get("schemas")


def probes(home, rows):
    """`lastdb app status --check`: each active app's own probe on this build."""
    code, out = home.lastdb("status-check", ["status", "--check", "--json"], timeout=300)
    try:
        states = json.loads(out)
    except ValueError:
        return [f"lastdb app status --check exited {code} and printed no report: {home.tail('status-check')}"]
    for state in states:
        row = rows.get(state.get("app"))
        if row is None:
            continue
        row["status"] = state.get("state")
        problem = state.get("probe") or state.get("error")
        if problem:
            row["failures"].append(f"lastdb app status --check: {home.scrub(str(problem))[:600]}")
    return []


def coverage(rows, home, baseline):
    """Apps the baseline names that this run did not cover, each with its reason."""
    missing = {}
    for app, source in sorted(baseline.items()):
        row = rows.get(app)
        if row is not None and row.get("covered"):
            continue
        if row is not None:
            missing[app] = row.get("install_error") or "it was installed and no check ran"
        elif source == "private" and not home.private:
            missing[app] = "it is on a private list and this run has no private list address (APP_PRIVATE_INDEX)"
        else:
            missing[app] = f"it is no longer in the PROD {source} list"
    return missing


def report(rows, problems, missing, baseline, channel, seconds):
    lines = [f"## Installed apps on this build (PROD `{channel}` lists)", "",
             "| App | List | Version | Install | Schemas | Alternate keys read | Commands | Result |",
             "|---|---|---|---|---|---|---|---|"]
    for app, row in sorted(rows.items()):
        made = row.get("generic", {})
        mode = "not installed" if row.get("install_error") else "inactive" if app in INACTIVE else "active"
        result = "FAIL" if row["failures"] or row.get("install_error") else "pass"
        lines.append(f"| {app} | {row['list']} | {row.get('version', '-')} `{row.get('sha', '')[:9]}` | "
                     f"{mode}, {row['install_seconds']}s | {made.get('schemas', 0)} | "
                     f"{made.get('alternate_keys', 0)} | {len(row.get('commands', []))} | {result} |")
    failures = [f"{app}: {text}" for app, row in sorted(rows.items())
                for text in ([row["install_error"]] if row.get("install_error") else []) + row["failures"]]
    failures += problems + [f"{app}: covered before, not covered now: {why}" for app, why in missing.items()]
    lines += ["", f"{len(rows)} apps, {seconds:.0f} seconds."]
    notes = [f"- {app}: installed inactive, so the registry ran no probe and no post_install step: {why}."
             for app, why in sorted(INACTIVE.items()) if app in rows]
    notes += [f"- {app}: new in the list and not in the baseline. Add it to `{BASELINE.name}`."
              for app, row in sorted(rows.items()) if app not in baseline and row.get("covered")]
    if notes:
        lines += ["", "### Notes", *notes]
    if failures:
        lines += ["", "### Failures", *(f"- {text}" for text in failures)]
    append_step_summary("\n".join(lines) + "\n")
    for text in failures:
        print("FAIL " + text, flush=True)
    return failures


def run(home, channel, baseline):
    started = time.monotonic()
    found, problems = listed(home, channel)
    rows = {app: {"list": source, "failures": []} for app, (source, _) in found.items()}

    def one(app):
        rows[app]["install_seconds"], rows[app]["install_error"] = install(home, app, found[app][0], channel)

    order = [app for app in FIRST if app in found]
    for app in order:
        one(app)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(one, [app for app in sorted(found) if app not in order]))
    for app, row in sorted(rows.items()):
        if not row["install_error"]:
            exercise(home, app, row)
            print(f"{app}: {row['generic']['checks']} generic checks over {row['generic']['schemas']} schemas, "
                  f"{row['generic']['alternate_keys']} alternate keys, {len(row['commands'])} commands, "
                  f"{len(row['failures'])} failures", flush=True)
    problems += probes(home, rows)
    missing = coverage(rows, home, baseline)
    seconds = time.monotonic() - started
    failures = report(rows, problems, missing, baseline, channel, seconds)
    save_json(home.output / "installed-apps.json", {
        "schema": "lastdb.installed.apps.proof.v1", "channel": channel, "seconds": round(seconds, 1),
        "apps": rows, "not_covered": missing, "failures": failures, "passed": not failures})
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for flag in ("--daemon", "--cli", "--output"):
        parser.add_argument(flag, type=Path, required=True)
    parser.add_argument("--revision", required=True, help="the build under test reports bench-<revision>")
    parser.add_argument("--version", help="the exact version a published build reports")
    parser.add_argument("--channel", default="next")
    parser.add_argument("--baseline", type=Path, default=BASELINE)
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("run this product exercise in CI")
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True)
    baseline = json.loads(args.baseline.read_text())["covered"]
    node = Node(args.daemon.resolve(strict=True), args.revision, output, temporary_directory="/tmp",
                environment={"EXEMEM_API_URL": "http://127.0.0.1:9", "ENVIRONMENT": "dev", "EXEMEM_ENV": "dev"})
    if args.version:
        node.version_marker = args.version
    # `lastdb app` finds the node at <home>/data/folddb.sock, and the app socket beside it.
    node.socket = node.home / "data" / "folddb.sock"
    home = Home(node, args.cli.resolve(strict=True), output)
    try:
        node.start()
        failures = run(home, args.channel, baseline)
    finally:
        home.scrub_output()
        node.close()
    if failures:
        raise SystemExit(f"{len(failures)} failures: the apps people run do not all work on this build")
    print("Installed apps proof passed", flush=True)


if __name__ == "__main__":
    main()
