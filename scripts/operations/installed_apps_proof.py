#!/usr/bin/env python3
"""The apps people run must work on this build.

Starts the LastDB build under test on a fresh generated home. For every app in
the PROD registry list of a channel (read with `lastdb app list`, the way a
machine reads it), installs the listed version with `lastdb app install`, then
runs the generic manifest check (installed_apps_generic.py) and the app's own
commands (installed_apps_commands.py), then `lastdb app status --check`, and last
the publisher key rule on one installed app (installed_apps_publisher.py).

Any refusal fails the run and names the app, the schema and the key. An app
that cannot be covered is listed with its reason, never skipped silently, and
an app named in installed_apps_covered.json that is not covered fails the run.
installed_apps_report.py holds that rule and the report.

Synthetic data only. The home, the apps root and the OS home are generated and
removed. Environment: APP_PRIVATE_INDEX is the address of a private list
(optional), APP_SOURCE_TOKEN reads private app repositories (optional).
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.node import Node  # noqa: E402
from harness import save_json  # noqa: E402
import installed_apps_commands as commands  # noqa: E402
import installed_apps_generic as generic  # noqa: E402
import installed_apps_publisher as publisher  # noqa: E402
import installed_apps_policy as policy  # noqa: E402
import installed_apps_report as reporting  # noqa: E402
import installed_schema_metadata_capture as metadata_capture  # noqa: E402

RECEIPT = "lastdb-app-install.json"
# Installed with --inactive: the registry runs no probe and no post_install step.
INACTIVE = {
    "remote": "its post_install step installs services on the machine",
    "lastseek": "its probe needs the embedder model files",
}
# Installed before the others: other apps read their schemas.
FIRST = ("brain",)
# A listed app can fetch external dependencies on a cold CI runner.
INSTALL_SECONDS = 600
# What `lastdb app list` answers for a channel that has no list (NO_LIST_PREFIX).
NO_LIST = "the registry has no "
TOKENS = ("GH_TOKEN", "GITHUB_TOKEN", "GH_PAT", "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
          "ACTIONS_RUNTIME_TOKEN", "LASTDB_APP", "APP_PRIVATE_INDEX",
          "APP_REGISTRY_PRIVATE_INDEX_PROD", "APP_SOURCE_TOKEN", "APP_SOURCE_READ_TOKEN")


class Home:
    """The generated OS home, apps root and command environment beside one node."""

    def __init__(self, node, cli, output, *, revision, version_marker):
        self.node, self.cli, self.output = node, cli, output
        self.revision, self.version_marker = revision, version_marker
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
                            "GIT_TERMINAL_PROMPT": "0", "GH_PROMPT_DISABLED": "1",
                            "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1"}
        self._toolchains()

    def _toolchains(self):
        """A prepare step that builds from source finds the runner's Rust under the generated home."""
        real = Path(os.environ.get("HOME", "/nonexistent"))
        for name in (".cargo", ".rustup"):
            if (real / name).is_dir():
                (self.os_home / name).symlink_to(real / name)

    def revoke_source_access(self):
        """Remove git/gh credential files from the generated home before running external apps."""
        for path in (self.os_home / ".gitconfig", self.os_home / ".config" / "gh" / "hosts.yml"):
            path.unlink(missing_ok=True)

    @contextmanager
    def source_access(self):
        """Expose APP_SOURCE_TOKEN to git/gh only while installing listed apps, then revoke it."""
        token = os.environ.get("APP_SOURCE_TOKEN", "").strip()
        if not token:
            yield
            return
        try:
            config = self.os_home / ".gitconfig"
            config.touch(mode=0o600)
            # An empty helper clears the runner's keychain helper, which waits for a person.
            config.write_text(f'[credential]\n\thelper =\n[url "https://x-access-token:{token}@github.com/"]\n'
                              "\tinsteadOf = https://github.com/\n")
            hosts = self.os_home / ".config" / "gh" / "hosts.yml"
            hosts.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            hosts.touch(mode=0o600)
            hosts.write_text(f"github.com:\n    oauth_token: {token}\n    git_protocol: https\n    user: x-access-token\n")
            yield
        finally:
            self.revoke_source_access()

    def lastdb(self, name, arguments, private=False, timeout=120, keep=True, group="app"):
        """One `lastdb app ...` command. Returns (exit code, stdout); stderr goes to a log."""
        if (group == "app" and arguments[:1] in (["install"], ["upgrade"])) or (group == "setup" and "--app" in arguments):
            arguments = [*arguments, *policy.exclusion_arguments()]
        environment = dict(self.environment)
        if private:
            environment["LASTDB_REGISTRY_INDEX"] = self.private
        argv = [str(self.cli), "--data-dir", str(self.node.home), group, *arguments]
        with (self.output / (name + ".log")).open("w") as log:
            # Its own process group: a step that outlives the bound is stopped with its children.
            process = subprocess.Popen(argv, env=environment, stdin=subprocess.DEVNULL, text=True,
                                       stdout=subprocess.PIPE, stderr=log, start_new_session=True)
            try:
                out, _ = process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate()
                log.write(f"\nno result within {timeout} seconds\n")
                return None, ""
            if keep:
                log.write("\n--- stdout\n" + out)
        return process.returncode, out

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
        # The list itself stays out of the log: a private list is not public.
        code, out = home.lastdb(f"list-{source}", ["list", "--env", "prod", "--channel", channel, "--json"],
                                private=source == "private", keep=False)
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
    group = "app" if app in INACTIVE else "setup"
    arguments = (["install", app, "--inactive", "--accept-install"] if app in INACTIVE
                 else ["--app", app, "--non-interactive"])
    arguments += ["--env", "prod", "--channel", channel, "--json"]
    started = time.monotonic()
    name = f"{app}-install"
    current_args = list(arguments)
    code, out = None, ""
    for attempt in range(4):
        step_name = name if attempt == 0 else f"{name}-retry-{attempt}"
        code, out = home.lastdb(step_name, current_args, private=source == "private",
                                timeout=INSTALL_SECONDS, group=group)
        name = step_name
        if code == 0:
            break
        # Managed installs remove their staging tree on failure, so a cold runner can retry a timed-out Bun fetch cleanly.
        if "install step bun exceeded" in home.tail(step_name):
            continue
        try:
            pending = json.loads(out)
        except ValueError:
            break
        app_state = pending.get("app") if group == "setup" else pending
        plan = (app_state or {}).get("accept_dependency_plan")
        state = (app_state or {}).get("state")
        if isinstance(plan, str) and len(plan) == 64:
            current_args = [*arguments, "--accept-dependency-plan", plan]
            continue
        if state == "dependency_plan_changed":
            current_args = list(arguments)
            continue
        break
    seconds = round(time.monotonic() - started, 1)
    current = home.apps / app / "current"
    if code != 0 or not (current / RECEIPT).is_file():
        return seconds, f"lastdb {group} exited {code}: {home.tail(name)}"
    if group == "setup":
        result = json.loads(out)
        receipt = json.loads((current / RECEIPT).read_text())
        if result.get("ready") is not True or result["app"]["revision"] != receipt["sha"] or result["app"]["id"] != app:
            return seconds, f"setup did not verify the installed revision of {app}"
    return seconds, None


def exercise(home, app, row):
    """The app's own commands, then the generic manifest check, for one installed app."""
    current = home.apps / app / "current"
    receipt = json.loads((current / RECEIPT).read_text())
    manifest = json.loads((current / "source" / "lastdb-app.json").read_text())
    row.update(sha=receipt["sha"], version=receipt["version"])
    problem = policy.manifest_problem(app, manifest, receipt["listing"])
    if problem:
        row["failures"].append(["dependency declaration", problem])
    # Commands first: an app may write records or declare schemas in its own setup.
    done, failures = commands.run_app(app, home.links, home.node.home, home.environment, home.output)
    row["commands"] = done
    for failure in failures:
        row["failures"].append([f"`{failure['command']}`", home.scrub(failure["error"])])
    found = generic.check_app(home.node.socket, app, manifest, receipt["listing"].get("access"),
                              home.node.root / "tmp" / f"{app}-file.txt")
    row["generic"] = {name: found[name] for name in ("schemas", "alternate_keys", "checks", "skipped")}
    for failure in found["failures"]:
        row["failures"].append([f"{failure['schema']} {failure['check']}", failure["error"]])
    if app == "brain":
        try:
            if owner_payload(home.node, "/api/version")["api_version"] >= 53:
                exercise_brain_binding(home)
        except (RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
            row["failures"].append(["brain on a named database", home.scrub(str(error))[:600]])
    if app in ("brain", "lastsecrets"):
        try:
            metadata_capture.capture(home, app)
        except (RuntimeError, ValueError, KeyError, OSError) as error:
            row["failures"].append(["schema metadata capture", home.scrub(str(error))[:600]])
    row["covered"] = bool(found["checks"] or done) or not manifest.get("schemas")


def owner_payload(node, path, body=None):
    """The debug runner returns a payload with timing. Release nodes return the payload."""
    response = node.call(path, body)
    return response[0] if isinstance(response, tuple) else response


def exercise_brain_binding(home):
    """Use one installed Brain on personal and on a second database."""
    database = owner_payload(home.node, "/api/databases", {"name": "brain-launch-proof"})["database"]["id"]
    env = dict(home.environment)
    env.pop("BRAIN_CONFIG", None)
    env["LASTSEEK_BIN"] = str(home.node.root / "tmp" / "absent-lastseek")
    cli = [str(home.cli), "--data-dir", str(home.node.home)]
    prepared = subprocess.run(
        [*cli, "--db", database, "app", "prepare", "brain", "--command", "brain"],
        env=env, text=True, capture_output=True, timeout=60,
    )
    if prepared.returncode:
        raise RuntimeError(f"lastdb app prepare failed: {prepared.stderr.strip()}")

    def brain(scope, *args, body=None):
        selector = ["--db", scope] if scope else []
        argv = [*cli, *selector, "app", "run", "brain", "brain", *args]
        result = subprocess.run(argv, input=body or "", env=env, text=True, capture_output=True, timeout=30)
        if result.returncode:
            raise RuntimeError(f"brain {args[0]} exited {result.returncode}: {result.stderr.strip()}")
        return result.stdout

    slug = "launcher-database-proof"
    for scope, value in [(None, "personal proof"), (database, "named database proof")]:
        brain(scope, "init")
        brain(scope, "put", slug, body=f"---\ntype: concept\ntitle: Launcher proof\n---\n{value}\n")
    personal = json.loads(brain(None, "get", slug, "--type", "concept", "--json"))["body"]
    shared = json.loads(brain(database, "get", slug, "--type", "concept", "--json"))["body"]
    if (personal, shared) != ("personal proof", "named database proof"):
        raise RuntimeError("the same Brain slug was not isolated by the launcher")
    print("Brain: the installed app kept the same slug separate across two database launches", flush=True)
    metadata_capture.capture(home, "brain", database=database)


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
            row["failures"].append(["lastdb app status --check", home.scrub(str(problem))[:600]])
    return []


def run(home, channel, baseline):
    started = time.monotonic()
    found, problems = listed(home, channel)
    found, excluded, policy_problems = policy.select(found)
    problems += policy_problems
    rows = {app: {"list": source, "failures": []} for app, (source, _) in found.items()}

    def one(app):
        rows[app]["install_seconds"], rows[app]["install_error"] = install(home, app, found[app][0], channel)
        print(f"{app}: install took {rows[app]['install_seconds']}s: {rows[app]['install_error'] or 'ok'}", flush=True)

    fork_skip = reporting.is_fork_pr_without_private_index()
    if fork_skip:
        print(reporting.FORK_PRIVATE_SKIP_NOTE, flush=True)
    print(f"{len(found)} active listed apps: {', '.join(sorted(found))}", flush=True)
    for app, entry in sorted(excluded.items()):
        print(f"{app}: excluded before installation: {entry['reason']}", flush=True)

    order = [app for app in FIRST if app in found]
    if policy_problems:
        for row in rows.values():
            row["install_error"] = "not attempted: fleet dependency declarations failed validation"
    else:
        with home.source_access():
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
    if not policy_problems:
        problems += probes(home, rows)
        problems += publisher.check(home, rows, channel, INACTIVE, INSTALL_SECONDS)
    missing = reporting.coverage(rows, home.private, baseline)
    seconds = time.monotonic() - started
    failures = reporting.report(rows, problems, missing, baseline, channel, seconds, INACTIVE, excluded)
    notes = [reporting.FORK_PRIVATE_SKIP_NOTE] if fork_skip else []
    save_json(home.output / "installed-apps.json", {
        "schema": "lastdb.installed.apps.proof.v1", "channel": channel, "seconds": round(seconds, 1),
        "apps": rows, "excluded": excluded, "not_covered": missing, "notes": notes,
        "failures": failures, "passed": not failures})
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for flag in ("--daemon", "--cli", "--output"):
        parser.add_argument(flag, type=Path, required=True)
    parser.add_argument("--revision", required=True, help="the build under test reports bench-<revision>")
    parser.add_argument("--version", help="the exact version a published build reports")
    parser.add_argument("--channel", default="next")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("run this product exercise in CI")
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True)
    baseline = reporting.load_baseline(args.channel)
    node = Node(args.daemon.resolve(strict=True), args.revision, output, temporary_directory="/tmp",
                environment={"EXEMEM_API_URL": "http://127.0.0.1:9", "ENVIRONMENT": "dev", "EXEMEM_ENV": "dev"})
    if args.version:
        node.version_marker = args.version
    # `lastdb app` finds the node at <home>/folddb.sock, and the app socket beside it.
    node.socket = node.home / "folddb.sock"
    home = Home(node, args.cli.resolve(strict=True), output,
                revision=args.revision, version_marker=node.version_marker)
    try:
        node.start()
        failures = run(home, args.channel, baseline)
    finally:
        home.revoke_source_access()
        home.scrub_output()
        node.close()
    if failures:
        raise SystemExit(f"{len(failures)} failures: the apps people run do not all work on this build")
    print("Installed apps proof passed", flush=True)


if __name__ == "__main__":
    main()
