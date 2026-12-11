#!/usr/bin/env python3
"""A second home must not take over the LaunchAgents of the first, on one macOS runner user.

Runs the CI-built `lastdb setup` for real, with synthetic homes and the real launchd:

  1. Home A (the default home, `$HOME/.lastdb`) is set up: it holds the plain labels
     com.edgevector.lastdbd and com.edgevector.lastdb-app-registry.
  2. Home B (`--data-dir`, same user) is set up: it gets suffixed labels, and every job of A
     still points at A (same plist bytes, same loaded path, same daemon process).
     The shared `lastdb` command link still points at A.
  3. Another HOME with its own default home, set up as C, asks for the plain labels that A holds:
     setup refuses, names the job, and A is unchanged; C leaves no plist.
  4. The same setup with --replace-existing-jobs replaces A's job.

Everything lives under one temporary root; the runner is thrown away, but cleanup runs anyway.
"""
import argparse
import json
import os
from pathlib import Path
import plistlib
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from launchd_labels import DAEMON, REGISTRY, label_for  # noqa: E402
from node_updater_cleanup import DAEMON_ENV, ctl, environment_value, job  # noqa: E402
from node_updater_host import Fail, require, say  # noqa: E402


def ready(done):
    try:
        return bool(json.loads(done.stdout).get("ready"))
    except ValueError:
        return False


class Proof:
    def __init__(self, base):
        require(os.environ.get("GITHUB_ACTIONS") == "true", "run this product exercise in CI")
        require(sys.platform == "darwin", "this proof asks launchd: it runs on macOS")
        self.base = base
        self.root = Path(tempfile.mkdtemp(prefix="lj-", dir="/tmp")).resolve()
        self.homes = {name: self.root / name for name in ("a", "c")}  # the HOME of A and B, and of C
        for home in self.homes.values():
            home.mkdir()
        self.data_b = self.root / "b-data"
        self.labels = set()
        self.baselines = {}

    def env(self, user):
        keep = ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE")
        env = {k: v for k, v in os.environ.items() if k in keep or not k.startswith(("LASTDB", "FOLD"))}
        env.update(HOME=str(self.homes[user]), LASTDB_ENV="dev", RUST_LOG="off", LASTDB_TELEMETRY="off")
        return env

    def setup(self, user, *extra, data_dir=None):
        args = [str(self.base / "lastdb")] + (["--data-dir", str(data_dir)] if data_dir else [])
        done = subprocess.run([*args, "setup", "--non-interactive", "--json", *extra], env=self.env(user),
                              capture_output=True, text=True, timeout=1500, check=False)
        say(f"setup ({user}, {data_dir or 'default home'}, {extra}) -> exit {done.returncode}: {done.stdout.strip()[:400]}")
        return done

    def prepare(self):
        self.baselines = {name: environment_value(name) for name in DAEMON_ENV}
        for name, value in DAEMON_ENV.items():
            require(ctl("setenv", name, value).returncode == 0, f"launchctl setenv {name} failed")

    def plist(self, user, label):
        return self.homes[user] / "Library/LaunchAgents" / f"{label}.plist"

    def facts(self, user, label, home):
        """The loaded job and the plist of `label`, checked to serve `home`."""
        self.labels.add((user, label))
        path = self.plist(user, label)
        require(path.is_file(), f"no plist {path}")
        doc = plistlib.loads(path.read_bytes())
        require(doc["Label"] == label, f"{path} has another label")
        require(Path(doc["EnvironmentVariables"]["LASTDB_HOME"]).resolve() == Path(home).resolve(),
                f"{label} does not serve {home}")
        loaded = job(label)
        require(loaded is not None and loaded["path"] == str(path), f"launchd does not hold {label} from {path}: {loaded}")
        return path.read_bytes(), loaded["path"], loaded["pid"]

    def cleanup(self):
        problems = []
        for user, label in sorted(self.labels):
            ctl("bootout", f"gui/{os.getuid()}/{label}")
        deadline = time.monotonic() + 90
        while any(job(label) for _, label in self.labels) and time.monotonic() < deadline:
            time.sleep(1)
        for _, label in self.labels:
            if job(label):
                problems.append(f"{label} is still loaded")
        for name, old in self.baselines.items():
            ctl(*(("unsetenv", name) if old is None else ("setenv", name, old)))
        shutil.rmtree(self.root, ignore_errors=True)
        if self.root.exists():
            problems.append("the temporary root remains")
        require(not problems, "cleanup: " + "; ".join(problems))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", type=Path, required=True, help="folder with the lastdb and lastdbd under test")
    args = parser.parse_args()
    proof = Proof(args.base)
    results = []
    try:
        proof.prepare()
        for label in (DAEMON, REGISTRY):
            require(job(label) is None, f"the runner already holds {label}")
        # 1. home A, the default home of user a.
        home_a = proof.homes["a"] / ".lastdb"
        done = proof.setup("a")
        require(done.returncode == 0 and ready(done), f"setup of A failed: {done.stderr[-800:]}")
        before = {label: proof.facts("a", label, home_a) for label in (DAEMON, REGISTRY)}
        link = proof.homes["a"] / ".local/bin/lastdb"
        link_before = os.readlink(link)
        results.append("1 home A (default) holds the plain labels com.edgevector.lastdbd and ...lastdb-app-registry: ok")
        # 2. home B, the same user, another data directory.
        done = proof.setup("a", data_dir=proof.data_b)
        require(done.returncode == 0 and ready(done), f"setup of B failed: {done.stderr[-800:]}")
        names = {base: label_for(base, proof.data_b) for base in (DAEMON, REGISTRY)}
        require(all(label.startswith(base + "-") for base, label in names.items()), f"B has plain labels: {names}")
        for label in names.values():
            proof.facts("a", label, proof.data_b)
        # The update check is a periodic job: it may run (and so have a process) at any moment.
        for label, keep in ((DAEMON, 3), (REGISTRY, 2)):
            require(proof.facts("a", label, home_a)[:keep] == before[label][:keep], f"setup of B changed the job {label} of A")
        require(os.readlink(link) == link_before, "setup of B moved the lastdb command link of A")
        script = plistlib.loads(proof.plist("a", names[REGISTRY]).read_bytes())["ProgramArguments"][2]
        require(f"upgrade-auto{names[REGISTRY][len(REGISTRY):]}.stamp" in script, "the update check of B shares A's stamp")
        results.append(f"2 home B got {names[DAEMON]} and {names[REGISTRY]}; A's plists, loaded jobs, daemon process "
                       "and command link are unchanged: ok")
        # 3. another user home asks for the plain labels that A holds.
        done = proof.setup("c")
        text = done.stdout + done.stderr
        require(done.returncode != 0 and not ready(done), "setup of C did not refuse")
        require(DAEMON in text and "already exists" in text and "--replace-existing-jobs" in text
                and str(proof.plist("a", DAEMON)) in text, f"the refusal does not name the job and the way on: {text[-900:]}")
        require(not any(proof.plist("c", label).exists() for label in (DAEMON, REGISTRY)), "C left a plist")
        for label, keep in ((DAEMON, 3), (REGISTRY, 2)):
            require(proof.facts("a", label, home_a)[:keep] == before[label][:keep], f"the refused setup changed the job {label}")
        results.append("3 a conflicting setup refused, named com.edgevector.lastdbd and its plist, left A and C untouched: ok")
        # 4. the explicit override replaces the job of A.
        done = proof.setup("c", "--replace-existing-jobs")
        require(done.returncode == 0 and ready(done), f"setup of C with the flag failed: {done.stderr[-800:]}")
        proof.facts("c", DAEMON, proof.homes["c"] / ".lastdb")
        results.append("4 --replace-existing-jobs let C take over the label, now loaded from C's plist: ok")
    except Fail as error:
        print(f"launchd_labels_proof: FAILED: {error}", file=sys.stderr)
        try:
            proof.cleanup()
        finally:
            sys.exit(1)
    proof.cleanup()
    for line in results:
        say(line)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as out:
            out.write("### Two homes, one user, separate LaunchAgents: passed\n\n" + "\n".join(f"- {r}" for r in results) + "\n")
    say("passed")


if __name__ == "__main__":
    main()
