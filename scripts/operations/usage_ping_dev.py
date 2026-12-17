"""The developer path of the usage ping proof: the starter app, `lastdb dev`, and a publish dry run.

Runs on the home that `lastdb setup` just made, with the same install id, CI unset and the fake
local endpoint. `lastdb dev` sends from the user's home, never from the throwaway session homes:
an event from a session home would carry another install id, and the proof checks the id of each.
"""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from node_updater_host import require, say

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from local_sdk import use_local_sdk  # noqa: E402

APP = "notes-demo"
ORIGIN = "https://github.com/example/notes-demo.git"
EXPECTED = ["dev_init", "dev_up", "dev_install", "dev_check_ok", "app_publish_dry_run"]


def run(host, cwd, *argv, timeout=900):
    done = subprocess.run(argv, cwd=cwd, env=host.env, capture_output=True, text=True, timeout=timeout, check=False)
    say(f"{' '.join(argv[:4])} -> exit {done.returncode}")
    require(done.returncode == 0, f"{' '.join(argv)} failed: {(done.stderr or done.stdout)[-600:]}")
    return done.stdout


def wait_for(endpoint, count, what):
    """The dev commands report from a detached process, so give each event a moment to arrive."""
    end = time.monotonic() + 20
    while len(endpoint.bodies) < count and time.monotonic() < end:
        time.sleep(0.2)
    require(len(endpoint.bodies) == count, f"after {what}: {len(endpoint.bodies)} requests, expected {count}")


def dev_events(host, base, endpoint, install_id, check_events):
    """Run the quickstart path; assert the events it sent, in order, with the id of setup."""
    lastdb = str(base / "lastdb")
    host.env["GIT_CONFIG_GLOBAL"] = str(host.root / "gitconfig")
    host.env["GIT_CONFIG_NOSYSTEM"] = "1"
    work = Path(tempfile.mkdtemp(prefix="usage-dev-", dir=host.root))
    source = work / APP
    try:
        for count, (step, argv, cwd) in enumerate((
            ("dev init", [lastdb, "dev", "init", APP], work),
            ("dev up", [lastdb, "dev", "up"], source),
            ("dev install", [lastdb, "dev", "install", "owner", "."], source),
        ), 1):
            if step == "dev up":
                use_local_sdk(source)
                run(host, source, "bun", "install")
            run(host, cwd, *argv)
            wait_for(endpoint, count, step)
        check = json.loads(run(host, source, lastdb, "dev", "check", "--json"))
        require(check["ok"], f"dev check failed: {check}")
        wait_for(endpoint, 4, "dev check")
        report = json.loads(run(host, source, lastdb, "dev", "status", "--json"))
        require(len(report["nodes"]) == 1, "expected one dev session node")
        directory = Path(report["nodes"][0]["home"]) / "telemetry"
        require(not (directory / "install-id").exists() and not (directory / "last-daily").exists(),
                "dev session status created usage state")
        say("dev status after install and check: no session install id or daily count")
        git = ["git", "-c", "user.name=LastDB CI", "-c", "user.email=lastdb-ci@example.invalid"]
        run(host, source, "git", "init", "-q")
        run(host, source, "git", "remote", "add", "origin", ORIGIN)
        run(host, source, *git, "add", ".")
        run(host, source, *git, "commit", "-qm", "Starter")
        report = json.loads(run(host, source, lastdb, "app", "publish", "--manifest", "lastdb-app.json",
                                "--channel", "next", "--dry-run", "--json"))
        require(report["ok"], f"publish dry run failed: {report}")
        wait_for(endpoint, 5, "app publish --dry-run")
        sent = check_events(endpoint, base)
        names = [e["event"] for e in sent]
        require(names == EXPECTED, f"the dev path sent {names}, expected {EXPECTED}")
        require({e["install_id"] for e in sent} == {install_id}, "dev events carry another install id than setup")
        require(sent[0].get("props") == {"template": "starter"}, f"dev_init props {sent[0].get('props')}")
        require(sent[1].get("props") == {"nodes": "1", "preset": "none"}, f"dev_up props {sent[1].get('props')}")
        require(sent[4].get("props") == {"ok": True}, f"app_publish_dry_run props {sent[4].get('props')}")
    finally:
        subprocess.run([lastdb, "dev", "down", "--delete"], cwd=source if source.is_dir() else work,
                       env=host.env, capture_output=True, timeout=300, check=False)
