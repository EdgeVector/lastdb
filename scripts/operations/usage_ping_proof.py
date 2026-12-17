#!/usr/bin/env python3
"""Anonymous usage counts, on the CI-built `lastdb`, against a fake endpoint on localhost.

The proof unsets `CI` for the commands under test and points the client at a tiny local HTTP
server (the loopback-only LASTDB_USAGE_BASE_URL). It records every request.

  1. `lastdb setup` on a fresh home sends exactly `setup_started` then `setup_done`, one random
     UUID v4 install id on both, nothing else. Every body passes the allowlist check
     (`lastdb telemetry check-body`, the same `usage_events::validate` LastDB Cloud runs).
  2. The developer path on that home (`dev init`, `dev up`, `dev install`, `dev check`, `app publish
     --dry-run`, `dev down`) sends exactly dev_init, dev_up, dev_install, dev_check_ok and
     app_publish_dry_run{ok:true}, all with the install id of setup, and no daily_active.
  3. The first later command of the day sends one `daily_active`; the second sends nothing.
     `lastdb telemetry status` shows the state, its source and the same install id.
  4. `lastdb telemetry usage off` stops events. `usage on` starts them again.
  5. `DO_NOT_TRACK=1` and `CI=true` each send nothing, and `setup` under them records the off
     switch in the home, so the service it starts stays off.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from lastdb_contract import CLOUD_PATHS  # noqa: E402
from node_updater_host import Fail, Host, require, say  # noqa: E402

UUID4 = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
ENVELOPE = {"install_id", "event", "ts_ms", "version", "channel", "os", "os_major", "arch", "props"}


class Endpoint:
    def __init__(self):
        self.bodies = []
        bodies = self.bodies

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                bodies.append((self.path, self.rfile.read(length)))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def take(self):
        taken = list(self.bodies)
        self.bodies.clear()
        return taken

    def close(self):
        self.server.shutdown()


def events(endpoint, base):
    """The recorded requests, each checked against the allowlist, as parsed bodies."""
    parsed = []
    for path, raw in endpoint.take():
        require(path == CLOUD_PATHS["usageEvent"], f"unexpected usage path {path}")
        body = json.loads(raw)
        require(set(body) <= ENVELOPE, f"field outside the envelope: {sorted(set(body) - ENVELOPE)}")
        check = subprocess.run([str(base / "lastdb"), "telemetry", "check-body"], input=raw, capture_output=True,
                               timeout=60, check=False)
        require(check.returncode == 0, f"the allowlist rejects a body: {check.stderr.decode()[:200]}")
        require(UUID4.fullmatch(body["install_id"]), "install_id is not a UUID v4")
        parsed.append(body)
    return parsed


def counted_host(endpoint, extra):
    host = Host()
    host.env.pop("CI", None)
    host.env.pop("DO_NOT_TRACK", None)
    host.env.pop("LASTDB_TELEMETRY", None)
    host.env["LASTDB_USAGE_BASE_URL"] = endpoint.url
    host.env.update(extra)
    host.apps = host.root / "apps"
    host.env["LASTDB_APPS_ROOT"] = str(host.apps)
    host.prepare()
    return host


def setup_ready(host, base):
    done = host.lastdb(base, "setup", "--non-interactive", "--json")
    result = json.loads(done.stdout) if done.stdout.strip() else {}
    require(done.returncode == 0 and result.get("ready"), "setup did not finish")
    return done


def step_on(endpoint, base):
    say("1. setup sends setup_started and setup_done, then one daily_active on a new day")
    host = counted_host(endpoint, {})
    try:
        # Read status without CI, development settings or the loopback override.
        # This command never sends an event, including on older clients.
        clean = {"PATH": os.environ["PATH"], "HOME": str(host.root), "LASTDB_HOME": str(host.home)}
        status = subprocess.run([str(base / "lastdb"), "--data-dir", str(host.home), "telemetry",
                                 "status", "--json"], env=clean, capture_output=True, timeout=60, check=True)
        usage = json.loads(status.stdout)["usage"]
        require(usage["enabled"] is False and usage["source"] == "temporary_home"
                and usage["install_id"] is None, "temporary home eligible for production counts")
        say("temporary home with CI and development settings removed: usage off, no install id")
        done = setup_ready(host, base)
        require("anonymous usage counts" in done.stderr, "setup printed no one-line notice")
        sent = events(endpoint, base)
        names = [e["event"] for e in sent]
        require(names == ["setup_started", "setup_done"], f"setup sent {names}")
        require(sent[1].get("props") == {"first_install": True}, f"setup_done props {sent[1].get('props')}")
        ids = {e["install_id"] for e in sent}
        require(len(ids) == 1, "the two events carry different install ids")
        install_id = ids.pop()
        id_file = host.home / "telemetry" / "install-id"
        require(id_file.read_text().strip() == install_id, "install-id file differs from the sent id")
        require(id_file.stat().st_mode & 0o777 == 0o600, "install-id is not mode 0600")
        require(host.lastdb(base, "status", "--json").returncode == 0, "lastdb status failed")
        require(events(endpoint, base) == [], "a command on the day of setup sent daily_active")
        # The developer path on the same home: one event per step, the setup id, no daily_active.
        from usage_ping_dev import dev_events  # noqa: E402
        dev_events(host, base, endpoint, install_id, events)
        (host.home / "telemetry" / "last-daily").write_text("0\n")  # the next day
        for _ in range(2):
            require(host.lastdb(base, "status", "--json").returncode == 0, "lastdb status failed")
        later = [e["event"] for e in events(endpoint, base)]
        require(later == ["daily_active"], f"two commands on a new day sent {later}")
        status = json.loads(host.lastdb(base, "telemetry", "status", "--json").stdout)["usage"]
        require(status == {"enabled": True, "source": "default", "install_id": install_id}, f"status {status}")
        require(events(endpoint, base) == [], "telemetry status sent an event")
        host.lastdb(base, "telemetry", "usage", "off")
        host.lastdb(base, "status", "--json")
        require(events(endpoint, base) == [], "an event went out after usage off")
        off = json.loads(host.lastdb(base, "telemetry", "status", "--json").stdout)["usage"]
        require(off["enabled"] is False and off["source"] == "home_file", f"status after off: {off}")
        host.lastdb(base, "telemetry", "usage", "on")
        host.lastdb(base, "telemetry", "reset-id")
        require(host.lastdb(base, "telemetry", "status", "--json").returncode == 0, "status failed")
    finally:
        host.cleanup()
    return "1 setup sent setup_started + setup_done (v4 id, allowlisted), a later command one daily_active, usage off stopped it: ok"


def step_off(endpoint, base, label, extra, source):
    say(f"2. {label} sends nothing")
    host = counted_host(endpoint, extra)
    try:
        setup_ready(host, base)
        host.lastdb(base, "status", "--json")
        require(endpoint.take() == [], f"{label} still sent an event")
        require(not (host.home / "telemetry" / "install-id").exists(), f"{label} still made an install id")
        host.env.pop(next(iter(extra)))
        status = json.loads(host.lastdb(base, "telemetry", "status", "--json").stdout)["usage"]
        require(status["enabled"] is False and status["source"] == "home_file",
                f"setup under {label} did not record the off switch in the home: {status}")
        host.lastdb(base, "status", "--json")
        require(endpoint.take() == [], f"a later command sent an event after setup under {label}")
    finally:
        host.cleanup()
    return f"2 {label}: no event, no install id, off switch recorded in the home: ok"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True, help="folder with the lastdb and lastdbd under test")
    args = parser.parse_args()
    require(os.environ.get("GITHUB_ACTIONS") == "true", "run this product exercise in CI")
    endpoint, results = Endpoint(), []
    try:
        results.append(step_on(endpoint, args.base))
        results.append(step_off(endpoint, args.base, "DO_NOT_TRACK=1", {"DO_NOT_TRACK": "1"}, "do_not_track"))
        results.append(step_off(endpoint, args.base, "CI=true", {"CI": "true"}, "ci"))
    except Fail as error:
        print(f"usage_ping_proof: FAILED: {error}", file=sys.stderr)
        sys.exit(1)
    finally:
        endpoint.close()
    for line in results:
        say(line)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as out:
            out.write("### Anonymous usage counts: passed\n\n" + "\n".join(f"- {r}" for r in results) + "\n")
    say("passed")


if __name__ == "__main__":
    main()
