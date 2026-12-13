#!/usr/bin/env python3
"""On a Mac, a node that runs as a LaunchAgent restarts in place and stays the same job.

A running node that reads behind what the relay kept stops cleanly and runs its own program again
in the same process (`lastdb_node/src/soft_restart.rs`, `docs/designs/catch-up-at-startup.md`
section 4). The proofs on Linux show that the process id does not change. This one asks launchd.

It runs on a hosted macOS runner with synthetic data. `lastdb service install` makes the service the
way `lastdb upgrade` expects it: `current/lastdbd` under the home, the LaunchAgent
`com.edgevector.lastdbd` in the user's GUI domain, loaded and started with `launchctl`.

1. Device A (a daemon this script starts) writes. Device B restores the same personal database from
   the recovery phrase into a new home, and `lastdb service install` makes that home a LaunchAgent.
2. B syncs through a gate. The gate shuts; A writes, takes a snapshot and sweeps the relay; the
   gate opens. B's next turn reads behind (HTTP 410), which is the real cause of a soft restart.
3. B restarts in place and catches up. Required: launchd still reports the job `running` with the
   process id it had; `/api/system/boot-identity` names the same process id and the same start
   time, which is the pair `lastdb upgrade` watches a job by; both sockets answer; B holds what A
   wrote; and a write on B reaches A.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time

_OPS = Path(__file__).resolve().parent
sys.path.insert(0, str(_OPS))
sys.path.insert(0, str(_OPS.parent))
sys.path.insert(0, str(_OPS.parent / "release"))

from launchd_labels import DAEMON, REGISTRY, label_for  # noqa: E402
from personal_proof_gate import Gate  # noqa: E402
from personal_proof_nodes import ALPHA, Device, Relay, converged, create, expect, wait  # noqa: E402
from personal_proof_status import swept  # noqa: E402
from personal_proof_steps import single_and_batched_writes  # noqa: E402
from record_runs import require  # noqa: E402

# Both names get the suffix of the device home once it is known (main).
LABEL = DAEMON
# The hourly update check that `service install` adds. The proof removes it at once: it must not
# replace the build under test.
UPDATE_CHECK = REGISTRY
RESTARTING = "lastdbd: restarting in place"
SERVING = "lastdbd serving the owner socket"
# What the daemon of the service needs, as the harness gives it to a daemon it starts itself.
DAEMON_ENV = {"LASTDB_ISOLATED_COPY": "1", "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1", "RUST_MIN_STACK": "16777216"}


def launchctl(*arguments):
    return subprocess.run(["launchctl", *arguments], capture_output=True, text=True, timeout=120, check=False)


def job():
    """What launchd says of the job: its state and its process id. None when it is not loaded."""
    out = launchctl("print", f"gui/{os.getuid()}/{LABEL}")
    if out.returncode != 0:
        return None
    state = re.search(r"^\s*state = (\S+)", out.stdout, re.M)
    pid = re.search(r"^\s*pid = (\d+)", out.stdout, re.M)
    return {"state": state.group(1) if state else None, "pid": int(pid.group(1)) if pid else None}


def identity(device):
    """The process id and the start time the daemon reports (`/api/system/boot-identity`)."""
    found = device.node.call("/api/system/boot-identity")[0]
    return {"pid": found["pid"], "process_start_ts": found["process_start_ts"]}


def quiet(probe):
    """`probe()`, or False while the node's socket is away."""
    try:
        return probe()
    except Exception:  # noqa: BLE001 the node restarts in place: its socket is away for that long
        return False


def out_log(device):
    path = device.node.home / "logs" / "lastdbd.out.log"
    return path.read_text(errors="replace") if path.is_file() else ""


def hammer(node, stop, count):
    """Clients that keep calling the node and retry when it refuses or is away, through the whole stop."""
    def loop():
        while not stop.is_set():
            try:
                node.call("/api/system/boot-identity", timeout=5)
                count["ok"] += 1
            except Exception:  # noqa: BLE001 the node is stopping: the client retries, as a real one does
                count["failed"] += 1
                time.sleep(0.05)
    threads = [threading.Thread(target=loop, daemon=True) for _ in range(4)]
    for thread in threads:
        thread.start()
    return threads


def restart_job(device):
    """Load the job again and run it, as the updater does after a stop."""
    plist = Path(os.environ["HOME"]) / "Library" / "LaunchAgents" / f"{LABEL}.plist"
    require(launchctl("bootstrap", f"gui/{os.getuid()}", str(plist)).returncode == 0, "launchctl bootstrap failed")
    launchctl("kickstart", f"gui/{os.getuid()}/{LABEL}")
    wait("the service to run again", lambda: quiet(lambda: identity(device)))


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def stop_with_the_relay_held(gate, b, write):
    """`launchctl bootout` while the relay holds every call and clients keep calling. The node must exit by
    itself inside launchd's 60 s with its flush receipt. Returns what was measured."""
    gate.hang = True
    if write:
        b.write([create(ALPHA, "unsent-at-the-stop", "one")])
    time.sleep(4)  # a turn is now waiting on the relay
    spool = b.spool_state()
    require(spool is not None and (spool["head"] > spool["acked"]) == write,
            f"the spool is not as the step needs it (write={write}): {spool!r}")
    pid = job()["pid"]
    stages = out_log(b).count("lastdbd: shutdown stage databases closed")
    stop, count = threading.Event(), {"ok": 0, "failed": 0}
    threads = hammer(b.node, stop, count)
    began = time.monotonic()
    done = launchctl("bootout", f"gui/{os.getuid()}/{LABEL}")
    # bootout can return once SIGTERM is sent: the stop ends when the job is gone and the process has exited.
    while (job() is not None or alive(pid)) and time.monotonic() - began < 70:
        time.sleep(0.25)
    took = time.monotonic() - began
    stop.set()
    gate.hang = False
    require(done.returncode == 0, f"launchctl bootout failed: {done.stderr!r}")
    require(job() is None and not alive(pid),
            f"the job or the process is still there {took:.0f} s after the stop; node log:\n"
            + "\n".join(out_log(b).splitlines()[-12:]))
    require(took < 30, f"the stop took {took:.1f} s: it must end by itself well inside launchd's 60 s")
    receipt = json.loads((b.node.home / ".shutdown_flush_ready").read_text())
    require(receipt["pid"] == pid and receipt["flush_ok"] is True, f"no flush receipt of process {pid}: {receipt!r}")
    log = out_log(b)
    require(log.count("lastdbd: shutdown stage databases closed") == stages + 1
            and "lastdbd: shutdown stage receipt written" in log and "lastdbd: shutdown stage sync loop stopped" in log,
            "the stop printed no stage lines:\n" + "\n".join(log.splitlines()[-15:]))
    for thread in threads:
        thread.join(timeout=30)
    return {"stop_seconds": round(took, 1), "pid": pid, "spool_before": spool, "client_calls": count}


def install_service(device, cli, relay_url):
    """Make the restored home of `device` a LaunchAgent with `lastdb service install`."""
    for name, value in {**DAEMON_ENV, "LASTDB_RELAY_URL": relay_url}.items():
        require(launchctl("setenv", name, value).returncode == 0, f"launchctl setenv {name} failed")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LASTDB", "FOLD"))}
    env["LASTDB_HOME"] = str(device.node.home)
    done = subprocess.run([str(cli), "service", "install", "--json"], env=env, capture_output=True, text=True,
                          timeout=600, check=False)
    print(f"lastdb service install -> exit {done.returncode}: {done.stdout.strip()[:400]}", flush=True)
    require(done.returncode == 0, f"service install exited {done.returncode}: {done.stderr[-1500:]}")
    launchctl("bootout", f"gui/{os.getuid()}/{UPDATE_CHECK}")
    device.node.socket = device.node.home / "owner.sock"
    device.node.read_version()
    registry = json.loads((device.node.home / "databases" / "registry.json").read_text())
    device.database = registry.get("default_id") or registry["owner"]["id"]


def remove_service(home):
    """Stop and remove what this proof installed: the two jobs, their files, the variables and the link."""
    user = Path(os.environ["HOME"])
    for label in (LABEL, UPDATE_CHECK):
        launchctl("bootout", f"gui/{os.getuid()}/{label}")
        (user / "Library" / "LaunchAgents" / f"{label}.plist").unlink(missing_ok=True)
    deadline = time.monotonic() + 90
    while job() is not None and time.monotonic() < deadline:
        time.sleep(1)
    for name in (*DAEMON_ENV, "LASTDB_RELAY_URL"):
        launchctl("unsetenv", name)
    link = user / ".local" / "bin" / "lastdb"
    if link.is_symlink() and str(home) in os.readlink(link):
        link.unlink()


def prove(relay, a, b, cli):
    state = {}
    phrase = a.init()
    a.start()
    single_and_batched_writes(a, relay, state)
    wait("A to upload", a.synced_up)
    gate = Gate(relay.url)
    b.restore(phrase)
    install_service(b, cli, gate.url)
    wait("the service to hold what A wrote", lambda: quiet(lambda: converged((a, b), state)))
    before, identity_before = job(), identity(b)
    require(before and before["state"] == "running" and before["pid"] == identity_before["pid"],
            f"launchd does not report the job running as the daemon's process: {before!r}, {identity_before!r}")
    print(f"1. device B runs as the LaunchAgent {LABEL}: launchd {before!r}, the daemon {identity_before!r}", flush=True)

    # The relay goes away for B; A writes, snapshots and sweeps; the relay is back: B reads behind.
    restarts, served = out_log(b).count(RESTARTING), out_log(b).count(SERVING)
    gate.open = False
    time.sleep(3)
    a.write([create(ALPHA, "while-the-service-is-away", "one")])
    expect(state, ALPHA, "while-the-service-is-away", "one")
    wait("A to upload", a.synced_up)
    report = a.snapshot_now()
    swept(a, report["snapshot_seq"], seconds=300)
    gate.open = True
    wait("the service to restart in place and serve again",
         lambda: out_log(b).count(RESTARTING) == restarts + 1 and out_log(b).count(SERVING) > served, seconds=300)
    wait("the service to hold what A wrote", lambda: quiet(lambda: converged((a, b), state)))
    print(f"2. A published snapshot {report['snapshot_seq']} and swept; B read behind and restarted in place", flush=True)

    after, identity_after = job(), identity(b)
    require(after == before, f"launchd reports another job after the restart in place: {before!r} then {after!r}")
    require(identity_after == identity_before,
            f"the daemon reports another identity after the restart in place: {identity_before!r} then {identity_after!r}")
    require(out_log(b).count(SERVING) == served + 1, "the service started more than once")
    b.write([create(ALPHA, "from-the-service", "after-the-restart")])
    expect(state, ALPHA, "from-the-service", "after-the-restart")
    wait("A to hold what the service wrote", lambda: converged((a, b), state))
    time.sleep(15)
    require(job() == before and out_log(b).count(RESTARTING) == restarts + 1,
            f"the job changed after the catch-up: {job()!r}")

    # The window launchd grants, as the updater reads it: the plist file and the loaded job agree on 60.
    printed = launchctl("print", f"gui/{os.getuid()}/{LABEL}").stdout
    require("exit timeout = 60" in printed, f"launchd does not report exit timeout = 60:\n{printed[:1500]}")
    plist = Path(os.environ["HOME"]) / "Library" / "LaunchAgents" / f"{LABEL}.plist"
    filed = subprocess.run(["/usr/libexec/PlistBuddy", "-c", "Print :ExitTimeOut", str(plist)], capture_output=True,
                           text=True, check=False).stdout.strip()
    require(filed == "60", f"the plist says ExitTimeOut {filed!r}, not what launchd grants")
    shown = subprocess.run([str(b.cli), "upgrade", "--status", "--json"], capture_output=True, text=True, timeout=120,
                           check=False, env={**b.cli_env(), "LASTDB_HOME": str(b.node.home)})
    require(shown.returncode == 0, f"lastdb upgrade --status failed: {shown.stderr[-800:]}")
    # The report is the first JSON value of stdout; the outcome line follows it.
    window = json.JSONDecoder().raw_decode(shown.stdout[shown.stdout.index("{"):])[0]["stop_window"]
    require(window["granted_secs"] == 60 and window["needed_secs"] == 50, f"the updater reports {window!r}")
    print(f"4. the updater reports the stop window {window!r}; the plist and the loaded job say 60", flush=True)

    # A stop with the relay holding every call. First nothing to send (the pull side of a turn waits on
    # the relay), then an unsent write in the spool.
    quiet_stop = stop_with_the_relay_held(gate, b, write=False)
    print(f"5. stopped by launchctl bootout with nothing to send and a held relay: {quiet_stop!r}", flush=True)
    restart_job(b)
    wait("the service to hold what A wrote", lambda: quiet(lambda: converged((a, b), state)))
    spooled_stop = stop_with_the_relay_held(gate, b, write=True)
    print(f"6. stopped with an unsent write and a held relay: {spooled_stop!r}", flush=True)
    restart_job(b)
    expect(state, ALPHA, "unsent-at-the-stop", "one")
    wait("the unsent write to reach A after the start", lambda: quiet(lambda: converged((a, b), state)), seconds=300)
    print("7. after the start the node sent the spool: A holds the write that was unsent at the stop", flush=True)
    print(f"3. after the restart in place launchd reports {after!r} and the daemon {identity_after!r}: the same job. "
          "Both sockets answer, B holds what A wrote, and A holds what B wrote after it", flush=True)
    return {"launchd_before": before, "launchd_after": after, "identity_before": identity_before,
            "identity_after": identity_after, "snapshot_seq": report["snapshot_seq"], "stop_window": window,
            "stop_nothing_to_send": quiet_stop, "stop_with_unsent_write": spooled_stop}


def main():
    global LABEL, UPDATE_CHECK
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-bin", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    require(sys.platform == "darwin", "this proof asks launchd: it runs on macOS")
    # It installs a LaunchAgent of the user and links ~/.local/bin/lastdb. That is for a runner that is
    # thrown away, never for a machine somebody uses.
    require(os.environ.get("GITHUB_ACTIONS") == "true", "this proof runs on a hosted CI runner only")
    agents = Path(os.environ["HOME"]) / "Library" / "LaunchAgents"
    require(not any((agents / f"{label}.plist").exists() for label in (LABEL, UPDATE_CHECK)),
            "this machine already has a LastDB service; the proof does not touch it")
    args.output.mkdir(parents=True, exist_ok=True)
    relay = Relay(Path(args.relay_bin), args.output)
    relay.start()
    a, b = (Device(name, args, args.output, relay) for name in ("device-a", "device-b"))
    LABEL, UPDATE_CHECK = label_for(DAEMON, b.node.home), label_for(REGISTRY, b.node.home)
    failure = None
    try:
        report = prove(relay, a, b, Path(args.cli))
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        print(f"launchd: {job()!r}", file=sys.stderr)
        print("\n".join(out_log(b).splitlines()[-40:]), file=sys.stderr)
    finally:
        remove_service(b.node.home)
        for device in (a, b):
            try:
                device.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{device.name}: cleanup failed: {error}", file=sys.stderr)
        relay.stop()
    if failure is not None:
        raise SystemExit(1)
    print("The soft restart of a LaunchAgent passed", flush=True)


if __name__ == "__main__":
    main()
