"""The steps the parts of the pause and resume proof share (`pause_resume_proof.py`)."""
import json
import os
from pathlib import Path
import subprocess

from personal_proof_nodes import wait
from record_runs import require

ASK, DONE = "proof-future-entry", "proof-future-entry.done"
RAISE, RAISED = "proof-raise-needs", "proof-raise-needs.done"
# Long enough for several sync turns: a node that would apply a later entry has done so by then.
SETTLE_SECONDS = 10


def ask_for_future_entry(home, database):
    """Ask the proof build of `home` for one entry of its extra label. Returns what it signed."""
    folder = home / "log-sync" / database
    folder.mkdir(parents=True, exist_ok=True)
    (folder / ASK).write_text("")

    def signed():
        done = folder / DONE
        return json.loads(done.read_text()) if done.is_file() and not (folder / ASK).exists() else None
    found = wait("the proof build to sign one entry of its extra label", signed)
    require(found.get("label") and found.get("seq") and len(found.get("entry_id", "")) == 64,
            f"the proof build signed {found!r}")
    return found


def sync_row(node, database):
    """`cloud_sync.databases.<id>` of /api/status, or an empty dict."""
    try:
        sync = node.call("/api/status")[0]["status"]["cloud_sync"]
    except Exception:  # noqa: BLE001 the node may be starting
        return {}
    return (sync.get("databases") or {}).get(database) or {}


def needs_upgrade(node, database):
    """`cloud_sync.databases.<id>.needs_upgrade` of /api/status, or None."""
    return sync_row(node, database).get("needs_upgrade")


def own_version(node, database):
    """The highest protocol level a node says it reads (`cloud_sync.databases.<id>.versions.this`), or None."""
    return (sync_row(node, database).get("versions") or {}).get("this")


def stream_versions(node, database, stream):
    """What the readout of a node says of one stream, or None."""
    rows = (sync_row(node, database).get("versions") or {}).get("streams") or []
    return next((one for one in rows if one["stream"] == stream), None)


def upgrade_message(newer, this):
    """The words every upgrade message of a node holds when the entry names the level it needs."""
    require(newer and this and newer != this, f"the entry needs {newer!r} and the node reads {this!r}")
    return f"needs protocol level {newer}; this LastDB reads up to level {this}"


def ask_to_raise_needs(home, database):
    """Ask the proof build of `home` to sign its record writes as a newer LastDB would. Returns the
    protocol level those writes then need: the highest the proof build reads."""
    folder = home / "log-sync" / database
    folder.mkdir(parents=True, exist_ok=True)
    (folder / RAISE).write_text("")

    def raised():
        done = folder / RAISED
        return json.loads(done.read_text()) if done.is_file() else None
    found = wait("the proof build to sign its record writes as a newer LastDB would", raised)
    require(found.get("needs"), f"the proof build said {found!r}")
    return found["needs"]


def refused_write(device, mutations, label):
    """The refusal of one local write of `device` while its database waits: what the node answered."""
    try:
        device.write(mutations)
    except RuntimeError as error:
        said = str(error)
        require(getattr(error, "status", None) == 409 and "needs_upgrade" in said and "Upgrade LastDB" in said
                and label in said and "writes are refused" in said, f"the refusal of a local write is {said!r}")
        return said
    raise RuntimeError("a database that waits for a newer LastDB took a local write")


def status_lines(device):
    """The lines of `lastdb status` for the running daemon of `device`."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("LASTDB")}
    env.update(LASTDB_SOCKET_PATH=str(device.node.socket), LASTDB_HOME=str(device.node.home))
    result = subprocess.run([str(device.cli), "status"], capture_output=True, text=True, timeout=120, check=False, env=env)
    require(result.returncode == 0, f"{device.name}: lastdb status failed: {result.stderr[-500:]}")
    return result.stdout.splitlines()


def start_on(device, binary):
    """Start the stopped daemon of a home on another build."""
    device.node.binary = Path(binary)
    device.start()
