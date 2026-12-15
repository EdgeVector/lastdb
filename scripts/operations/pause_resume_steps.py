"""The steps the parts of the pause and resume proof share (`pause_resume_proof.py`)."""
import json
import os
from pathlib import Path
import subprocess

from pause_resume_relay import audit as routes_audit
from personal_proof_nodes import wait
from personal_proof_read import require_retained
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
    require(found.get("label") and found.get("writer_seq") and len(found.get("entry_hash", "")) == 64,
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
    """The LastDB version a node says it is (`cloud_sync.databases.<id>.versions.this`), or None."""
    return (sync_row(node, database).get("versions") or {}).get("this")


def stream_versions(node, database, stream):
    """What the readout of a node says of one stream, or None."""
    rows = (sync_row(node, database).get("versions") or {}).get("streams") or []
    return next((one for one in rows if one["stream"] == stream), None)


def upgrade_message(newer, this):
    """The words every upgrade message of a node holds when the entry names the version it needs."""
    require(newer and this and newer != this, f"the entry needs {newer!r} and the node is {this!r}")
    return f"needs LastDB {newer} or newer; this is {this}"


def ask_to_raise_needs(home, database):
    """Ask the proof build of `home` to sign its record writes as a newer LastDB would. Returns the
    version those writes then need: the proof build's own."""
    folder = home / "log-sync" / database
    folder.mkdir(parents=True, exist_ok=True)
    (folder / RAISE).write_text("")

    def raised():
        done = folder / RAISED
        return json.loads(done.read_text()) if done.is_file() else None
    found = wait("the proof build to sign its record writes as a newer LastDB would", raised)
    require(found.get("needs"), f"the proof build said {found!r}")
    return found["needs"]


def newer_on_relay(args, relay, database, device):
    """The stream of `device` and its first entry that the relay's frame reader does not understand,
    once the relay stores that entry and one after it.

    The entry is one the read held, above that stream's floor. This probe names no seq while it is
    still waiting, so a trim of an earlier entry leaves it waiting. The pause proof then requires
    every floor to stay 0, and that check fails the run when history was trimmed.
    """
    found = audit(args, relay)
    held = sorted((one for one in found["not_understood"]
                   if one["database_id"] == database and one["device_id"] == device), key=lambda one: one["seq"])
    stream = next((one for one in found["streams"]
                   if one["database_id"] == database and one["device_id"] == device), None)
    if stream is None or not held or stream["last"] <= held[0]["seq"]:
        return None
    require(not stream["problems"], f"the stream with the entry has problems: {stream['problems']!r}")
    return stream, held[0]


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


def stream_last(args, relay, database, device):
    """The last sequence number the relay stores of one device's stream; 0 when it stores none.

    The number is the head `log/streams` reports. A trim drops a prefix and moves the floor; it
    leaves the head. Callers use this to see whether a new entry arrived.
    """
    return max((one["last"] for one in audit(args, relay)["streams"]
                if one["database_id"] == database and one["device_id"] == device), default=0)


def cli_text(device, arguments):
    """The exit code and the output of one `lastdb` command against the running daemon of `device`."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("LASTDB")}
    env.update(LASTDB_SOCKET_PATH=str(device.node.socket), LASTDB_HOME=str(device.node.home))
    result = subprocess.run([str(device.cli), *arguments], capture_output=True, text=True, timeout=300,
                            check=False, env=env)
    return result.returncode, result.stdout + result.stderr


def audit(args, relay):
    """What the relay stores, as the product's own frame reader says it (`entry_audit disk`). A relay whose
    disk this script cannot read is read through its routes (`pause_resume_relay.py`)."""
    if relay.deployed:
        return routes_audit(args, relay)
    done = subprocess.run([str(args.entry_audit), "disk", str(relay.data)], capture_output=True, text=True,
                          timeout=300, check=False)
    require(done.returncode == 0, f"entry_audit disk failed: {done.stderr[-1500:]}")
    return json.loads(done.stdout)


def unknown_on_relay(args, relay, database, device, signed):
    """The stream of `device` once the relay stores the signed entry of the extra label and one after it."""
    found = audit(args, relay)
    held = [one for one in found["not_understood"] if one["database_id"] == database and one["device_id"] == device]
    stream = next((one for one in found["streams"]
                   if one["database_id"] == database and one["device_id"] == device), None)
    if stream is not None and signed["writer_seq"] <= stream["floor"]:
        require_retained(stream["floor"], signed["writer_seq"], f"entry {signed['writer_seq']} of {device[:8]}")
    if stream is None or not held or stream["last"] <= signed["writer_seq"]:
        return None
    named = [{key: one[key] for key in ("database_id", "node_key", "device_id", "seq", "label", "hash")}
             for one in held]
    require(named == [{"database_id": database, "node_key": stream["node_key"], "device_id": device,
                       "seq": signed["writer_seq"], "label": signed["label"], "hash": signed["entry_hash"]}]
            and not held[0]["known_label"],
            f"the relay holds {held!r}, the proof build signed {signed!r}")
    require(not stream["problems"], f"the stream with the unknown entry has problems: {stream['problems']!r}")
    size = held[0]["frame_bytes"]
    require(size > 64 * 1024, f"the unknown frame is only {size} bytes")
    print(f"The relay holds a {size}-byte signed frame, larger than the 64 KiB record limit.", flush=True)
    return stream


def start_on(node, binary):
    """Start the stopped daemon of a home on another build."""
    node.binary = Path(binary)
    node.start()
