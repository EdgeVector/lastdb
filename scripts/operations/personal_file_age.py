"""Exercise record expiration through a missing attachment and its later repair."""
from dataclasses import dataclass
import os
from pathlib import Path
import tempfile
import time

from personal_proof_nodes import FIELDS, create, wait
from record_runs import definition, ledger, require, system_seed
import v1_records as v1


SCHEMA = "proofmarkerfileage"
LONG_TTL = 86400


@dataclass(frozen=True)
class LinkedFile:
    path: Path
    data: bytes
    written_before: int
    missing_after: int


def set_ttl(device, seconds):
    reply = device.node.call("/api/db/schema-retention",
                             {"action": "set", "schema": SCHEMA, "ttl_ms": seconds * 1000})[0]
    require(reply["retention_policy"]["ttl_ms"] == seconds * 1000, "file age policy was not installed")
    return reply["anchor"]


def records(device, *keys):
    reads = [v1.point(SCHEMA, create(SCHEMA, key, key)["key"]) for key in keys]
    return [page["records"] for page in v1.read_items(device.node, reads)]


def prepare_age(a, out):
    """Link one disposable file before enrollment. Hash retention uses the record's write time."""
    system_seed(a.node, definition(SCHEMA, "Hash", FIELDS))
    set_ttl(a, LONG_TTL)
    # A restarts for enrollment. Only this disposable writer needs a short sweep interval.
    a.node.environment["LASTDB_TTL_SWEEP_INTERVAL_SECS"] = "1"
    data = os.urandom(4096)
    with tempfile.NamedTemporaryFile(dir=out.resolve(), prefix="file-age-", suffix=".bin") as stream:
        path = Path(stream.name)
        stream.write(data)
        stream.flush()
        item = create(SCHEMA, "linked", "linked")
        item["file"] = {"path": str(path), "name": path.name, "media_type": "application/octet-stream"}
        a.write([item])
        written_before = int(time.time())
        [rows] = records(a, "linked")
        require(len(rows) == 1 and rows[0]["file"]["local"] == str(path), "age record was not linked")
        # Separate the original write from even the first missing notice by
        # several one-second sweeps. Check the actual deletion time below.
        wait("a distinct expiration window before enrollment", lambda: int(time.time()) >= written_before + 12,
             seconds=20)
        missing_after = int(time.time())
    return LinkedFile(path, data, written_before, missing_after)


def verify_age(a, age):
    """Run after the other owners stop and the earlier file inventories have been checked."""
    [missing] = records(a, "linked")
    require(len(missing) == 1 and missing[0]["file"].get("missing") is True,
            "the age record was not marked missing before repair")
    # Reassert the policy on the active store even if a snapshot replaced it.
    set_ttl(a, LONG_TTL)
    with age.path.open("xb") as stream:
        stream.write(age.data)
    a.snapshot_now()
    wait("the age record repair to reach the relay", a.synced_up)
    control = create(SCHEMA, "newer", "newer")
    a.write([control])
    repaired, newer = records(a, "linked", "newer")
    require(len(repaired) == len(newer) == 1 and repaired[0]["revision"] != missing[0]["revision"]
            and not repaired[0]["file"].get("missing") and repaired[0]["file"]["local"] == str(age.path),
            "the snapshot did not repair the age record from its linked original")

    head = wait("the writer's position before expiration", a.spool_state)["head"]
    cutoff = (age.written_before + age.missing_after) // 2
    ttl = int(time.time()) - cutoff
    anchor = set_ttl(a, ttl)
    try:
        def expired():
            old, kept = records(a, "linked", "newer")
            require(kept == newer, "the newer control changed during expiration")
            return not old

        wait("the original write to expire after repair", expired, seconds=20)
        erased = [row for row in ledger(a.node)
                  if row["schema"] in (SCHEMA, anchor) and row["caller"].startswith("ttl-sweep-")]
        require(len(erased) == 1 and erased[0]["records_erased"] == erased[0]["file_records_erased"] == 1,
                "the owner's expiration job did not erase exactly the linked record")
        actual_cutoff = erased[0]["at_ms"] // 1000 - ttl
        require(age.written_before < actual_cutoff <= age.missing_after,
                "expiration did not distinguish the original write from both availability changes")
    finally:
        a.node.call("/api/db/schema-retention", {"action": "clear", "schema": SCHEMA})

    def sent():
        spool = a.spool_state()
        return spool is not None and spool["head"] == spool["acked"] > head

    wait("the age record's erasure to reach the relay", sent)
    require(not age.path.is_symlink() and age.path.read_bytes() == age.data,
            "expiration modified the linked original")
    print("   The repaired record expired on its original schedule. The newer record and original file remain.",
          flush=True)
    return True
