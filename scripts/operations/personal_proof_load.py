"""Kill -9 under write load, the last step of part `merge` of the personal database proof."""
import random
import threading
import time

from personal_proof_nodes import EPSILON, FIELDS, wait
from record_runs import definition, require, system_seed
import v1_records as v1


# One batch of 10 writes at most this often under the kills (125 writes a second), and at most
# this many writes in all: about the load that earlier builds reached unpaced.
LOAD_PACE_SECONDS = 0.08
LOAD_WRITES_MAX = 3_000


def kill_under_load(a, b, rounds):
    """9. Kill -9 the daemon of A repeatedly while it writes. Nothing is lost and nothing is repeated."""
    system_seed(a.node, definition(EPSILON, "Hash", FIELDS, description_prefix="Personal proof "))
    wait("A to upload", a.synced_up)
    base = a.spool_state()["head"]
    acknowledged, uncertain = set(), set()
    stop, up = threading.Event(), threading.Event()
    up.set()

    # The load is paced, so its size does not follow the write speed of the build.
    def writer():
        batch, next_at = 0, time.monotonic()
        while not stop.is_set():
            if not up.wait(timeout=1) or batch * 10 >= LOAD_WRITES_MAX:
                time.sleep(0.05)
                continue
            next_at = max(next_at + LOAD_PACE_SECONDS, time.monotonic())
            time.sleep(max(0.0, next_at - time.monotonic()))
            keys = [f"k{batch}-{i}" for i in range(10)]
            batch += 1
            try:
                a.write([v1.create_item(EPSILON, {"hash": key}, {"id": key, "note": "load"}) for key in keys])
                acknowledged.update(keys)
            except Exception:  # noqa: BLE001 the daemon was killed under this call: the writes may or may not have committed
                uncertain.update(keys)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    for _ in range(rounds):
        time.sleep(random.uniform(2.0, 4.0))
        up.clear()
        a.crash()
        a.start()
        up.set()
    time.sleep(2)
    stop.set()
    thread.join(timeout=60)
    wait("A to upload after the kills", a.synced_up, seconds=300)
    present = set(a.keys(EPSILON))
    require(acknowledged <= present, f"A lost {len(acknowledged - present)} acknowledged writes")
    require(present <= acknowledged | uncertain, "A holds writes that nobody made")
    head = a.spool_state()["head"]
    require(head - base == len(present), f"A's spool holds {head - base} writes of the load, A holds {len(present)} records")
    follow(b, present)
    require(b.records(EPSILON) == a.records(EPSILON), "B differs from A after the kills")
    print(f"9. {rounds} kills under load: {len(acknowledged)} acknowledged and {len(present - acknowledged)} "
          f"uncertain writes are on A, each once in its spool ({head} writes) and all on the relay; B equals A", flush=True)
    return {"kills": rounds, "records": len(present), "acknowledged": len(acknowledged), "spool_head": head}


def follow(b, present, seconds=150):
    """Wait for B to hold every record of the load. Print what B holds each 30 s, so a slow B shows its rate."""
    started = time.monotonic()
    printed = [started]

    def held():
        keys = set(b.keys(EPSILON)) if b.has_schema(EPSILON) else None
        now = time.monotonic()
        if now - printed[0] >= 30:
            printed[0] = now
            print(f"   B holds {'no schema yet' if keys is None else len(keys & present)} of {len(present)} records "
                  f"after {now - started:.0f}s", flush=True)
        return keys is not None and keys == present

    wait("B to hold every record of the load", held, seconds=seconds)
    print(f"   B held the {len(present)} records of the load {time.monotonic() - started:.1f}s after A finished", flush=True)
