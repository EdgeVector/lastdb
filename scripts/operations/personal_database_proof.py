#!/usr/bin/env python3
"""The personal database across real nodes, with Direct Sync on a local reference relay.

Devices A, B, C and D are real `lastdbd` processes. They sync through one `reference_relay` that
this script stops and starts again. Each device sends the writes of its spool of accepted writes
and applies the writes of the others through the store's last-writer stamp.

Part `merge`:
1. A writes records in two schemas: singles and batches. The spool counts each write once, and all
   of them reach the relay.
2. B starts from the recovery phrase alone (`lastdb cloud restore`) and holds every record. Each
   record names its writer (2b), and the database named by its id answers as the default (2c).
3. Order by edit time. With the relay stopped, A makes more writes than B and edits a record,
   and B edits the same record later. Both hold the value of B afterwards, whichever of the two
   syncs first. A record that A deleted does not come back when an older edit of B arrives after.
4. A third home restored from the phrase equals A and B, key by key.
5. The bytes the relay stored hold no record key, no record value and no schema name.
6. Alternate keys and files: B, C and a fourth home D read the records of A by their alternate
   key, after a move and a delete, and read the file of a record.
7. A restarts with the relay stopped. Its next write follows the last one, and arrives once the
   relay is back.
8. A record and its file written on several devices at once (`personal_proof_merge.py`). The newest
   text wins, and the file is the one of the newest write that set a file or deleted the record, on
   every device and whichever device syncs first.

Part `load`, on homes of its own that start with step 1:
9. Kill -9 under write load: no acknowledged write is lost, none is repeated, and B equals A.
10. A home restored after the kills equals A key by key.

Part `keys`: steps K0 to K6 of `personal_proof_keys.py`. They add, change and remove alternate keys
on several devices and restore from snapshots during and after a fill.

A failure prints each node's spool state and its recent daemon warnings.
Every owned shutdown receipt is required; cleanup failures fail the proof, even after its operations passed.
"""
import argparse
import json
from pathlib import Path
import sys

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from personal_proof_load import kill_under_load  # noqa: E402
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from personal_proof_nodes import EPSILON, Device, Relay, converged, prove_hidden, require, wait  # noqa: E402
from personal_proof_keys import prove_keys  # noqa: E402
from personal_proof_merge import prove_merge  # noqa: E402
from personal_proof_steps import (  # noqa: E402
    alternates_and_files, default_database_by_id, order_by_edit_time, records_show_their_writer, restart_a,
    single_and_batched_writes)


# One CI job each, under ten minutes.
PARTS = ("merge", "load", "keys")


def prove_merge_part(relay, a, b, c, d, args):
    """Part `merge`: steps 1 to 8 on the same devices."""
    report, state = {}, {}
    phrase = a.init()
    a.start()
    single_and_batched_writes(a, state)

    # 2. B starts from the recovery phrase alone.
    report["restore_b"] = b.restore(phrase)
    b.start()
    require(b.database == a.database, "B has another personal database id than A")
    wait("B to hold every record", lambda: b.snapshot() == state)
    print("2. B restored from the phrase alone and holds every record", flush=True)
    report["writer"] = records_show_their_writer(a, b)
    default_database_by_id(a, b, state)

    report["order"] = order_by_edit_time(relay, a, b, state)

    # 4. A third home from the phrase equals both.
    wait("A and B to upload", lambda: a.synced_up() and b.synced_up())
    report["restore_c"] = c.restore(phrase)
    c.start()
    wait("C to equal A and B", lambda: converged((a, b, c), state))
    print("4. C restored from the phrase and equals A and B, key by key", flush=True)

    # 5. The relay cannot read any of it.
    report["relay"] = prove_hidden(relay, state)
    print(f"5. no key, value or schema name in {report['relay']['relay_files']} relay files", flush=True)

    report["alternates_and_files"] = alternates_and_files(relay, a, b, c, d, phrase, args.output)
    restart_a(relay, a, b, c, state)
    report["merge"] = prove_merge(relay, a, b, c, args.output)
    return report


def prove_load_part(a, b, c, args):
    """Part `load`: steps 9 and 10. B follows A through the kills, and C is restored after them."""
    report, state = {}, {}
    phrase = a.init()
    a.start()
    single_and_batched_writes(a, state)
    report["restore_b"] = b.restore(phrase)
    b.start()
    wait("B to hold every record", lambda: b.snapshot() == state)
    report["kill"] = kill_under_load(a, b, args.kills)

    # 10. A restore after the kills.
    report["restore_c"] = c.restore(phrase)
    c.start()
    wait("the last restored home to equal A", lambda: converged((c,), state) and c.records(EPSILON) == a.records(EPSILON))
    print(f"10. a home restored after the kills equals A: {report['kill']['records']} records of the load and "
          f"{len(state)} of the other schemas, key by key", flush=True)
    return report


def dump(devices):
    for device in devices:
        print(f"{device.name} spool:", file=sys.stderr)
        print("\n".join(device.entries()), file=sys.stderr)
        print(f"{device.name} log (last 25 warnings):", file=sys.stderr)
        print("\n".join(device.warnings()), file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "relay-bin", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--version-marker", help="expected /api/version marker of a published binary")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--kills", type=int, default=5, help="kill -9 rounds under write load")
    parser.add_argument("--part", choices=PARTS, required=True, help="the part of the proof to run (one CI job each)")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    relay, devices = Relay(Path(args.relay_bin), args.output), []
    failure = None
    try:
        relay.start()
        names = "abc" if args.part == "load" else "abcd"
        devices.extend(Device(f"device-{name}", args, args.output, relay) for name in names)
        if args.part == "keys":
            report = prove_keys(relay, *devices)
        elif args.part == "load":
            report = prove_load_part(*devices, args)
        else:
            report = prove_merge_part(relay, *devices, args)
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump(devices)
    finally:
        cleanup_owned(devices, [relay])
    if failure is not None:
        raise SystemExit(1)
    print("Personal database proof passed", flush=True)


if __name__ == "__main__":
    main()
