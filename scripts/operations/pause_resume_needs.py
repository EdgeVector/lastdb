"""Part `needs` of the pause and resume proof (`pause_resume_proof.py`): a known label that needs a newer LastDB."""
import time

from pause_resume_relay import read_back, watch
from pause_resume_steps import (
    SETTLE_SECONDS, ask_to_raise_needs, needs_upgrade, newer_on_relay, own_version, refused_write, start_on,
    stream_versions, upgrade_message)
from personal_proof_deployed_trim import node_hex
from personal_proof_nodes import ALPHA, BETA, FIELDS, SCHEMAS, converged, create, expect, wait
from personal_proof_status import status_lines
from record_runs import definition, require, system_seed
from shared_proof_relay import enroll_publisher

def prove_needs(args, relay, a, b):
    report, state = {}, {}
    phrase = a.init()
    a.start()
    # A deployed relay: A connects its account as the DEV journey's publisher does (a loopback relay needs none).
    enroll_publisher(a)
    watch(relay, a.database, [(a, node_hex(a))])
    for schema in SCHEMAS:
        system_seed(a.node, definition(schema, "Hash", FIELDS, description_prefix="Pause proof "))
    a.write([create(ALPHA, "before-1", "one"), create(BETA, "before-2", "one")])
    for schema, key in ((ALPHA, "before-1"), (BETA, "before-2")):
        expect(state, schema, key, "one")
    wait("A to upload", a.synced_up)
    b.restore(phrase)
    b.start()
    require(b.database == a.database, "B has another database than A")
    wait("B to hold what A wrote", lambda: converged((a, b), state))
    require(needs_upgrade(b.node, b.database) is None, "B says needs_upgrade before any newer entry")
    print("1. A (proof build) wrote records; B (normal build) restored from the phrase and holds them", flush=True)

    # 2. A signs its record writes as a newer LastDB would: a known label that needs A's version.
    newer = ask_to_raise_needs(a.node.home, a.database)
    after = dict(state)
    for key in ("after-1", "after-2"):
        a.write([create(ALPHA, key, "later")])
        expect(after, ALPHA, key, "later")
    wait("A to upload the later records", a.synced_up)
    stream, first = wait("the relay to hold the entry that needs a newer LastDB and one after it",
                         lambda: newer_on_relay(args, relay, a.database, a.device_id()))
    label, seq = first["label"], first["seq"]
    require(first["known_label"] is True and first["needs"] == newer and first["written_by"] == newer,
            f"the relay's frame reader says {first!r}; the proof build signs as LastDB {newer}")
    report["newer_entry"] = first
    print(f"2. A signed {label}, a label every build knows, at entry {seq} as one that needs LastDB {newer}; "
          "the relay (normal build) stores it and does not read its body", flush=True)
    if relay.deployed:
        # The id A gave the frame at `seq` is the previous-entry hash A signed into its next entry.
        report["read_back"] = read_back(first, first["next_names"], "A (in the next entry it signed)")
        print(f"   read back: {report['read_back']}", flush=True)

    # 3. B waits at the entry and names the version it needs and its own.
    shown = wait("B to say needs_upgrade", lambda: needs_upgrade(b.node, b.database))
    this = wait("B to say its version", lambda: own_version(b.node, b.database))
    message = upgrade_message(newer, this)
    name = f"{stream['node_key']}:{a.device_id()}"
    expected = {"unknown": label, "stream": name, "seq": seq, "database_paused": True, "streams": 1, "needs": newer}
    require(shown == expected, f"B's needs_upgrade is {shown!r}, expected {expected!r}")
    readout = {"stream": name, "written_by": newer, "needs": newer}
    wait("B's readout to show A's stream", lambda: stream_versions(b.node, b.database, name) == readout)
    said = status_lines(b)
    lines = [line for line in said if line.startswith("Upgrade LastDB")]
    require(len(lines) == 1 and "needs_upgrade" in lines[0] and label in lines[0] and f"entry {seq}" in lines[0]
            and message in lines[0] and "the database is paused" in lines[0], f"lastdb status of B shows {lines!r}")
    versions = [line for line in said if line.startswith("LastDB versions") or line.startswith("  stream ")]
    require(any(f"this LastDB is {this}" in line for line in versions)
            and any(f"written by LastDB {newer}, needs LastDB {newer} or newer" in line for line in versions),
            f"lastdb status of B shows the versions {versions!r}")
    refusal = refused_write(b, [create(BETA, "local-b", "local")], label)
    require(message in refusal, f"the refusal of a local write does not say {message!r}: {refusal!r}")
    time.sleep(SETTLE_SECONDS)
    require(b.snapshot() == state, "B applied a record that A signed as one that needs a newer LastDB")
    require(needs_upgrade(b.node, b.database) == expected, "B's needs_upgrade changed while it waited")
    report.update(needs_upgrade=shown, this=this, status_line=lines[0], version_lines=versions,
                  write_refusal=refusal)
    print(f"3. B says needs_upgrade: {lines[0]}", flush=True)
    print("4. B's readout in lastdb status: " + " | ".join(line.strip() for line in versions), flush=True)
    print(f"5. B's local write is refused: {refusal}", flush=True)

    # 6. The same home on the build the entry needs reads on with no repair step.
    b.stop()
    start_on(b.node, args.proof_daemon)
    wait("B on the proof build to equal A", lambda: converged((a, b), after))
    wait("B on the proof build to stop saying needs_upgrade", lambda: needs_upgrade(b.node, b.database) is None)
    resumed_as = wait("B on the proof build to say its version", lambda: own_version(b.node, b.database))
    require(resumed_as == newer, f"the entry needed LastDB {newer}; the build that resumed is {resumed_as}")
    b.write([create(ALPHA, "resumed-b", "resumed")])
    expect(after, ALPHA, "resumed-b", "resumed")
    wait("A to hold what B wrote after it resumed", lambda: converged((a, b), after))
    report["resumed_records"] = len(after)
    print(f"6. B's home started on LastDB {resumed_as} (the proof build), applied everything with no other "
          f"command and equals A; a local write on B then succeeded and reached A ({len(after)} records)", flush=True)
    return report
