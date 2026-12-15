"""Pause and resume: a node keeps an entry it does not understand, waits at it, and reads on after an upgrade.

A newer LastDB may sign an entry of a label an older build does not know, or an entry of a known
label that says in its header that it needs a newer LastDB. The older build checks
the signature and the chain link, keeps the frame, applies nothing at or after it on that stream,
and says `needs_upgrade` with the unknown name and the version the entry needs. It writes no mark: the wait is recomputed each turn.
While the whole database waits, the device refuses every local write to it and signs nothing.
The same home, started on a build that knows the label, reads on and writes again with no repair step.

The proof runs real nodes of two builds of this revision against a reference relay. The proof build
has the cargo feature `proof-future-label`: it is one minor version above the normal build of the
same source, it knows one extra label and signs one entry of it when the file
`log-sync/<database>/proof-future-entry` asks, and it signs its record writes as ones that need its
own version once the file `log-sync/<database>/proof-raise-needs` asks. No release is built with
that feature. The normal build is the one a release ships.

Part `owner` (the entry is on a stream of the owner, so the whole database waits):

1. A (proof build) writes records. B (normal build) restores from the recovery phrase and holds them.
2. A signs one entry of the extra label, then writes more records. The relay (normal build) stores it.
3. B says `needs_upgrade` with the label, the stream and the sequence number, in `/api/status` and in
   `lastdb status`. B holds none of the records A wrote after the entry.
4. B's local read works. B's local write is refused with the error `needs_upgrade`, which names the
   label. B signs nothing: its spool, the relay and A hold no new entry from B.
5. B publishes no snapshot and sends no trim: a snapshot request and a sweep request are refused with
   the reason, and the relay holds no snapshot entry and got no trim.
6. B restarts with no relay in reach. It refuses a local write at once and still says `needs_upgrade`:
   the frame is in its home.
7. B's home starts on the proof build. With no other command it applies everything and equals A, and
   the status no longer says `needs_upgrade`. A local write on B succeeds and reaches A.

Part `member` (the entry is on a member's stream, so only that stream waits):

1. An owner and a writer V (normal build) and a writer W (proof build) share a database, on a relay
   of the normal build: a relay stores an entry of a kind it does not know from a member with a write
   grant, as it stores a direct entry.
2. W signs one entry of the extra label, then writes one more record.
3. The owner says `needs_upgrade` for W's stream, with `database_paused` false. It does not hold W's
   later record. It still applies V's writes, and its own local write succeeds (only a wait of the
   whole database refuses writes); V applies the owner's.
4. The owner's home starts on the proof build and holds W's later record with no other command.

Part `needs` (an entry of a label every build knows says it needs a newer LastDB):

1. A (proof build) writes records. B (normal build) restores from the recovery phrase and holds them.
2. A is asked to sign its record writes as a newer LastDB would, then writes records. The relay
   (normal build) stores them; its frame reader says they are of a known label and need A's version.
3. B says `needs_upgrade` with the label, the sequence number and the version the entry needs. The
   status line of `lastdb status` says "needs LastDB <that version> or newer; this is <B's version>".
4. B's readout shows A's stream with the version that wrote it and the version it needs, beside B's
   own version.
5. The refusal of a local write on B says the same two versions. B holds none of the records A wrote
   from that entry on.
6. B's home starts on the proof build, whose version is the one the entry needs. With no other command
   it applies everything and equals A, and a local write on B succeeds and reaches A.

With `--relay-url` in place of `--relay-bin` the same parts run against a relay this script does not start:
LastDB Cloud DEV (lastdb-infra runs it there), or a reference relay the workflow started. What the relay
stores is then read through its routes only (`pause_resume_relay.py`): the frame of the entry the nodes wait
at is read back and its id compared with the one its signer gave it. A node that makes a database connects
its account first (`cloud connect --dev`), as the daily DEV journey's publisher does. Step 5 of part
`owner` then reads that nothing was trimmed from the floors of the streams, as a deployed relay's request
log cannot be read. At the end the owner snapshots and sweeps, so the relay keeps only the newest snapshot.

This script starts programs, calls commands and compares what they print. It reads and writes no
format bytes and holds no definition of the format. The label comes from the proof build, which takes it
from the contract crate and writes it beside the entry it signed. What the relay stores is read by the
product's own frame reader (`entry_audit`), and what a node waits at is read from its status.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from personal_proof_nodes import (  # noqa: E402
    ALPHA, BETA, FIELDS, SCHEMAS, DeployedRelay, Device, Relay, converged, create, expect, wait)
from pause_resume_needs import prove_needs  # noqa: E402
from pause_resume_relay import keep_reading, read_back, sweep, watch  # noqa: E402
from pause_resume_steps import (  # noqa: E402
    SETTLE_SECONDS, ask_for_future_entry, audit, cli_text, needs_upgrade, own_version, refused_write, start_on,
    stream_last, unknown_on_relay, upgrade_message)
from personal_proof_deployed_trim import node_hex  # noqa: E402
from personal_proof_read import require_retained  # noqa: E402
from personal_proof_status import status_lines  # noqa: E402
from record_runs import definition, require, system_seed  # noqa: E402
from shared_proof_relay import enroll_publisher, signer  # noqa: E402

def served(args, relay, database, device, seq, signed_hash, whose):
    """On a relay read through its routes: the entry `seq` of `device`'s stream as the relay serves it is
    the frame its signer signed, byte for byte. A floor at or above `seq` means that entry was trimmed.
    Prints and returns the line that says so."""
    found = audit(args, relay)
    floor = next((one["floor"] for one in found["streams"]
                  if one["database_id"] == database and one["device_id"] == device), None)
    if floor is not None:
        require_retained(floor, seq, f"the frame at entry {seq}")
    held = [one for one in found["not_understood"]
            if one["database_id"] == database and one["device_id"] == device and one["seq"] == seq]
    require(len(held) == 1, f"the relay serves {held!r} at entry {seq}")
    line = read_back(held[0], signed_hash, whose)
    print(f"   read back: {line}", flush=True)
    return line


def prove_owner(args, relay, a, b):
    report, state = {}, {}
    phrase = a.init()
    a.start()
    # A deployed relay: A connects its account as the DEV journey's publisher does (a loopback relay needs none).
    enroll_publisher(a)
    watch(relay, a.database, [(a, node_hex(a))])
    for schema in SCHEMAS:
        system_seed(a.node, definition(schema, "Hash", FIELDS, description_prefix="Pause proof "))
    a.write([create(ALPHA, "before-1", "one"), create(ALPHA, "before-2", "one"), create(BETA, "before-3", "one")])
    for schema, key in ((ALPHA, "before-1"), (ALPHA, "before-2"), (BETA, "before-3")):
        expect(state, schema, key, "one")
    wait("A to upload", a.synced_up)
    b.restore(phrase)
    b.start()
    require(b.database == a.database, "B has another database than A")
    wait("B to hold what A wrote", lambda: converged((a, b), state))
    require(needs_upgrade(b.node, b.database) is None, "B says needs_upgrade before any unknown entry")
    print("1. A (proof build) wrote records; B (normal build) restored from the phrase and holds them", flush=True)

    # 2. A signs the entry of the extra label, then writes more.
    signed = ask_for_future_entry(a.node.home, a.database)
    seq, label = signed["writer_seq"], signed["label"]
    a.write([create(ALPHA, "after-1", "later"), create(BETA, "after-2", "later")])
    after = dict(state)
    expect(after, ALPHA, "after-1", "later")
    expect(after, BETA, "after-2", "later")
    wait("A to upload the entry and the later records", a.synced_up)
    stream = wait("the relay to hold the unknown entry and the entries after it",
                  lambda: unknown_on_relay(args, relay, a.database, a.device_id(), signed))
    report["unknown_entry"] = {"label": label, "seq": seq, "entry_hash": signed["entry_hash"],
                               "entries_of_a_after_it": stream["last"] - seq}
    print(f"2. A signed {label} at entry {seq} and wrote {stream['last'] - seq} entries after it; "
          "the relay (normal build) stores them", flush=True)
    if relay.deployed:
        report["read_back"] = served(args, relay, a.database, a.device_id(), seq, signed["entry_hash"],
                                     "A (the proof build)")

    # 3. B waits at the entry and says so.
    shown = wait("B to say needs_upgrade", lambda: needs_upgrade(b.node, b.database))
    # An entry of the extra label needs the proof build's version: the status names it.
    newer = shown.get("needs")
    message = upgrade_message(newer, wait("B to say its version", lambda: own_version(b.node, b.database)))
    expected = {"unknown": label, "stream": f"{stream['node_key']}:{a.device_id()}", "seq": seq,
                "database_paused": True, "streams": 1, "needs": newer}
    require(shown == expected, f"B's needs_upgrade is {shown!r}, expected {expected!r}")
    lines = [line for line in status_lines(b) if line.startswith("Upgrade LastDB")]
    require(len(lines) == 1 and "needs_upgrade" in lines[0] and label in lines[0] and f"entry {seq}" in lines[0]
            and message in lines[0] and "the database is paused" in lines[0], f"lastdb status of B shows {lines!r}")
    time.sleep(SETTLE_SECONDS)
    require(b.snapshot() == state, "B applied a record that A wrote after the unknown entry")
    require(needs_upgrade(b.node, b.database) == expected, "B's needs_upgrade changed while it waited")
    report["needs_upgrade"] = shown
    report["status_line"] = lines[0]
    print(f"3. B says needs_upgrade ({lines[0]}) and holds nothing A wrote after the entry", flush=True)

    # 4. Reads go on. A local write is refused with the named error, and B signs nothing.
    require(b.snapshot() == state, "B does not read its records while it waits")
    head, stored = b.spool_state()["head"], stream_last(args, relay, b.database, b.device_id())
    refusal = refused_write(b, [create(BETA, "local-b", "local")], label)
    require(message in refusal, f"the refusal of a local write does not say {message!r}: {refusal!r}")
    time.sleep(SETTLE_SECONDS)
    require(b.spool_state()["head"] == head, "B signed an entry for a write it refused")
    require(stream_last(args, relay, b.database, b.device_id()) == stored, "the relay holds a new entry from B")
    require(b.snapshot() == state, "B holds the record of a write it refused")
    require(a.snapshot() == after, "A holds a record that B wrote while it waited")
    report["write_refusal"] = refusal
    print(f"4. B's local read works; B's local write is refused ({refusal}); the relay and A hold no new "
          "entry from B", flush=True)

    # 5. No snapshot and no trim from B.
    code, said = cli_text(b, ["cloud", "snapshot", "--wait"])
    require(code != 0 and "Upgrade LastDB" in said and label in said, f"B's snapshot request: exit {code}: {said[-600:]}")
    code, swept = cli_text(b, ["cloud", "reclaim", "--wait"])
    require(code != 0 and "Upgrade LastDB" in swept and label in swept, f"B's sweep request: exit {code}: {swept[-600:]}")
    time.sleep(SETTLE_SECONDS)
    held = audit(args, relay)
    require(not held["snapshots"], f"the relay holds a snapshot entry: {held['snapshots']!r}")
    # A deployed relay's request log cannot be read: there, that no trim happened is read from the floors
    # alone, which `log/read` finds (an entry at or below the floor answers 410).
    trims = [] if relay.deployed else relay.requests_since(0, "log/trim")
    require(not trims, f"the relay got a trim: {trims!r}")
    floors = {one["device_id"]: one["floor"] for one in held["streams"]}
    require(not any(floors.values()), f"a stream of the relay was trimmed: {floors!r}")
    report["refused"] = {"snapshot": said.strip().splitlines()[-1], "sweep": swept.strip().splitlines()[-1]}
    report["relay"] = {"snapshot_entries": 0, "streams": len(held["streams"]), "floors": floors,
                       **({} if relay.deployed else {"trim_requests": 0})}
    print("5. B refused a snapshot request and a sweep request with the reason; the relay holds no snapshot "
          + ("entry and no stream of it was trimmed (every floor is 0, read through log/read)" if relay.deployed
             else "entry and got no trim"), flush=True)

    # 6. The frame is in B's home: with no relay in reach, B still says where it waits.
    b.point_at(DeployedRelay.OFFLINE_URL)
    refused_write(b, [create(BETA, "local-b-offline", "local")], label)
    offline = wait("B to say needs_upgrade with no relay in reach", lambda: needs_upgrade(b.node, b.database))
    require(offline == expected, f"B with no relay says {offline!r}")
    print("6. B restarted with no relay in reach, refused a local write at once and still says needs_upgrade: "
          "the frame is in its home", flush=True)

    # 7. The same home on the proof build reads on with no repair step.
    b.stop()
    b.node.environment["LASTDB_RELAY_URL"] = relay.url
    start_on(b.node, args.proof_daemon)
    wait("B on the proof build to equal A", lambda: converged((a, b), after))
    wait("B on the proof build to stop saying needs_upgrade", lambda: needs_upgrade(b.node, b.database) is None)
    require(not [line for line in status_lines(b) if line.startswith("Upgrade LastDB")],
            "lastdb status of B still says Upgrade LastDB on the proof build")
    resumed_as = wait("B on the proof build to say its version", lambda: own_version(b.node, b.database))
    require(resumed_as == newer, f"the entry needed LastDB {newer}; the build that resumed is {resumed_as}")
    b.write([create(ALPHA, "resumed-b", "resumed")])
    expect(after, ALPHA, "resumed-b", "resumed")
    wait("A to hold what B wrote after it resumed", lambda: converged((a, b), after))
    report["resumed_records"] = len(after)
    print(f"7. B's home started on the proof build, applied everything with no other command and equals A; "
          f"a local write on B then succeeded and reached A ({len(after)} records)", flush=True)
    return report


def prove_member(args, relay, out):
    from shared_database_proof import Member, SCHEMA, converge
    from shared_database_proof import definition as shared_definition
    from shared_proof_write import plain

    def applied(result):
        status, reply = result
        require(status == 200 and reply.get("status") == "applied", f"direct write: HTTP {status} {reply!r}")

    def join(owner, member, role):
        member.db = owner.db
        owner.act(action="grant", database=owner.db, grantee=member.key, role=role)
        member.act(action="accept", link=owner.act(action="share_link", database=owner.db)["link"])
        wait(f"{member.name} to read the owner's seed", lambda: member.row("seed"))

    def member(name, daemon):
        return Member(name, SimpleNamespace(cli=args.cli, relay_url=relay.url, daemon=daemon, revision=args.revision), out)

    owner, v, w = member("publisher-org", args.daemon), member("writer-v", args.daemon), member("writer-w", args.proof_daemon)
    nodes = (owner, v, w)
    reading = ExitStack()
    try:
        for node in nodes:
            node.start()
        # A deployed relay: the owner connects its account as the DEV journey's publisher does.
        enroll_publisher(owner)
        owner.db = owner.act(action="create", name="organization")["database"]["id"]
        schema = shared_definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Pause proof ")
        schema.pop("source", None)
        owner.act(action="declare_schema", database=owner.db, schema=schema)
        applied(plain(owner, "seed", "owner", owner.db))
        join(owner, v, "write")
        join(owner, w, "write")
        applied(plain(w, "w-before", "before", w.db))
        converge((owner, v), "w-before", "before", w.key, w.key)
        watch(relay, owner.db, [(signer(w, owner.db), w.key)])
        reading.enter_context(keep_reading(relay, [lambda node=node: node.row("seed") for node in nodes]))
        print("1. an owner and a writer V (normal build) and a writer W (proof build) share a database", flush=True)

        signed = ask_for_future_entry(w.node.home, w.db)
        seq, label = signed["writer_seq"], signed["label"]
        applied(plain(w, "w-after", "after the unknown entry", w.db))
        device = (w.node.home / "log-sync" / "device-id").read_text().strip()
        stream = wait("the relay to hold W's unknown entry and the one after it",
                      lambda: unknown_on_relay(args, relay, owner.db, device, signed))
        require(stream["node_key"] == w.key, f"the unknown entry is on a stream of {stream['node_key']}, not of W")
        print(f"2. W signed {label} at entry {seq} of its stream and wrote one more record; the relay "
              "(normal build) stores them", flush=True)
        read = (served(args, relay, owner.db, device, seq, signed["entry_hash"], "W (the proof build)")
                if relay.deployed else None)

        shown = wait("the owner to say needs_upgrade for W's stream", lambda: needs_upgrade(owner.node, owner.db))
        newer = shown.get("needs")
        upgrade_message(newer, wait("the owner to say its version", lambda: own_version(owner.node, owner.db)))
        expected = {"unknown": label, "stream": f"{w.key}:{device}", "seq": seq, "database_paused": False,
                    "streams": 1, "needs": newer}
        require(shown == expected, f"the owner's needs_upgrade is {shown!r}, expected {expected!r}")
        applied(plain(v, "v-during", "from V", v.db))
        converge((owner,), "v-during", "from V", v.key, v.key)
        applied(plain(owner, "o-during", "from the owner", owner.db))
        converge((v,), "o-during", "from the owner", owner.key, owner.key)
        time.sleep(SETTLE_SECONDS)
        require(owner.row("w-after") is None and v.row("w-after") is None,
                "a normal build applied W's record from after the unknown entry")
        require(needs_upgrade(owner.node, owner.db) == expected, "the owner's needs_upgrade changed while W's stream waited")
        print("3. the owner says needs_upgrade for W's stream only (database_paused false), does not hold W's "
              "later record, and still applied V's write; the owner's local write succeeded and V applied it",
              flush=True)

        owner.node.stop()
        start_on(owner.node, args.proof_daemon)
        converge((owner,), "w-after", "after the unknown entry", w.key, w.key)
        wait("the owner on the proof build to stop saying needs_upgrade",
             lambda: needs_upgrade(owner.node, owner.db) is None)
        resumed_as = wait("the owner on the proof build to say its version", lambda: own_version(owner.node, owner.db))
        require(resumed_as == newer, f"the entry needed LastDB {newer}; the build that resumed is {resumed_as}")
        print("4. the owner's home started on the proof build and holds W's later record with no other command",
              flush=True)
        found = {"unknown_entry": {"label": label, "seq": seq, "entry_hash": signed["entry_hash"]},
                 "needs_upgrade": shown}
        if relay.deployed:
            found["read_back"] = read
            sweep(owner, owner.db)
        return found
    except Exception:
        for node in nodes:
            print(f"{node.name} needs_upgrade: {needs_upgrade(node.node, owner.db) if owner.db else None!r}", file=sys.stderr)
            path = node.out / "node.log"
            log = path.read_text().splitlines() if path.is_file() else []
            print(f"{node.name} log (last 25 warnings):", file=sys.stderr)
            print("\n".join([line for line in log if "WARN" in line or "ERROR" in line][-25:]), file=sys.stderr)
        raise
    finally:
        reading.close()
        for node in nodes:
            try:
                node.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{node.name}: cleanup failed: {error}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "proof-daemon", "entry-audit", "revision"):
        parser.add_argument(f"--{name}", required=True)
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--relay-bin", help="run a reference_relay of this binary and read its disk")
    where.add_argument("--relay-url", help="use the relay at this origin (LastDB Cloud DEV, or a relay the "
                       "workflow started) and read what it stores through its routes only")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--part", required=True, choices=("owner", "member", "needs"))
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("this product operation requires an isolated CI runner")
    args.output.mkdir(parents=True, exist_ok=True)
    devices = []
    relay = DeployedRelay(args.relay_url) if args.relay_url else Relay(Path(args.relay_bin), args.output)
    if not relay.deployed:
        relay.start()
    try:
        if args.part in ("owner", "needs"):
            a = Device("device-a", SimpleNamespace(daemon=args.proof_daemon, cli=args.cli, revision=args.revision),
                       args.output, relay)
            b = Device("device-b", SimpleNamespace(daemon=args.daemon, cli=args.cli, revision=args.revision),
                       args.output, relay)
            devices = [a, b]
            with keep_reading(relay, [a.snapshot, b.snapshot]):
                report = (prove_owner if args.part == "owner" else prove_needs)(args, relay, a, b)
        else:
            report = prove_member(args, relay, args.output)
        (args.output / "summary.json").write_text(json.dumps(report, indent=2))
        where = f"the relay at {relay.url}, read through its routes" if relay.deployed else "a reference relay"
        print(f"Pause and resume proof passed (part {args.part}, against {where})", flush=True)
        if relay.deployed and devices:
            sweep(devices[0])
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        print(f"FAILED: {error}", file=sys.stderr)
        for device in devices:
            print(f"{device.name}:", file=sys.stderr)
            print("\n".join(device.entries()), file=sys.stderr)
            print("\n".join(device.warnings()), file=sys.stderr)
        raise SystemExit(1) from error
    finally:
        for device in devices:
            try:
                device.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{device.name}: cleanup failed: {error}", file=sys.stderr)
        if not relay.deployed:
            relay.stop()


if __name__ == "__main__":
    main()
