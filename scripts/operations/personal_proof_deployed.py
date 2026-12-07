"""The personal database proof against a deployed relay (the LastDB Cloud DEV relay), with a fresh identity.

`personal_database_proof.py --relay-url` runs this instead of the reference relay scenarios. The
identity is new on every run: `admin backup init` makes a seed offline, the personal database id
and the node key come from it, and the relay bills the account that the node key derives. No
account, API key or secret is involved. Each run therefore writes to a personal database of its
own and restores nothing of an earlier run.

What runs: A writes singles, batches, an alternate key and a file in three schemas, and reports the
contract revision the relay names (`personal_proof_revision.py`); B restores
from the phrase alone and equals A; A and B edit one record apart (both offline, in both orders
of syncing) and converge by edit time; A snapshots and writes more; C restores from the phrase
alone, installs the snapshot and replays only the tail; C and A exchange writes; a snapshot of a
device that forgot its last one uploads only the files the relay does not list; D restores from the
newest snapshot; rounds of overwrites and snapshots leave the relay with exactly the newest snapshot,
the entries after it and the files they name (`personal_proof_reclaim.py`). What does not run is in
`SKIPPED`, with the reason: each needs the relay process.
"""
import hashlib
import json
import os
import time

from personal_proof_nodes import (
    ALPHA, BETA, ENVELOPE_OVERHEAD, FIELDS, FILE_MARK, GAMMA, NAME_MARK, SCHEMAS, DeployedRelay, converged,
    create, delete, expect, replace, wait)
from personal_proof_deployed_trim import after_trim, before_trim, node_hex
from personal_proof_blobs import list_blobs
from personal_proof_reclaim import cloud_rounds
from personal_proof_reconcile import reconcile_deployed
from personal_proof_revision import shows_revision
from personal_proof_snapshot import last_record, views, write_after
from personal_proof_status import swept
from personal_proof_steps import GAMMA_FIELDS, gamma_body, gamma_create, gamma_replace, gamma_view
from record_runs import BY_GROUP, definition, require, system_seed

SYNC_SECONDS = 300
# 24 writes of 40,000 characters: about the size of the brain's long text chunks.
LARGE_WRITES = 24
LARGE_TEXT_BYTES = 40_000
SKIPPED = (
    ("relay request log: idle turns read no entry, a restore reads only the tail by count of relay reads",
     "the deployed relay has no request log we can read; the tail is checked by the restore report"),
    ("reads of a restored home with the relay stopped", "the relay cannot be stopped"),
    ("the relay holds one signed entry for each write, by listing its files",
     "the relay's storage cannot be listed; the spool, the confirmed position and a restore are checked instead"),
    ("no key, value, schema name or marker in any byte the relay stored", "the relay's stored bytes cannot be read"),
    ("the floors of the streams and the publisher's quota counter after a trim and a sweep",
     "the relay's storage and the account's counter cannot be read; the snapshots of this run call `log/trim` and "
     "`blob/drop`, what the relay then holds is asked through `log/read` and `blob/list`, and the restores that "
     "follow are checked"),
    ("restore by full replay from a relay copy with no snapshot", "the relay cannot be copied"),
    ("a restore killed at several points", "kept to the reference relay run: it adds nothing about the relay"),
    ("a deleted record stays deleted when an older edit arrives after", "kept to the reference relay run"),
    ("a 429 that says try again is tried again", "the deployed relay cannot be told to refuse a request"),
    ("a slow upload completes and a stalled one fails", "the deployed relay cannot be told to read slowly or to stop"),
    ("a closed upload connection is retried and a 400 is not", "the deployed relay cannot be told to close a connection"),
    ("kill -9 under write load and the scale run", "kept to the reference relay run: too much data for a shared DEV relay"),
)


def seconds_since(start):
    return round(time.monotonic() - start, 2)


def folders_of(devices):
    found = {}
    for device in devices:
        found[device.name] = device.out / "file-dir"
        found[device.name].mkdir(mode=0o700, exist_ok=True)
    return found


# 1. A writes ------------------------------------------------------------------------------

def a_writes(relay, a, state, out):
    """Singles, batches, an alternate key and a file in three schemas. Returns what A must read and the timings."""
    started = time.monotonic()
    for schema in SCHEMAS:
        system_seed(a.node, definition(schema, "Hash", FIELDS, description_prefix="Personal proof "))
    system_seed(a.node, definition(GAMMA, "Hash", GAMMA_FIELDS, description_prefix="Personal proof ", field_keys=BY_GROUP))
    for call in ([create(ALPHA, "a1", "one")], [create(ALPHA, "a2", "one")],
                 [create(ALPHA, "b1", "base"), create(ALPHA, "b2", "base"), create(ALPHA, "b3", "base"),
                  create(BETA, "c1", "one")]):
        a.write(call)
    for batch in range(3):
        keys = [f"bulk-{batch}-{n}" for n in range(100)]
        a.write([create(ALPHA, key, "bulk") for key in keys])
        for key in keys:
            expect(state, ALPHA, key, "bulk")
    # Large entries, one write each, made while A is cut off from the relay so they wait in the
    # spool and go up together: one upload then carries far more than 350,000 bytes (the LastDB Cloud
    # relay refused any such request until 2026-11-25), and a restore reads them back in pages.
    wait("A to upload what it wrote", a.synced_up, seconds=SYNC_SECONDS)
    a.point_at(relay.OFFLINE_URL)
    for n in range(LARGE_WRITES):
        text = os.urandom(LARGE_TEXT_BYTES // 2).hex()
        a.write([create(ALPHA, f"large-{n}", text)])
        expect(state, ALPHA, f"large-{n}", text)
    pending = a.spool_bytes()[1]
    require(pending > 350_000, f"A holds {pending} unsent bytes, expected more than one old request cap")
    a.point_at(relay.url)
    wait("A to upload the large entries", a.synced_up, seconds=SYNC_SECONDS)
    a.change([replace(ALPHA, "a1", "two")])
    a.change([delete(ALPHA, "a2")])
    for key, text in (("a1", "two"), ("b1", "base"), ("b2", "base"), ("b3", "base")):
        expect(state, ALPHA, key, text)
    expect(state, BETA, "c1", "one")
    content = FILE_MARK.encode() + os.urandom(200_000)
    source = out / "source-files"
    source.mkdir(mode=0o700)
    (source / "attachment.bin").write_bytes(content)
    a.write([gamma_create("g1", "grp-x", "g1-one")])
    a.write([gamma_create("g2", "grp-x", "g2-one"), gamma_create("g3", "grp-y", "g3-one")])
    attached = {"path": str(source / "attachment.bin"), "name": f"{NAME_MARK}.bin", "media_type": "application/x-proof"}
    a.write([gamma_create("f1", "grp-f", "f1-one", file=attached)])
    a.change([gamma_replace("g1", "grp-y", "g1-two")])
    a.change([{"schema": GAMMA, "op": "delete", "key": {"hash": "g3"}}])
    a.change([gamma_replace("f1", "grp-f", "f1-two")])
    expected = {
        "groups": {"grp-x": ["g2"], "grp-y": ["g1"], "grp-f": ["f1"]},
        "records": {"g1": gamma_body("g1", "grp-y", "g1-two"), "g2": gamma_body("g2", "grp-x", "g2-one"),
                    "g3": None, "f1": gamma_body("f1", "grp-f", "f1-two")},
        "file": {"name": f"{NAME_MARK}.bin", "media_type": "application/x-proof", "size": len(content),
                 "sha256": hashlib.sha256(content).hexdigest()},
    }
    require(a.snapshot() == state, "A does not hold what it wrote")
    written = seconds_since(started)
    drained = time.monotonic()
    wait("A to upload every entry", a.synced_up, seconds=SYNC_SECONDS)
    signed = a.spool_state()["head"]
    require(a.checkpoint()["writer_seq"] == signed, f"A confirmed {a.checkpoint()!r}, expected {signed}")
    require(a.spool_bytes()[1] == 0, "A's spool still holds entries after the relay confirmed them")
    print(f"1. A wrote {signed} signed entries (three schemas, an alternate key, a {len(content)} byte file); the "
          f"relay confirmed every one {seconds_since(drained)}s after the last write", flush=True)
    return expected, {"entries": signed, "write_seconds": written, "first_sync_seconds": seconds_since(drained),
                      "file_blob_bytes": len(content) + ENVELOPE_OVERHEAD}


# 2. B from the phrase ---------------------------------------------------------------------

def b_restores(a, b, phrase, state, expected, folders, signed):
    started = time.monotonic()
    restored = b.restore(phrase)
    seconds = seconds_since(started)
    require(restored["devices"] == 1 and restored["replayed"] == signed and restored["snapshot"] is None,
            f"B restore: {restored!r}, expected 1 device and {signed} entries")
    b.start()
    require(b.database == a.database, "B has another personal database id than A")
    wait("B to hold every record", lambda: views((b,), state, folders, expected), seconds=SYNC_SECONDS)
    print(f"2. B restored from the phrase alone in {seconds}s: 1 device stream, {signed} entries replayed, every "
          "record, alternate key and the file", flush=True)
    return {"restore_seconds": seconds, "report": {k: restored[k] for k in ("devices", "replayed", "peak_memory_bytes")}}


# 3. Edit apart ----------------------------------------------------------------------------

def edit_apart(relay, a, b, state):
    """A edits earlier and B later, both cut off from the relay. They converge on B's edit in both orders of syncing."""
    outcomes = {}
    for key, label, first, other in (("order-first", "earlier edit syncs first", a, b),
                                     ("order-last", "earlier edit syncs last", b, a)):
        a.write([create(ALPHA, key, "base")])
        expect(state, ALPHA, key, "base")
        wait("B to hold the base", lambda: converged((b,), state), seconds=SYNC_SECONDS)
        for device in (a, b):
            device.point_at(relay.OFFLINE_URL)
        a.change([replace(ALPHA, key, "from-A-earlier")])
        time.sleep(1.5)
        b.change([replace(ALPHA, key, "from-B-later")])
        first.point_at(relay.url)
        wait(f"{first.name} to upload", first.synced_up, seconds=SYNC_SECONDS)
        other.point_at(relay.url)
        wait(f"{other.name} to upload", other.synced_up, seconds=SYNC_SECONDS)
        expect(state, ALPHA, key, "from-B-later")
        wait(f"both to hold the later edit ({label})", lambda: converged((a, b), state), seconds=SYNC_SECONDS)
        outcomes[label] = "from-B-later"
    print("3. A and B edited one record apart, cut off from the relay: the later edit won whichever device synced "
          "first", flush=True)
    return outcomes


# 4. Snapshot and the tail -----------------------------------------------------------------

def snapshot_then_tail(relay, a, b, state, expected, folders):
    """A snapshots, then writes more in all three schemas. Returns the snapshot report and the entries after it.

    The snapshot drops the entries it covers from the relay, so B reads up to the cut first. Two early
    entries of A are read before it, and repeated after it.
    """
    wait("A and B to upload", lambda: a.synced_up() and b.synced_up(), seconds=SYNC_SECONDS)
    wait("A and B to hold what the other wrote", lambda: converged((a, b), state), seconds=SYNC_SECONDS)
    # Equal records do not show that B read A's last entry: in step 3 B's own later edit wins
    # whether or not B has read A's. A snapshot of A then trims that entry, B's next read lands
    # below the floor, and B restarts in place to catch up (by design) while this proof calls
    # it. A fence written last by A and held by B shows that B read A's stream to its head.
    a.write([create(ALPHA, "fence-before-snapshot", "A")])
    expect(state, ALPHA, "fence-before-snapshot", "A")
    wait("A to upload the fence", a.synced_up, seconds=SYNC_SECONDS)
    wait("B to hold the fence", lambda: converged((b,), state), seconds=SYNC_SECONDS)
    early = before_trim(relay, a)
    started = time.monotonic()
    first = a.snapshot_now()
    snapshot_seconds = seconds_since(started)
    require(first["snapshot_seq"] == 1 and first["uploaded_files"] == first["files"] and first["files"] >= 5,
            f"first snapshot: {first!r}")
    swept(a, 1, seconds=SYNC_SECONDS)
    trimmed = after_trim(relay, a, early)
    at_snapshot = a.spool_state()["head"]
    manifest = len(json.dumps(last_record(a)["manifest"], separators=(",", ":")))
    write_after(a, state, expected)
    require(gamma_view(a, folders[a.name]) == expected, "A does not read what it wrote after the snapshot")
    wait("A to upload the writes after the snapshot", a.synced_up, seconds=SYNC_SECONDS)
    tail = a.spool_state()["head"] - at_snapshot
    wait("B to hold them", lambda: views((b,), state, folders, expected), seconds=SYNC_SECONDS)
    print(f"4. A snapshotted ({first['files']} files, {first['snapshot_bytes']} bytes, capture {first['capture_ms']} ms, "
          f"upload {first['upload_ms']} ms, {snapshot_seconds}s with the wait) and wrote {tail} more entries", flush=True)
    return first, tail, {"snapshot_wall_seconds": snapshot_seconds, "manifest_bytes": manifest, "after_trim": trimmed}


# 5. C restores from the snapshot ----------------------------------------------------------

def c_restores(a, b, c, phrase, state, expected, folders, tail):
    started = time.monotonic()
    restored = c.restore(phrase)
    seconds = seconds_since(started)
    snapshot = restored["snapshot"]
    require(snapshot and snapshot["snapshot_seq"] == 1, f"C restore: {restored!r}")
    require(restored["replayed"] == tail, f"C replayed {restored['replayed']} entries, the tail is {tail}")
    require(restored["devices"] >= 2, f"C found {restored['devices']} device streams, expected the streams of A and B")
    c.start()
    wait("C to equal A and B", lambda: views((a, b, c), state, folders, expected), seconds=SYNC_SECONDS)
    for schema in SCHEMAS:
        require(c.records(schema) == a.records(schema) == b.records(schema), f"{schema} differs")
    print(f"5. C restored from the phrase alone in {seconds}s: installed the snapshot (seq 1, {snapshot['files']} "
          f"files), replayed {tail} entries, {restored['devices']} device streams listed; equals A and B, "
          "alternate keys and file bytes included", flush=True)
    return {"restore_seconds": seconds, "snapshot": snapshot, "replayed": restored["replayed"],
            "devices": restored["devices"], "peak_memory_bytes": restored["peak_memory_bytes"]}


def exchange(a, c, state):
    """A write of the restored device reaches A, and a write of A reaches it."""
    c.write([create(ALPHA, "from-c", "restored-device")])
    expect(state, ALPHA, "from-c", "restored-device")
    wait("A to receive the write of C", lambda: converged((a,), state), seconds=SYNC_SECONDS)
    a.write([create(BETA, "from-a", "after-restore")])
    expect(state, BETA, "from-a", "after-restore")
    wait("C to receive the write of A", lambda: converged((c,), state), seconds=SYNC_SECONDS)
    wait("C to upload", c.synced_up, seconds=SYNC_SECONDS)
    print("6. C wrote and A received it; A wrote and C received it", flush=True)


# 7. A snapshot of a device that forgot its last one ----------------------------------------

def snapshot_again(relay, a, others, d, phrase, state, expected, folders):
    """An incremental snapshot, then one by a device that has forgotten its last snapshot.

    The node asks the relay what it holds (`blob/list`) and uploads only what is missing, so the snapshot that
    follows a lost `snapshot-last.json` uploads exactly the files the relay did not list. (A snapshot seals the
    files that records hold by path into a copy of the file store of its own, so those files are new each
    time.) Each snapshot replaces the one before on the relay.
    """
    wait("A to upload", a.synced_up, seconds=SYNC_SECONDS)
    # Every running device reads up to the cut: the snapshot drops what it covers.
    wait("B and C to hold what A wrote", lambda: views(others, state, folders, expected), seconds=SYNC_SECONDS)
    second = a.snapshot_now()
    require(second["snapshot_seq"] == 2, f"second snapshot: {second!r}")
    swept(a, 2, seconds=SYNC_SECONDS)
    (a.log_dir() / "snapshot-last.json").unlink()
    listed = list_blobs(relay, a, node_hex(a))
    third = a.snapshot_now()
    lacked = [file for file in last_record(a)["manifest"]["files"] if listed.get(file["sha256"]) != file["bytes"]]
    require(third["snapshot_seq"] == 3 and third["files"] == second["files"] and third["uploaded_files"] < third["files"]
            and third["uploaded_files"] == len(lacked) and third["uploaded_bytes"] == sum(file["bytes"] for file in lacked),
            f"the snapshot of a device that forgot its last one: {third!r}; the relay lacked {len(lacked)} of its files")
    swept(a, 3, seconds=SYNC_SECONDS)
    started = time.monotonic()
    restored = d.restore(phrase)
    seconds = seconds_since(started)
    require(restored["snapshot"]["snapshot_seq"] == 3 and restored["replayed"] == 0, f"D restore: {restored!r}")
    require(restored["devices"] >= 3, f"D found {restored['devices']} device streams, expected A, B and C")
    d.start()
    wait("D to equal A", lambda: views((d,), state, folders, expected), seconds=SYNC_SECONDS)
    print(f"7. a snapshot by a device that forgot its last one uploaded {third['uploaded_files']} of its {third['files']} "
          f"files, exactly the ones the relay did not list; D restored from snapshot 3 in {seconds}s, replayed nothing, "
          f"{restored['devices']} device streams listed", flush=True)
    return second, third, {"restore_seconds": seconds, "devices": restored["devices"]}


# Run --------------------------------------------------------------------------------------

def prove_deployed(relay, devices, out, entry_audit):
    """Run every step against `relay`. Returns the report that `render` turns into the job summary."""
    a, b, c, d = devices
    require(isinstance(relay, DeployedRelay), "this proof runs against a deployed relay")
    report = {"relay": relay.url, "steps": []}
    state = {}

    def step(name, function, *arguments):
        started = time.monotonic()
        result = function(*arguments)
        report["steps"].append({"step": name, "seconds": seconds_since(started)})
        return result

    phrase = a.init()
    a.start()
    # For an owner who has not written anywhere, the relay answers 403 to a list of the streams. That is an empty relay.
    time.sleep(6)
    require("personal database sync failed" not in "\n".join(a.warnings(all_lines=True)),
            "A's first turns with an empty relay failed")
    folders = folders_of(devices)
    expected, report["a_writes"] = step("A writes", a_writes, relay, a, state, out)
    signed = report["a_writes"]["entries"]
    report["relay_revision"] = step("A reports the relay's contract revision", shows_revision, relay, a)
    report["b_restore"] = step("B restores from the phrase", b_restores, a, b, phrase, state, expected, folders, signed)
    report["edit_apart"] = step("edit apart, both orders", edit_apart, relay, a, b, state)
    first, tail, extra = step("snapshot and tail", snapshot_then_tail, relay, a, b, state, expected, folders)
    report["snapshot"] = {**first, **extra, "tail_entries": tail}
    report["c_restore"] = step("C restores from the snapshot", c_restores, a, b, c, phrase, state, expected, folders, tail)
    step("C and A exchange writes", exchange, a, c, state)
    second, third, report["d_restore"] = step("snapshot again, D restores", snapshot_again, relay, a, (b, c), d, phrase, state,
                                              expected, folders)
    report["second_snapshot"], report["third_snapshot"] = second, third
    report["cloud"] = step("the cloud does not grow beyond the local store", cloud_rounds, relay, a, [b, c, d], phrase, out)
    reconciled = step("reconcile the relay with the accounts", reconcile_deployed, relay, a, [a, b, c, d], entry_audit)
    report["reconcile"] = reconciled
    # What the LastDB Cloud audit reads (exemem-infra): the database, who publishes it, the account the relay bills,
    # the streams as the nodes hold them, and what the nodes say they put there.
    report["database_id"] = reconciled["database_id"]
    report["publisher_node_key"] = reconciled["publisher_node_key"]
    report["account_id"] = reconciled["account_id"]
    report["streams"] = [{"device_id": device_id, "head_seq": item["head"], "head_hash": item["head_hash"]}
                         for device_id, item in sorted(reconciled["streams"].items())]
    accounts = reconciled["accounts"]
    report["usage"] = {field: accounts[field] for field in
                       ("entries", "entry_bytes", "blobs", "blob_bytes", "released_entries", "released_bytes",
                        "released_blobs", "released_blob_bytes")}
    report["entries_signed"] = sum((device.spool_state() or {"head": 0})["head"] for device in (a, b, c, d))
    report["skipped"] = [{"step": name, "reason": reason} for name, reason in SKIPPED]
    (out / "summary.json").write_text(json.dumps(report, indent=2))
    return report


def render(report):
    """The job summary, in Markdown: what ran, what was skipped and why, timings and bytes."""
    snap, a, c, usage, cloud = report["snapshot"], report["a_writes"], report["c_restore"], report["usage"], report["cloud"]
    lines = ["## Personal database on the deployed LastDB Cloud DEV relay", "",
             "A fresh identity for this run (seed made offline, no account or secret). Relay origin: configured LastDB Cloud DEV relay.",
             "", "### Ran", "", "The relay cannot be stopped, so the edit-apart step cuts a device off by restarting it with an "
             "unreachable relay address.", "", "| Step | Seconds |", "|---|---|"]
    lines += [f"| {item['step']} | {item['seconds']} |" for item in report["steps"]]
    lines += ["", "### Skipped (each needs the relay process or its disk)", "", "| Step | Reason |", "|---|---|"]
    lines += [f"| {item['step']} | {item['reason']} |" for item in report["skipped"]]
    lines += ["", "### Timings", "",
              f"- First sync: {a['entries']} entries written in {a['write_seconds']}s, the relay confirmed the last "
              f"{a['first_sync_seconds']}s after the final write.",
              f"- Snapshot: capture {snap['capture_ms']} ms, upload {snap['upload_ms']} ms, "
              f"{snap['snapshot_wall_seconds']}s from request to named ({snap['files']} files, {snap['snapshot_bytes']} bytes).",
              f"- Restore from entries alone (B): {report['b_restore']['restore_seconds']}s.",
              f"- Restore from the snapshot (C): {c['restore_seconds']}s, {c['replayed']} entries replayed, snapshot download "
              f"{c['snapshot'].get('download_ms')} ms.",
              f"- Restore from snapshot 3 (D): {report['d_restore']['restore_seconds']}s.", "",
              "### Held on the relay (one snapshot, the entries after it and the files they name)", "",
              f"- After the last round of overwrites and snapshots: {cloud['last']['relay_files']} stored files, "
              f"{cloud['last']['relay_file_bytes']} bytes, and {cloud['last']['relay_entries']} entries "
              f"({cloud['last']['relay_entry_bytes']} bytes); the local store of A: {cloud['last']['local_bytes']} bytes.",
              f"- From round 1 to round {len(cloud['rounds'])} the relay went from {cloud['rounds'][0]['relay_bytes']} to "
              f"{cloud['rounds'][-1]['relay_bytes']} bytes with data of the same size; the sweeps released "
              f"{usage['released_blobs']} files ({usage['released_blob_bytes']} bytes).",
              "", "### What the nodes say they put on the relay (for LastDB Cloud's own audit)", "",
              f"- Database `{report['database_id']}`, publisher node key `{report['publisher_node_key']}`, billed account "
              f"`{report['account_id']}`.",
              f"- Entries put: {usage['entries']} ({usage['entry_bytes']} bytes, the JSON of each entry as sent); released by trims: "
              f"{usage['released_entries']} entries ({usage['released_bytes']} bytes).",
              f"- Blobs put: {usage['blobs']} ({usage['blob_bytes']} bytes), counted when committed; released by sweeps: "
              f"{usage['released_blobs']} ({usage['released_blob_bytes']} bytes).",
              f"- Streams: " + ", ".join(f"`{item['device_id'][:8]}` head {item['head_seq']}" for item in report["streams"]) + ".",
              "- This is what these four devices put and the relay accepted, not what the account is billed: the entries of "
              "a device that is not in this run are not in it.",
              f"- Read back from the relay: {report['reconcile']['entries_on_the_relay']} entries, "
              f"{report['reconcile']['entry_bytes_read_back']} bytes in our JSON form (equal to the account: "
              f"{report['reconcile']['entry_bytes_match']}); the files of snapshot {report['reconcile']['newest_snapshot_seq']} "
              f"and of retained entries downloaded and hashed ({report['reconcile']['downloaded_bytes']} bytes).", ""]
    return "\n".join(lines)
