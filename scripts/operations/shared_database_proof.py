#!/usr/bin/env python3
"""Shared database proposals across real nodes and the reference relay.

One publisher and three member nodes (A and B hold `write`, C holds `read`) run
as real `lastdbd` processes. Each syncs through the relay at --relay-url. The
proof follows the People "direct" recipe:

1. The publisher creates a whole-database share, declares a schema, writes a
   seed record, and grants A write, B write, and C read. B signs nothing yet.
2. A /v1/write to the received database is refused with 403.
3. A proposes a create: `published`, on every node, created and updated by A.
4. A and B both create one new key: one `published`, the other `not_accepted`
   (the publisher's decline path). C restarts and still holds what it held.
5. Grants only add: the publisher grants A and B `submit`, and their short `write`
   grants end. B's replace of A's record ends `not_accepted`; A's own, `published`.
6. A second publisher device joins by `databaseId`. A keyed create is born and retries to one id.
   Both publisher devices then create one key at the same time, before either sees the
   other's write. Every node ends with one record and the same creator, whatever the order
   in which the two entries reached it. The two devices share the publisher key, so the
   step proves agreement on one creator, not a choice between two different writers.
7. Data and schema entries on disk and on the relay are sealed. The relay is read through its
   routes (every entry the writers hold, every stored file), and with --relay-data also on disk.
8. The publisher takes the one snapshot of the database and sweeps the relay. Member C, stopped
   before the sweep, a third publisher device and a new member D catch up from the snapshot when
   their nodes start, read on, and converge; D then proposes. Member A and the second publisher
   device then start behind with one unsent entry each and keep their own streams
   (`shared_proof_restore.py`).
9. Cleanup, as the personal proof leaves a relay: the publisher snapshots and sweeps both databases
   of the run, and the relay then holds exactly the newest snapshot of each, the entries after it and
   the files they name (`shared_proof_relay.py`).

--relay-url may be a deployed relay (CI: the Exemem DEV relay). Every node makes a fresh identity, so a
run writes to databases of its own. Without --relay-data the relay's disk is not read: step 7 reads the
relay through its routes alone, and a failure lists no relay entries.

A failure prints every proposal status and the entries the relay holds for the database.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import types
import uuid

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.node import Node  # noqa: E402
from harness import send_unix_request  # noqa: E402
from record_runs import definition, held, require  # noqa: E402
import v1_records as v1  # noqa: E402
from shared_proof_steps import iter_entries, prove_concurrent_create, prove_sealed  # noqa: E402
from shared_proof_restore import cli, prove_own_stream, prove_restore  # noqa: E402
from shared_proof_restart import prove_restart, self_restarts  # noqa: E402
from shared_proof_relay import prove_cleaned, relay_bytes  # noqa: E402
from shared_proof_table import prove_table  # noqa: E402

APP = "relayproof"
SCHEMA = "relayproof/Note"
WAIT_SECONDS = 150
FINAL = ("published", "not_accepted")
WRITE_GRANT_MS, LONG_GRANT_MS = 60_000, 3_600_000  # A's and B's write grants outlast steps 1-4.
OUTCOMES = {}


def wait(what, probe, seconds=WAIT_SECONDS):
    """Poll probe() until it returns a truthy value. Name `what` and the last value on timeout."""
    deadline, last = time.monotonic() + seconds, None
    while time.monotonic() < deadline:
        last = probe()
        if last:
            return last
        time.sleep(1)
    raise RuntimeError(f"timed out after {seconds}s waiting for {what}; last value {last!r}")


class Member:
    """One real node. `role` is the role the publisher grants it."""

    def __init__(self, name, args, out):
        self.name, self.db, self.key, self.cli = name, None, None, Path(args.cli)
        out = out / name
        out.mkdir(parents=True)
        self.out = out
        self.node = Node(Path(args.daemon), args.revision, out,
                         environment={"LASTDB_RELAY_URL": args.relay_url, "LASTDB_TTL_SWEEP_INTERVAL_SECS": "2"})
        self.sock = Path(self.node.socket).with_name("apps.sock")

    def start(self):
        self.node.start()
        names = [SCHEMA]
        self.node.call("/api/apps/register", {"app": APP, "access": {
            "read": names, "write": names, "extensions": ["databases"]}})
        result = subprocess.run(
            [str(self.cli), "--data-dir", str(self.node.home), "share", "contact",
             "--out", str(self.node.root / "contact.txt")],
            capture_output=True, text=True, timeout=60, check=False,
            env={**os.environ, "LASTDB_HOME": str(self.node.home)})
        require(result.returncode == 0, f"{self.name}: share contact failed: {result.stderr}")
        self.key = json.loads(result.stdout)["recipient_public_key"]
        require(len(self.key) == 64, f"{self.name}: the node key is not 64 hex characters")

    def post(self, path, body, extra_headers=None, method="POST"):
        headers = {"Content-Type": "application/json", "X-LastDB-App": APP}
        if extra_headers:
            headers.update(extra_headers)
        status, raw, _, _, _ = send_unix_request(self.sock, method, path, body, headers)
        try:
            return status, (json.loads(raw) if raw else {})
        except json.JSONDecodeError:
            return status, {"raw": raw[:300].decode("utf-8", "replace")}

    def act(self, expect=200, headers=None, **body):
        status, reply = self.post("/v1/x/databases", body, extra_headers=headers)
        require(status == expect, f"{self.name} {body.get('action')}: HTTP {status} {reply!r}")
        return reply

    def row(self, key):
        status, reply = self.post("/v1/read", {"reads": [v1.point(SCHEMA, {"hash": key}, database=self.db)]})
        if status != 200:
            return None
        records = (reply.get("results") or [{}])[0].get("records") or []
        return records[0] if records else None

    def propose(self, mutation_type, key, record, expected):
        mutation = {"type": "mutation", "schema": SCHEMA, "key_value": {"hash": key},
                    "mutation_type": mutation_type, "expected": expected}
        if record is not None:
            mutation["record"] = record
        mid = str(uuid.uuid4())
        reply = self.act(expect=202, action="submit", database=self.db, mutation=mutation, idempotency_key=mid)
        require(reply.get("status") == "submitted", f"{self.name} submit: {reply!r}")
        return mid

    def status(self, mid):
        status, reply = self.post("/v1/x/databases", {
            "action": "submission_status", "database": self.db, "mutationId": mid})
        return reply.get("status") if status == 200 else f"HTTP {status}"

    def spool_files_dir(self):
        """The spool's sealed files in this node's store of the database (owner store or replica)."""
        owned = self.node.home / "databases" / str(self.db) / "data"
        data = owned if owned.is_dir() else self.node.home / "received-databases" / str(self.db) / "replica"
        return data / "disk-run" / "accepted-files"


def relay_entries(relay_data, database_id):
    """The kind and position of every entry the relay holds for the database, by writer."""
    if relay_data is None:
        return ["  (a deployed relay: its disk cannot be read)"]
    paths = sorted(Path(relay_data).rglob("*")) if relay_data and database_id else []
    entries = [entry for path in paths if path.is_file() and database_id in str(path)
               for entry in iter_entries(path.read_bytes())]
    return ["  {} seq={} node={:.8} device={:.8} lamport={}".format(
        entry.get("kind"), head.get("writer_seq"), str(head.get("node_key")), str(head.get("device_id")),
        head.get("lamport")) for entry in entries for head in [entry.get("header", entry)]] or ["  (none)"]


def dump(members, proposals, relay_data=None):
    print("proposal statuses:", file=sys.stderr)
    for label, (member, mid) in proposals.items():
        print(f"  {label}: {member.name} {mid} {member.status(mid)}", file=sys.stderr)
    database_id = next((member.db for member in members if member.db), None)
    print("relay entries:", file=sys.stderr)
    print("\n".join(relay_entries(relay_data, database_id)), file=sys.stderr)
    for member in members:
        print(f"{member.name} key={str(member.key)[:8]}", file=sys.stderr)
        # The node log names no cause. The catch-up mark and the sync status do.
        for mark in sorted(member.node.home.glob("log-sync/*/restore-pending")):
            print(f"{member.name} catch-up mark {mark.parent.name[:12]}: {mark.read_text()[:600]}", file=sys.stderr)
        try:
            found = member.node.call("/api/status")[0]
            sync = found.get("status", found).get("cloud_sync", found)
            print(f"{member.name} cloud_sync: {json.dumps(sync)[:1500]}", file=sys.stderr)
        except Exception as error:  # noqa: BLE001 a stopped node has no status
            print(f"{member.name} status: {error}", file=sys.stderr)
        path = member.out / "node.log"
        log = path.read_text().splitlines() if path.is_file() else []
        print(f"{member.name} log (last 25 warnings):", file=sys.stderr)
        print("\n".join([line for line in log if "WARN" in line or "ERROR" in line][-25:]), file=sys.stderr)


def write_credentials(publisher):
    """Saved credentials make the grant and link routes available. No cloud call is made."""
    environments = json.loads((_OPS.parents[1] / "lastdb_node" / "environments.json").read_text())
    body = {"api_url": environments["environments"]["dev"]["exemem_api"], "api_key": "em_" + secrets.token_hex(24)}
    fd = os.open(publisher.node.home / "cloud-credentials.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        json.dump(body, handle)


def settle(proposals, want=None):
    """Wait until each named proposal is final. `want` maps a label to its required status."""
    def done():
        found = {label: member.status(mid) for label, (member, mid) in proposals.items()}
        return found if all(value in FINAL for value in found.values()) else None
    found = wait("final proposal statuses " + ", ".join(proposals), done)
    for label, status in (want or {}).items():
        require(found[label] == status, f"{label} ended {found[label]!r}, expected {status!r}")
    OUTCOMES.update(found)
    return found


def converge(members, key, note, creator, updater):
    """Every node holds `key` with `note`, created by `creator` and last updated by `updater`."""
    for member in members:
        def probe(member=member):
            row = member.row(key)
            ok = row and held(row["record"]).get("note") == note
            return row if ok and (row.get("created_by"), row.get("updated_by")) == (creator, updater) else None
        wait(f"{member.name} to hold {key}={note} by {creator[:8]}/{updater[:8]}", probe)


def copy_identity_key(source, target):
    """Share the publisher node seed with a second publisher device home before boot."""
    raw = (source.node.home / "identity.key").read_bytes()
    fd = os.open(target.node.home / "identity.key", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(raw)


def prove_keyed_create(pub, schema):
    """A create with a retry key derives its database and birth; a retry returns the same one."""
    key = f"proof-retry-{secrets.token_hex(8)}"
    keyed, again = (pub.act(headers={"Idempotency-Key": key}, action="create", name="keyed",
                            sharingMode="whole_database")["database"]["id"] for _ in range(2))
    require(again == keyed, f"a retried keyed create made another database: {keyed} {again}")
    require((pub.node.home / "log-sync" / keyed / "birth.json").is_file(), "a keyed create must mint a birth")
    pub.act(action="declare_schema", database=keyed, schema=schema)
    item = v1.create_item(SCHEMA, {"hash": "keyed"}, {"id": "keyed", "note": "keyed"}, database=keyed)
    status, reply = pub.post("/v1/write", {"mutations": [item]})
    require(status == 200, f"keyed database write: HTTP {status} {reply!r}")
    print(f"keyed create: retry returned {keyed[:12]}..., born, declared and written", flush=True)
    return keyed


def prove(pub, pub2, a, b, c, pub3, d, proposals, relay, relay_data=None):
    members, all_nodes = (pub, a, b, c), (pub, pub2, a, b, c)
    pub.db = pub.act(action="create", name="circles", sharingMode="whole_database")["database"]["id"]
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Shared proof ")
    schema.pop("source", None)
    pub.act(action="declare_schema", database=pub.db, schema=schema)
    keyed = prove_keyed_create(pub, schema)
    seed = v1.create_item(SCHEMA, {"hash": "seed"}, {"id": "seed", "note": "seed"}, database=pub.db)
    status, reply = pub.post("/v1/write", {"mutations": [seed]})
    require(status == 200, f"seed write: HTTP {status} {reply!r}")
    write_credentials(pub)
    link = pub.act(action="share_link", database=pub.db)["link"]
    for member in (a, b, c):
        member.db = pub.db
        member.act(action="accept", link=link)
    write_end_ms = int(time.time() * 1000) + WRITE_GRANT_MS
    for member, role, until_ms in ((a, "write", write_end_ms), (b, "write", write_end_ms),
                                   (c, "read", write_end_ms + LONG_GRANT_MS)):
        pub.act(action="grant", database=pub.db, grantee=member.key, role=role, until_ms=until_ms)
    for member in (a, b, c):
        wait(f"{member.name} to hold the seed record", lambda m=member: m.row("seed"))
    print("1. publisher database shared with A (write), B (write), C (read)", flush=True)

    # 2. A received database is read only, whatever the role.
    item = v1.create_item(SCHEMA, {"hash": "direct"}, {"id": "direct", "note": "no"}, database=pub.db)
    status, reply = a.post("/v1/write", {"mutations": [item]})
    error = reply.get("error") or {}
    require(status == 403 and error.get("message") == "a received database is read only",
            f"a received write was HTTP {status} {reply!r}")
    c_status, c_reply = c.post("/v1/x/databases", {
        "action": "submit", "database": pub.db, "idempotency_key": str(uuid.uuid4()),
        "mutation": {"type": "mutation", "schema": SCHEMA, "key_value": {"hash": "c"},
                     "mutation_type": "create", "expected": {"type": "absent"},
                     "record": {"id": "c", "note": "c"}}})
    require(c_status == 403, f"a read member submit was HTTP {c_status} {c_reply!r}")
    print("2. direct write refused 403; read member cannot submit", flush=True)

    # 3. The first proposal of the first writer is published. B has signed nothing.
    proposals["a-create-k1"] = (a, a.propose("create", "k1", {"id": "k1", "note": "a1"}, {"type": "absent"}))
    settle({"a-create-k1": proposals["a-create-k1"]}, {"a-create-k1": "published"})
    converge(members, "k1", "a1", a.key, a.key)
    print("3. A's first proposal published; k1 on every node, created by A", flush=True)

    # 4. Two writers create one key. One is published, the other not accepted.
    proposals["a-create-k2"] = (a, a.propose("create", "k2", {"id": "k2", "note": "from-a"}, {"type": "absent"}))
    proposals["b-create-k2"] = (b, b.propose("create", "k2", {"id": "k2", "note": "from-b"}, {"type": "absent"}))
    found = settle({label: proposals[label] for label in ("a-create-k2", "b-create-k2")})
    require(sorted(found.values()) == ["not_accepted", "published"], f"k2 proposals ended {found!r}")
    winner, note = (a, "from-a") if found["a-create-k2"] == "published" else (b, "from-b")
    converge(members, "k2", note, winner.key, winner.key)
    print(f"4. k2: {found}; the record names {winner.name}", flush=True)

    # C restarts mid-run. Its replica resumes from its own rows and keeps what it held.
    c.node.stop()
    c.node.start()
    converge((c,), "seed", "seed", pub.key, pub.key)
    converge((c,), "k2", note, winner.key, winner.key)
    print("4b. member C restarted and still holds the seed and k2", flush=True)

    # 5. At `submit`, a member may change only a record it created, once `write` has ended.
    for member in (a, b):
        pub.act(action="grant", database=pub.db, grantee=member.key, role="submit",
                until_ms=write_end_ms + LONG_GRANT_MS)
    time.sleep(max(0.0, write_end_ms / 1000 + 2 - time.time()))
    row = b.row("k1")
    proposals["b-replace-k1"] = (b, b.propose(
        "replace", "k1", {"id": "k1", "note": "from-b"}, {"type": "revision", "revision": row["revision"]}))
    settle({"b-replace-k1": proposals["b-replace-k1"]}, {"b-replace-k1": "not_accepted"})
    row = a.row("k1")
    proposals["a-replace-k1"] = (a, a.propose(
        "replace", "k1", {"id": "k1", "note": "a2"}, {"type": "revision", "revision": row["revision"]}))
    settle({"a-replace-k1": proposals["a-replace-k1"]}, {"a-replace-k1": "published"})
    converge(members, "k1", "a2", a.key, a.key)
    print("5. write ended, at submit: B's replace of A's record not accepted; A's own published", flush=True)

    # 6. A second publisher device (same publisher key, distinct device stream, no local birth.json)
    #    pulls the first device's chain, writes and replaces records, and neither publisher stalls.
    require(pub2.key == pub.key, "second publisher device must share the publisher node key")
    write_credentials(pub2)
    pub2.db = pub.db
    pub2.act(action="create", name="circles", sharingMode="whole_database", databaseId=pub.db)
    require(not (pub2.node.home / "log-sync" / pub.db / "birth.json").exists(),
            "second publisher device must not mint a local birth.json")
    converge((pub2,), "seed", "seed", pub.key, pub.key)
    converge((pub2,), "k1", "a2", a.key, a.key)
    converge((pub2,), "k2", note, winner.key, winner.key)
    p1 = v1.create_item(SCHEMA, {"hash": "p1"}, {"id": "p1", "note": "from-pub1"}, database=pub.db)
    status, reply = pub.post("/v1/write", {"mutations": [p1]})
    require(status == 200, f"pub1 write: HTTP {status} {reply!r}")
    converge((pub2,), "p1", "from-pub1", pub.key, pub.key)
    p1_row = pub2.row("p1")
    p1_rep = v1.replace_item(SCHEMA, {"hash": "p1"}, {"id": "p1", "note": "from-pub2-replace"},
                             p1_row["revision"], database=pub.db)
    p2_new = v1.create_item(SCHEMA, {"hash": "p2"}, {"id": "p2", "note": "from-pub2"}, database=pub.db)
    status, reply = pub2.post("/v1/write", {"mutations": [p1_rep, p2_new]})
    require(status == 200, f"pub2 write: HTTP {status} {reply!r}")
    converge(all_nodes, "p2", "from-pub2", pub.key, pub.key)
    converge(all_nodes, "p1", "from-pub2-replace", pub.key, pub.key)
    dev1 = (pub.node.home / "log-sync" / "device-id").read_text().strip()
    dev2 = (pub2.node.home / "log-sync" / "device-id").read_text().strip()
    require(dev1 != dev2, "the two publisher devices must have distinct device ids")
    proposals["a-create-k3"] = (a, a.propose("create", "k3", {"id": "k3", "note": "a3"}, {"type": "absent"}))
    settle({"a-create-k3": proposals["a-create-k3"]}, {"a-create-k3": "published"})
    converge(all_nodes, "k3", "a3", a.key, a.key)
    print("6. second publisher device synced, wrote, replaced, and converged across all nodes", flush=True)
    OUTCOMES["concurrent-create-c1"] = prove_concurrent_create(pub, pub2, all_nodes, wait, SCHEMA)
    sealed = prove_sealed(all_nodes, relay_data, SCHEMA, relay_bytes(relay, pub, (pub, a, b), pub.db))
    print(f"7. sealed on disk and relay: {sealed}", flush=True)
    OUTCOMES["sealed"] = sealed
    kit = types.SimpleNamespace(wait=wait, converge=converge, settle=settle, write_credentials=write_credentials,
                                schema=SCHEMA, a_key=a.key, long_grant_ms=LONG_GRANT_MS, proposals=proposals)
    OUTCOMES["restore"] = prove_restore(pub, pub3, c, d, all_nodes, kit)
    OUTCOMES["own_stream"] = prove_own_stream(pub, pub2, a, all_nodes + (pub3, d), kit, relay)
    OUTCOMES["restart"] = prove_restart(pub, b, pub3, c, d, all_nodes + (pub3, d), kit, relay)
    OUTCOMES["self_restarts"] = self_restarts(all_nodes + (pub3, d))
    print(f"self restarts: {OUTCOMES['self_restarts']}", flush=True)
    OUTCOMES["cleanup"] = prove_cleaned(relay, pub, (pub, a, b, d), {"circles": pub.db, "keyed": keyed}, cli)
    OUTCOMES.update(prove_table(pub, pub2, a, wait, relay))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-url", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--relay-data", type=Path,
                        help="reference relay data dir, also scanned so plaintext never reaches the relay; "
                             "omit for a deployed relay")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    names = ("publisher", "publisher-2", "member-a", "member-b", "member-c", "publisher-3", "member-d")
    members = [Member(name, args, args.output) for name in names]
    proposals, failure = {}, None
    try:
        members[0].start()
        copy_identity_key(members[0], members[1])
        copy_identity_key(members[0], members[5])
        for member in members[1:]:
            member.start()
        relay = types.SimpleNamespace(url=args.relay_url.rstrip("/"), deployed=args.relay_data is None)
        prove(*members, proposals, relay, relay_data=args.relay_data)
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump(members, proposals, args.relay_data)
    finally:
        for member in members:
            try:
                member.node.close()
            except Exception as error:  # noqa: BLE001
                print(f"{member.name}: cleanup failed: {error}", file=sys.stderr)
    if failure is not None:
        raise SystemExit(1)
    (args.output / "summary.json").write_text(json.dumps(OUTCOMES, indent=2))
    print("Shared database proof passed", flush=True)


if __name__ == "__main__":
    main()
