"""End-to-end journeys for the live DEV Direct Sync proof."""
from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import re
import time
import urllib.error
import urllib.request

from direct_sync_dev_cutoff import cut_off, keep_trying, shows_installed, write_away
from direct_sync_dev_nodes import DirectHome, converge, is_hex, matches, object_kind, wait
from record_runs import require

SNAPSHOT = ("snapshot_manifest", "snapshot_file")


def failure_report(error):
    """Basename-only stack and the innermost project frame (else the leaf)."""
    tb, stack, project = getattr(error, "__traceback__", None), [], None
    while tb is not None:
        code = tb.tb_frame.f_code
        path = Path(code.co_filename)
        name = path.name if re.fullmatch(r"[A-Za-z0-9_.-]+", path.name) else "unknown"
        raw_func = code.co_name or ""
        func = (raw_func[1:-1] if re.fullmatch(r"<[A-Za-z0-9_]+>", raw_func)
                else raw_func if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw_func) else "unknown")
        if isinstance(tb.tb_lineno, int) and 1 <= tb.tb_lineno <= 1_000_000:
            stack.append(f"{name}:{tb.tb_lineno} in {func}")
            if not code.co_filename.startswith("<") and path.resolve().is_relative_to(Path(__file__).resolve().parents[1]):
                project = stack[-1]
        tb = tb.tb_next
    return {"failure_location": project or stack[-1], "failure_stack": stack} if stack else {}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def counts(rows):
    result = {}
    for row in rows:
        kind = object_kind(row.get("object")) or "unknown"
        result[kind] = result.get(kind, 0) + 1
    return dict(sorted(result.items()))


def matched(reads, uploads):
    uploaded = {(row["object"], row["blob_id"]) for row in uploads}
    return [row for row in reads if (row["object"], row["blob_id"]) in uploaded]


def verified(checks, **details):
    failed = [name for name, value in checks.items() if value is not True]
    require(not failed, "verification failed: " + ", ".join(failed))
    return {"passed": True, "checks": checks, **details}


class Proof:
    """Owns every node and the records each journey expects."""

    def __init__(self, args):
        self.args = args
        self.nodes = []
        self.owner = self.restored = self.member = self.reader = None
        self.databases = []
        self.expected = {}
        self.verified_joins = set()

    def new(self, name):
        node = DirectHome(name, self.args, self.args.output)
        self.nodes.append(node)
        return node

    @property
    def locator(self):
        return self.owner.locator()

    def write(self, node, database, key, note):
        node.write_note(database, key, note)
        self.expected[database][key] = (note, node.key)

    def grant(self, database, grantee, role, seconds=3_600):
        until = int(time.time() * 1000) + seconds * 1_000
        reply = self.owner.act(action="grant", database=database, grantee=grantee, role=role, until_ms=until)
        require(reply.get("database") == database and reply.get("role") == role
                and reply.get("until_ms") == until and bool(reply.get("entry_id")), "owner grant was not acknowledged")
        return until / 1000

    def join(self, node, database):
        owner = self.owner
        link = owner.act(action="share_link", database=database).get("link")
        require(isinstance(link, str) and 0 < len(link) <= 2048, "owner share link missing")
        owner.secrets.add(link)
        prefix = "lastdb-read-v2."
        require(link.startswith(prefix), "owner share link has an unsupported format")
        body = link[len(prefix):]
        require(re.fullmatch(r"[A-Za-z0-9_-]+", body) is not None, "owner share link has invalid encoding")
        try:
            raw = base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))
            decoded = json.loads(raw)
        except (ValueError, UnicodeError):
            raise RuntimeError("owner share link cannot be decoded") from None
        require(isinstance(decoded, dict), "owner share link is not an object")
        content = decoded.get("content_key")
        if isinstance(content, str) and content:
            owner.secrets.add(content)
        canonical = json.dumps(decoded, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        require(raw == canonical, "owner share link is not canonical")
        require(is_hex(decoded.get("owner_locator")) and decoded["owner_locator"] == self.locator,
                "share link does not contain the owner's Direct Sync locator")
        require(decoded.get("database") == database and decoded.get("owner") == owner.key,
                "share link names another database or owner")
        relay = decoded.get("relay")
        require(isinstance(relay, str) and relay.rstrip("/") == self.args.relay_url, "share link names another relay")
        # Reading the encrypted records after joining verifies the database read key.
        require(is_hex(decoded.get("stream")) and is_hex(content), "share link has an invalid stream or database read key")
        reply = node.act(action="accept", link=link)
        joined = reply.get("database") or {}
        require(joined.get("id") == database and joined.get("owner") == owner.key,
                f"{node.name}: joined database does not match the share link")
        self.verified_joins.add((node.name, database))

    def fetch_uploaded(self, upload):
        """Independently read one immutable uploaded object from the R2 read origin."""
        opener = urllib.request.build_opener(NoRedirect())
        request = urllib.request.Request(
            self.args.read_origin + "/" + upload["object"],
            headers={"Cache-Control": "no-cache, no-store", "User-Agent": "lastdb-direct-sync-proof"})

        def probe():
            try:
                with opener.open(request, timeout=30) as response:
                    require(response.status == 200, "R2 read origin returned an unexpected status")
                    data = response.read(upload["bytes"] + 1)
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    return None
                raise RuntimeError(f"R2 read origin returned HTTP {error.code}") from None
            except (urllib.error.URLError, OSError):
                # Mid-body ConnectionResetError / TimeoutError and wrapped URLError
                # are transient; wait() retries until the object is readable.
                return None
            require(len(data) == upload["bytes"]
                    and hashlib.sha256(data).hexdigest() == upload["blob_id"],
                    "R2 read origin object differs from the uploaded object")
            for records in self.expected.values():
                for note, _ in records.values():
                    require(note.encode() not in data, "R2 object contains plaintext record data")
            return True

        wait("uploaded object on the R2 read origin", probe)


def start_fresh(proof, name, *, initialize=False):
    node = proof.new(name)
    setattr(proof, name, node)
    if initialize:
        node.init_home()
    node.start()
    marker = node.require_direct_marker()
    node.require_unenrolled()
    require(not node.transfers("PUT"), f"{name}: unenrolled home uploaded Direct Sync objects")
    return node, marker


def prove_multi_db_owned(proof):
    owner, marker = start_fresh(proof, "owner", initialize=True)
    owner.enroll()
    require(owner.require_direct_marker() == marker, "owner Direct Sync marker changed after enrollment")
    locator = proof.locator
    for name in ("direct-sync-a", "direct-sync-b"):
        database = owner.act(action="create", name=name)["database"]["id"]
        require(is_hex(database) and database not in proof.databases and database != marker,
                "owner did not create a distinct database")
        proof.databases.append(database)
        proof.expected[database] = {}
        owner.declare(database)
        proof.write(owner, database, "seed", f"seed-{name}")
    # The marker names the default database. First snapshots go up one at a time, so it can be the
    # last one listed, and a restore needs it.
    for database in (marker, *proof.databases):
        wait("initial Direct Sync snapshot", lambda db=database: owner.drained(db), (owner,))

    evidence = []
    for index, database in enumerate(proof.databases):
        since = len(owner.transfers())
        proof.write(owner, database, "tail", f"tail-direct-sync-{index}")
        wait("owner bundle upload and Direct Sync read",
             lambda db=database, s=since: owner.drained(db) and owner.uploads(locator, db, ("bundle",), s) and owner.reads(locator, db),
             (owner,))
        uploads = owner.uploads(locator, database)
        manifests = [r for r in uploads if object_kind(r["object"]) == "snapshot_manifest"]
        bundles = owner.uploads(locator, database, ("bundle",), since)
        require(bool(manifests) and bool(bundles), "owner did not upload a snapshot and a bundle")
        proof.fetch_uploaded(manifests[-1])
        proof.fetch_uploaded(bundles[-1])
        converge((owner,), database, proof.expected[database])
        evidence.append({"database": database, "uploads": counts(uploads),
                         "reads": counts(owner.reads(locator, database)),
                         "records_verified": sorted(proof.expected[database])})
    inventory = wait("owner Direct Sync inventory read", lambda: owner.reads(locator, None, ("inventory",)), (owner,))
    return verified(
        {"auto_enabled_before_enrollment": owner.require_direct_marker() == marker,
         "presigned_uploads": all(e["uploads"].get("bundle", 0) > 0 for e in evidence),
         "direct_r2_reads": bool(inventory) and all(e["reads"] for e in evidence)},
        direct_r2_read_verified=bool(inventory) and all(bool(e["reads"]) for e in evidence),
        databases=evidence)


def prove_fresh_restore(proof):
    owner = proof.owner
    restored = proof.new("restored")
    proof.restored = restored
    require(bool(owner.phrase), "owner recovery phrase missing")
    report = restored.restore_direct(owner.phrase)
    rows = report.get("databases")
    require(isinstance(rows, list) and all(is_hex(r.get("database")) for r in rows), "restore named no databases")
    by_id = {row["database"]: row for row in rows}
    require(len(by_id) == len(rows) and set(proof.databases).issubset(by_id), "restore missed an owned database")
    locator = proof.locator
    require(restored.require_direct_marker() == owner.require_direct_marker(),
            "restored home has another Direct Sync identity")
    require(restored.seed() == owner.seed(), "restored home has another identity")
    inventory = restored.reads(locator, None, ("inventory",))
    require(bool(inventory), "restore did not read the Direct Sync inventory")

    evidence = []
    for database in proof.databases:
        row = by_id[database]
        snapshot = row.get("snapshot")
        require(isinstance(snapshot, dict), "restore did not install a snapshot")
        owner_uploads = owner.uploads(locator, database)
        snapshots = matched(restored.reads(locator, database, SNAPSHOT), owner_uploads)
        bundles = matched(restored.reads(locator, database, ("bundle",)), owner_uploads)
        require(any(object_kind(r["object"]) == "snapshot_manifest" for r in snapshots),
                "restore did not read the owner's snapshot manifest from R2")
        require(bool(bundles) and isinstance(row.get("replayed"), int) and row["replayed"] > 0,
                "restore did not replay the owner's Direct Sync bundles")
        evidence.append({"database": database, "replayed": row["replayed"],
                         "snapshot_reads": counts(snapshots), "bundle_reads": len(bundles)})

    restored.enroll()
    restored.start()
    restored.require_direct_marker()
    require(restored.key == owner.key, "restored device has another node key")
    devices = [(node.node.home / "log-sync" / "device-id").read_text().strip()
               for node in (owner, restored)]
    require(all(is_hex(d) for d in devices) and devices[0] != devices[1], "restored device identifier is not distinct")
    listed = restored.databases()
    for database in proof.databases:
        require(database in listed, "restored daemon does not list an owned database")
        for key, value in proof.expected[database].items():
            require(matches(restored, database, key, value), f"restored device is missing record {key}")
    return verified(
        {"inventory_read": bool(inventory),
         "all_databases_restored": set(proof.databases).issubset(listed),
         "distinct_device": devices[0] != devices[1]},
        direct_r2_read_verified=bool(inventory) and len(evidence) == len(proof.databases),
        restored_database_count=len(rows), databases=evidence)


def permission(node, database, name, nodes):
    def ready():
        row = node.databases().get(database) or {}
        return (row.get("may") or {}).get(name) is True
    wait(f"{node.name} to receive {name} permission", ready, nodes)


def prove_shared_member(proof):
    owner, restored = proof.owner, proof.restored
    locator = proof.locator
    first, second = proof.databases
    member, _ = start_fresh(proof, "member")
    member.enroll()
    member.require_direct_marker()
    require(member.key != owner.key, "member and owner share an identity")

    proof.grant(first, member.key, "submit")
    proof.join(member, first)
    converge((member,), first, proof.expected[first], (owner,))
    initial = matched(member.reads(locator, first, SNAPSHOT), owner.uploads(locator, first))
    require(bool(initial), "member did not read the owner's snapshot from R2")
    permission(member, first, "propose", (owner, member))

    # Keep the original owner as the only running owner device while it decides.
    restored.node.stop()
    try:
        proposal_start = len(member.transfers())
        owner_start = len(owner.transfers())
        mid = member.propose(first, "member-proposal", "proposed-by-member")

        def settled():
            status = member.proposal_status(first, mid)
            require(status != "not_accepted", "owner did not accept the member proposal")
            return status == "published"

        wait("owner to incorporate the member proposal", settled, (owner, member))
        proof.expected[first]["member-proposal"] = ("proposed-by-member", member.key)
        converge((owner, member), first, proof.expected[first])
        proposals = member.uploads(locator, first, ("bundle",), proposal_start)
        require(bool(proposals), "member did not upload its proposal to R2")
        owner_read = wait("owner to read the member proposal from R2",
                          lambda: matched(owner.reads(locator, first, ("bundle",), owner_start), proposals), (owner,))
        incorporated = wait("owner to publish the incorporated proposal",
                            lambda: owner.drained(first) and owner.uploads(locator, first, ("bundle",), owner_start), (owner,))
        member_start = len(member.transfers())
        proof.write(owner, first, "owner-after-proposal", "written-by-owner")
        converge((owner, member), first, proof.expected[first])
        member_read = wait("member to read the owner's new bundle",
                           lambda: matched(member.reads(locator, first, ("bundle",), member_start),
                                           owner.uploads(locator, first, ("bundle",), owner_start)), (owner, member))
    finally:
        if restored.node.process is None:
            restored.start()

    proof.grant(second, member.key, "write")
    proof.join(member, second)
    converge((member,), second, proof.expected[second], (owner,))
    permission(member, second, "write", (owner, member))
    direct_start, owner_direct_start = len(member.transfers()), len(owner.transfers())
    proof.write(member, second, "member-direct", "written-directly-by-member")
    converge((owner, member, restored), second, proof.expected[second])
    direct = wait("member direct write upload",
                  lambda: member.uploads(locator, second, ("bundle",), direct_start), (owner, member))
    direct_read = wait("owner to read the member direct write",
                       lambda: matched(owner.reads(locator, second, ("bundle",), owner_direct_start), direct), (owner, member))
    converge((owner, member, restored), first, proof.expected[first])
    return verified(
        {"owner_locator_share": all((member.name, db) in proof.verified_joins
                                    for db in (first, second)),
         "proposal_published": member.proposal_status(first, mid) == "published",
         "owner_read_proposal": bool(owner_read), "owner_published_decision": bool(incorporated),
         "member_direct_write": bool(direct_read)},
        direct_r2_read_verified=bool(initial and owner_read and member_read and direct_read),
        moderation="automatic owner-device decision",
        proposal_uploads=len(proposals), member_snapshot_reads=counts(initial),
        databases=[first, second])


def rotate(proof, db, writers, name):
    """Snapshot `db` while every writer writes. Returns the new place and the log files sent before its manifest."""
    owner, before, n = proof.owner, proof.owner.progress_info(db), 0
    owner.node.call("/api/v2/backup/snapshot", {"database": db})

    def complete():
        nonlocal n
        n += 1
        for node in writers:
            proof.write(node, db, f"{name}-{node.name}-{n}", f"written-during-{name}")
        return (owner.progress_info(db).get("prefix") not in (None, before.get("prefix"))
                and owner.reads(proof.locator, db, ("latest",)))

    wait(f"{name} snapshot on a new prefix", complete, writers)
    converge(writers, db, proof.expected[db])
    info, kinds = owner.progress_info(db), [object_kind(r["object"]) for r in owner.uploads(proof.locator, db)]
    require(info["prefix_epoch"] == before.get("prefix_epoch", 0) + 1, "one snapshot did not move the log once")
    return info["prefix"], info["prefix_epoch"], kinds[:kinds.index("snapshot_manifest")].count("bundle")


def rejoin(proof, db, prefix):
    """Start the stopped owner device again. Returns the snapshot files it needed to catch up."""
    proof.restored.start()
    converge((proof.restored, proof.owner, proof.member), db, proof.expected[db])
    wait("offline owner catch-up", lambda: proof.restored.progress_info(db).get("prefix") == prefix, (proof.restored,))
    return proof.restored.reads(proof.locator, db, ("snapshot_file",))


def prove_prefix_rotation_and_revocation(proof):
    """Prove the move of a log under load, offline catch-up from one and two moves behind, and expired-member cutoff."""
    owner, restored, member, db = proof.owner, proof.restored, proof.member, proof.databases[1]
    revoked, _ = start_fresh(proof, "revoked")
    until = proof.grant(db, revoked.key, "read", 15)
    proof.join(revoked, db)
    converge((revoked,), db, proof.expected[db], (owner,))
    cut_off(proof, db, until, owner.progress_info(db).get("prefix_epoch", 0))
    restored.node.stop()
    prefix, epoch, files = rotate(proof, db, (owner, member), "first")
    ends = wait("member end file read", lambda: member.reads(proof.locator, db, ("stream_end",)), (owner, member))
    one_behind = rejoin(proof, db, prefix)
    proof.write(restored, db, "after-first", "written-on-the-new-prefix")
    converge((owner, member, restored), db, proof.expected[db])
    wait("restored device to settle its upload", lambda: restored.drained(db), (restored,))
    away = write_away(restored, db)
    rotate(proof, db, (owner, member), "second")
    prefix, last, _ = rotate(proof, db, (owner, member), "third")
    proof.expected[db].update(away)
    two_behind = rejoin(proof, db, prefix)
    keep_trying(revoked)
    return verified(
        {"prefix_rotated": last == epoch + 2, "one_move_behind_read_the_log": not one_behind,
         "two_moves_behind_took_the_snapshot": bool(two_behind), "installed_shown": shows_installed((restored, member), db),
         "active_member_followed": member.progress_info(db).get("prefix") == prefix,
         "expired_member_cut_off": revoked.progress_info(db).get("prefix_epoch", 0) < epoch
         and revoked.row("after-first", db) is None},
        direct_r2_read_verified=True, prefix_epoch_before=epoch - 1, prefix_epoch_after=last,
        log_files_before_manifest=files, stream_end_reads=len(ends), database=db)
