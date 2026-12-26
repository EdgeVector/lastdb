#!/usr/bin/env python3
"""One bounded daily DEV journey: snapshot catch-up, shared write, and relay cleanup."""
import argparse
import json
import os
from pathlib import Path
import sys
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from shared_database_proof import Member, converge, dump, wait  # noqa: E402
from shared_proof_relay import (  # noqa: E402
    enroll_publisher, held_entries, prove_cleaned, require_dev_account_scope, stream_head,
)
from shared_proof_restore import cli  # noqa: E402
from record_runs import definition, require  # noqa: E402
import v1_records as v1  # noqa: E402

SCHEMA = "relayproof/Note"
WAIT_SECONDS = 180


def write(member, key, note):
    item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=member.db)
    status, reply = member.post("/app/write", v1.contract.write_request([item]))
    require(status == 200 and reply.get("written") == 1,
            f"{member.name} write {key}: HTTP {status} {reply!r}")


def known_snapshot(member):
    path = member.node.home / "log-sync" / str(member.db) / "snapshot-known.json"
    return json.loads(path.read_text()) if path.is_file() else None


def collect_metrics(prefix):
    files = sorted(prefix.parent.glob(prefix.name + ".*.jsonl"))
    require(bool(files), "the relay HTTP metrics file is missing")
    routes, statuses = {}, {}
    requests = request_bytes = response_bytes = 0
    try:
        for path in files:
            for line in path.read_text().splitlines():
                row = json.loads(line)
                require(row.get("version") == 1, f"unsupported relay metric record: {row!r}")
                run_id = os.environ.get("GITHUB_RUN_ID")
                if run_id is not None:
                    require(row.get("run_id") == run_id, f"relay metric belongs to another CI run: {row!r}")
                require(not row.get("truncated") and row.get("type") != "truncated",
                        "relay HTTP metrics were truncated")
                require(row.get("method") == "POST" and type(row.get("attempt")) is int
                        and row["attempt"] > 0, f"invalid relay HTTP attempt: {row!r}")
                for field in ("request_body_bytes", "response_body_bytes"):
                    require(type(row.get(field)) is int and row[field] >= 0,
                            f"invalid relay metric field {field}: {row!r}")
                requests += 1
                request_bytes += row["request_body_bytes"]
                response_bytes += row["response_body_bytes"]
                route = row.get("route")
                require(isinstance(route, str) and route.startswith("/relay/v5/"),
                        f"invalid relay metric route: {row!r}")
                routes[route] = routes.get(route, 0) + 1
                status = row.get("status")
                label = str(status) if isinstance(status, int) else "connection_error"
                statuses[label] = statuses.get(label, 0) + 1
        require(requests > 0, "the relay HTTP metrics contain no requests")
    finally:
        for path in files:
            path.unlink(missing_ok=True)
    return {"complete": True, "sources": "daemon and signed cleanup verification requests",
            "relay_http_requests": requests, "request_body_bytes": request_bytes,
            "response_body_bytes": response_bytes,
            "routes": dict(sorted(routes.items())), "statuses": dict(sorted(statuses.items())),
            "metric_process_files": len(files)}


def retirement(pub, receiver, db, url, *, virtual):
    """Only loopback leaves a scheduled request for a simulated purge."""
    import subprocess
    if virtual:
        require(url == "http://127.0.0.1:3000", "retirement requires the virtual relay")
    else:
        require_dev_account_scope(url)

    def directory(member, *arguments, refuse=False):
        env = {key: val for key, val in os.environ.items() if not key.startswith("LASTDB")}
        if not virtual:
            env["LASTDB_DEV_ENVIRONMENTS_JSON"] = os.environ["LASTDB_DEV_ENVIRONMENTS_JSON"]
        env.update(LASTDB_HOME=str(member.node.home), LASTDB_RELAY_URL=url, LASTDB_TELEMETRY="off")
        result = subprocess.run([str(member.cli), "cloud", "databases", "--json", *arguments],
                                env=env, text=True, capture_output=True, timeout=60)
        if refuse:
            require(result.returncode != 0 and "403" in result.stdout + result.stderr,
                    "a member deletion was not refused as forbidden")
            return None
        require(result.returncode == 0, f"directory request failed: {result.stderr[-300:]}")
        return json.loads(result.stdout)["databases"]

    require(any(row["database_id"] == db for row in directory(pub)), "missing owned backup")
    require(all(row["database_id"] != db for row in directory(receiver)), "joined backup listed as owned")
    delete = ("--delete", db, "--confirm", db)
    try:
        directory(receiver, *delete, refuse=True)
        due = directory(pub, *delete)[0]["delete_after_ms"]
        require(due > 0 and directory(pub, *delete)[0]["delete_after_ms"] == due, "deadline changed")
    finally:
        require(directory(pub, "--cancel-delete", db)[0]["delete_after_ms"] == 0, "cannot undo deletion")
    if not virtual:
        require(any(r["database_id"] == db and r["delete_after_ms"] == 0 for r in directory(pub)),
                "owner cancellation did not persist")
        return "member refused, owner request canceled"
    require(directory(pub, *delete)[0]["delete_after_ms"] > 0, "owner deletion not scheduled")
    return "signed owner deletion scheduled, member refused"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--virtual-retirement", action="store_true")
    mode.add_argument("--verify-dev-account", action="store_true")
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay-url", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--metrics-prefix", type=Path, required=True)
    parser.add_argument("--version-marker", help="expected /api/version marker of a published binary")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    os.environ["LASTDB_RELAY_HTTP_METRICS_FILE"] = str(args.metrics_prefix)
    members = [Member(name, args, args.output) for name in ("owner", "receiver")]
    pub, receiver = members
    relay = type("DeployedRelay", (), {"url": args.relay_url.rstrip("/"), "deployed": True})()
    proposals, outcomes, failure, cleanup_failure = {}, {}, None, None
    db, receiver_granted = None, False
    try:
        for member in members:
            member.start()
        enroll_publisher(pub)
        db = pub.act(action="create", name="daily-recovery-sharing")["database"]["id"]
        pub.db = db
        outcomes["owned_scope"] = {"database_id": db,
                                   "cleanup_method": "LastDB backup snapshot/reclaim only",
                                   "retention_state": "pending verification"}
        schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Daily DEV proof ")
        pub.act(action="declare_schema", database=db, schema=schema)
        write(pub, "seed", "snapshot-content")
        converge((pub,), "seed", "snapshot-content", pub.key, pub.key)

        link = pub.act(action="share_link", database=db)["link"]
        cli(pub, "cloud", "snapshot", "--database", db, "--wait")
        published = known_snapshot(pub)
        require(published and published.get("state") == "published",
                f"owner snapshot was not published: {published!r}")
        snapshot_seq = published["seq"]
        require(published.get("streams", 0) >= 1,
                f"owner snapshot named no streams: {published!r}")
        reclaim = cli(pub, "cloud", "sweep", "--database", db, "--wait")
        # Issue grant before writing `tail` so `seq(grant) < seq(tail)` on publisher's
        # stream; converging on `tail` then guarantees receiver already holds `submit`.
        pub.act(action="grant", database=db, grantee=receiver.key, role="submit",
                until_ms=int(time.time() * 1000) + 3_600_000)
        write(pub, "tail", "tail-content")

        receiver.db = db
        receiver.act(action="accept", link=link)
        converge((receiver,), "seed", "snapshot-content", pub.key, pub.key)
        receiver_granted = True
        converge((pub, receiver), "tail", "tail-content", pub.key, pub.key)
        installed = wait("receiver to install the owner's snapshot", lambda: known_snapshot(receiver), WAIT_SECONDS)
        require(installed.get("state") == "installed" and installed.get("seq") == snapshot_seq,
                f"receiver installed a different snapshot: {installed!r}, expected {snapshot_seq}")

        proposal = receiver.propose("create", "receiver-write", {"id": "receiver-write", "note": "accepted"},
                                    {"type": "absent"})
        proposals["receiver-write"] = (receiver, proposal)
        # Local reads have no scheduling side effect. Request a bounded refresh
        # while the publisher waits for the submitted entry to reach the relay.
        refresh_at = 0.0

        def proposal_status():
            nonlocal refresh_at
            if time.monotonic() >= refresh_at:
                pub.node.call("/app/x/changes", {"database": db, "limit": 0, "refresh": True})
                refresh_at = time.monotonic() + 31
            status = receiver.status(proposal)
            return status if status in ("published", "not_accepted") else None

        settled = wait("publisher to settle the receiver proposal", proposal_status, WAIT_SECONDS)
        require(settled == "published", f"receiver proposal was {settled!r}, expected published")
        converge((pub, receiver), "receiver-write", "accepted", receiver.key, receiver.key)
        if os.environ.get("LASTDB_HOSTED_LOG_PUT") == "1":
            _, receiver_segments = held_entries(relay, receiver, db)
            require(bool(receiver_segments),
                    "expected submit-only receiver proposal to be stored in a hosted segment")
        outcomes["initial_snapshot"] = {"sequence": snapshot_seq, "streams": published["streams"],
                                         "reclaim": reclaim}
        outcomes["receiver"] = {"installed_snapshot_sequence": installed["seq"],
                                "published_write": True, "records_verified": ["seed", "tail", "receiver-write"]}

        before = {"published_log_position": stream_head(relay, pub, db),
                  "pending_mutation_log_position": stream_head(relay, receiver, db)}
        require(before["published_log_position"] > 0 and before["pending_mutation_log_position"] > 0,
                f"both independent log positions must exist before cleanup: {before!r}")
        cleaned = prove_cleaned(relay, pub, (pub, receiver), {"daily": db}, cli)
        after = {"published_log_position": stream_head(relay, pub, db),
                 "pending_mutation_log_position": stream_head(relay, receiver, db)}
        require(after["published_log_position"] >= before["published_log_position"]
                and after["pending_mutation_log_position"] == before["pending_mutation_log_position"],
                f"snapshot/reclaim changed or merged the independent log positions: {before!r} -> {after!r}")
        outcomes["relay_log_positions"] = {"before_last_snapshot_reclaim": before,
                                            "after_last_snapshot_reclaim": after}
        outcomes["owned_scope"].update(
            retention_state="verified: newest signed snapshot and referenced blobs remain under LastDB retention",
            published_and_pending_logs="retained with independent positions")
        outcomes["cleanup"] = cleaned["daily"]
        if args.virtual_retirement or args.verify_dev_account:
            outcomes["retirement"] = retirement(pub, receiver, db, args.relay_url, virtual=args.virtual_retirement)
    except Exception as error:  # noqa: BLE001 report bounded journey evidence, then fail closed
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        dump(members, proposals)
    finally:
        if db is not None and "cleanup" not in outcomes:
            try:
                writers = (pub, receiver) if receiver_granted else (pub,)
                before = {"published_log_position": stream_head(relay, pub, db)}
                if receiver_granted:
                    before["pending_mutation_log_position"] = stream_head(relay, receiver, db)
                outcomes["cleanup"] = prove_cleaned(relay, pub, writers, {"daily": db}, cli)["daily"]
                after = {"published_log_position": stream_head(relay, pub, db)}
                if receiver_granted:
                    after["pending_mutation_log_position"] = stream_head(relay, receiver, db)
                require(after["published_log_position"] >= before["published_log_position"]
                        and (not receiver_granted
                             or after["pending_mutation_log_position"] == before["pending_mutation_log_position"]),
                        f"cleanup changed independent log positions: {before!r} -> {after!r}")
                outcomes["relay_log_positions"] = {"before_last_snapshot_reclaim": before,
                                                    "after_last_snapshot_reclaim": after}
                outcomes["owned_scope"].update(
                    retention_state="verified: newest signed snapshot and referenced blobs remain under LastDB retention",
                    published_and_pending_logs="retained with independent positions")
            except Exception as error:  # noqa: BLE001 cleanup failure keeps this run failed
                cleanup_failure = error
                print(f"relay cleanup verification failed: {error}", file=sys.stderr)
        for member in members:
            try:
                member.node.close()
            except Exception as error:  # noqa: BLE001
                cleanup_failure = cleanup_failure or error
                print(f"{member.name}: owned node cleanup failed: {error}", file=sys.stderr)
    try:
        outcomes["relay_http_metrics"] = collect_metrics(args.metrics_prefix)
        if os.environ.get("LASTDB_HOSTED_LOG_PUT") == "1":
            routes = outcomes["relay_http_metrics"]["routes"]
            require(routes.get("/relay/v5/log/put", 0) > 0,
                    f"expected /relay/v5/log/put calls in relay metrics: {routes!r}")
    except Exception as error:  # noqa: BLE001 missing/truncated measurement is a proof failure
        cleanup_failure = cleanup_failure or error
        print(f"relay HTTP metric verification failed: {error}", file=sys.stderr)
    relay_label = args.relay_url.rstrip("/")
    if not relay_label.startswith(("http://127.0.0.1", "http://[::1]")):
        relay_label = "configured DEV relay"
    result = {"source_revision": args.revision, "relay": relay_label, **outcomes}
    (args.output / "summary.json").write_text(json.dumps(result, indent=2))
    if failure is not None or cleanup_failure is not None:
        raise SystemExit(1)
    print("Daily DEV recovery and sharing journey passed", flush=True)


if __name__ == "__main__":
    main()
