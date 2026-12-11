"""Accountless joiner node proof for shared_database_proof.py.

An accountless node runs without `LASTDB_RELAY_URL` and without `cloud-credentials.json`.
Its default personal database (`ReadKey::Derived`) resolves no relay URL, keeps local spool
capture off (`spool_head == 0`), and serves local writes without filling an unsent spool.
Its joined shared database (`ReadKey::Given`) resolves its own relay URL (from `entry.relay`
on a local reference relay, or from the share link's environment on a matching deployed DEV
relay), catches up from the publisher's snapshot and tail, proposes writes when granted
`submit`, and drains cleanly through `prepare-stop`.
"""
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

from harness import send_unix_request
from record_runs import definition, held, require
import v1_records as v1

APP = "relayproof"
SCHEMA = "relayproof/Note"


def _dev_api_matches(relay_url):
    raw = os.environ.get("LASTDB_DEV_ENVIRONMENTS_JSON", "")
    if not raw:
        return False
    try:
        api = (json.loads(raw).get("cloud_api") or "").strip().rstrip("/")
    except json.JSONDecodeError:
        return False
    return api == relay_url.rstrip("/")


class _Joiner:
    def __init__(self, pub):
        self.name, self.db, self.cli = "member-accountless", pub.db, pub.cli
        self.out = pub.out.parent / self.name
        self.out.mkdir(parents=True, exist_ok=True)
        env = {"LASTDB_TTL_SWEEP_INTERVAL_SECS": "2"}
        metrics = os.environ.get("LASTDB_RELAY_HTTP_METRICS_FILE")
        if metrics:
            env["LASTDB_RELAY_HTTP_METRICS_FILE"] = metrics
        self.node = pub.node.fresh(self.out, environment=env)
        self.sock = Path(self.node.socket).with_name("apps.sock")
        self.key = None

    def start_and_register(self):
        require("LASTDB_RELAY_URL" not in self.node.daemon_env(),
                "accountless daemon env must not carry LASTDB_RELAY_URL")
        require(not (self.node.home / "cloud-credentials.json").exists(),
                "accountless home must not carry cloud-credentials.json")
        self.node.start()
        self.node.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION, "app": APP, "access": {
            "read": [SCHEMA], "write": [SCHEMA], "extensions": ["databases"]}})
        result = subprocess.run(
            [str(self.cli), "--data-dir", str(self.node.home), "share", "contact",
             "--out", str(self.node.root / "contact.txt")],
            capture_output=True, text=True, timeout=60, check=False,
            env={**self.node.daemon_env(), "LASTDB_HOME": str(self.node.home)})
        require(result.returncode == 0, f"{self.name}: share contact failed: {result.stderr}")
        self.key = json.loads(result.stdout)["recipient_public_key"]

    def post(self, path, body, extra_headers=None):
        headers = {"Content-Type": "application/json", "X-LastDB-App": APP, **(extra_headers or {})}
        status, raw, _, _, _ = send_unix_request(self.sock, "POST", path, body, headers)
        return status, (json.loads(raw) if raw else {})

    def row(self, key, database):
        status, reply = self.post("/v1/read", {"reads": [v1.point(SCHEMA, {"hash": key}, database=database)]})
        records = ((reply.get("results") or [{}])[0].get("records") or []) if status == 200 else []
        return records[0] if records else None


def prove_accountless(pub, wait, relay):
    """15. An accountless node keeps personal capture off while syncing a joined shared database."""
    joiner = _Joiner(pub)
    try:
        joiner.start_and_register()
        rows = joiner.post("/v1/x/databases", {"action": "list"})[1]["databases"]
        default_id = next(row["id"] for row in rows if row.get("default") is True)
        schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Shared proof ",
                            field_keys={"note": {"alternate_key": True}})
        code, reply = joiner.post("/v1/x/databases", {"action": "declare_schema", "database": default_id,
                                                      "schema": schema})
        require(code == 200, f"{joiner.name} personal declare_schema: HTTP {code} {reply!r}")
        local_item = v1.create_item(SCHEMA, {"hash": "local-personal"},
                                    {"id": "local-personal", "note": "uncaptured"})
        code, reply = joiner.post("/v1/write", {"mutations": [local_item]})
        require(code == 200, f"{joiner.name} personal write: HTTP {code} {reply!r}")

        role = "read" if relay.deployed else "submit"
        until_ms = int(time.time() * 1000) + 3_600_000
        pub.act(action="grant", database=pub.db, grantee=joiner.key, role=role, until_ms=until_ms)
        link = pub.act(action="share_link", database=pub.db)["link"]
        code, reply = joiner.post("/v1/x/databases", {"action": "accept", "link": link})
        require(code == 200, f"{joiner.name} accept: HTTP {code} {reply!r}")
        if not _dev_api_matches(relay.url):
            joiner.node.stop()
            reg_path = joiner.node.home / "databases" / "registry.json"
            reg = json.loads(reg_path.read_text())
            for entry in reg["databases"]:
                if entry["id"] == pub.db:
                    entry["relay"] = relay.url
            reg_path.write_text(json.dumps(reg, indent=2))
            joiner.node.start()
            joiner.node.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION, "app": APP, "access": {
                "read": [SCHEMA], "write": [SCHEMA], "extensions": ["databases"]}})

        wait(f"{joiner.name} to catch up and read seed", lambda: joiner.row("seed", pub.db))
        require(joiner.row("local-personal", None) is not None,
                f"{joiner.name} lost its personal uncaptured record")
        st = joiner.node.call("/api/status")[0]["status"]
        require(st["cloud_sync"]["captures_accepted"] is False,
                f"{joiner.name} personal capture turned on without an account: {st['cloud_sync']!r}")
        personal_row = next(row for row in st["databases"]["all"] if row["id"] == default_id)
        require(personal_row["spool_head"] == 0,
                f"{joiner.name} personal database recorded spool entries without a relay: {personal_row!r}")

        proposed_head = 0
        if not relay.deployed:
            mid = str(uuid.uuid4())
            item = {"database": pub.db, "schema": SCHEMA, "op": "create",
                    "key": {"hash": "acctless-1"}, "record": {"id": "acctless-1", "note": "from-accountless"}}
            code, reply = joiner.post("/v1/write", {"mutations": [item]},
                                      extra_headers={"Idempotency-Key": mid})
            require(code == 202 and reply.get("status") == "pending",
                    f"{joiner.name} propose: HTTP {code} {reply!r}")
            wait(f"{joiner.name} proposal acctless-1 published", lambda: (
                joiner.post("/v1/x/databases", {"action": "write_status", "database": pub.db,
                                                "mutation_id": mid})[1].get("status") == "published"))
            wait("publisher to hold acctless-1",
                 lambda: (r := pub.row("acctless-1")) and held(r["record"]).get("note") == "from-accountless")
            wait(f"{joiner.name} to hold acctless-1",
                 lambda: (r := joiner.row("acctless-1", pub.db)) and held(r["record"]).get("note") == "from-accountless")

        prep = joiner.node.call("/api/system/prepare-stop",
                                {"upload": True, "deadline_ms": 60_000, "hold_ms": 60_000})[0]
        joiner.node.call("/api/system/prepare-stop/cancel", method="POST")
        shared_row = next(row for row in prep["databases"] if row["id"] == pub.db)
        require(prep["detail"] == "uploaded the spool" and shared_row["state"] == "open",
                f"{joiner.name} prepare-stop failed: {prep!r}")
        require(shared_row["spool_acked"] == shared_row["spool_head"],
                f"{joiner.name} shared spool left unsent: {shared_row!r}")
        proposed_head = shared_row["spool_head"]
        print(f"15. {joiner.name} (no LASTDB_RELAY_URL, no cloud-credentials.json): personal spool_head=0, "
              f"shared {pub.db[:8]} synced and drained through {proposed_head}", flush=True)
        return {"personal_spool_head": personal_row["spool_head"], "shared_spool_head": proposed_head, "role": role}
    finally:
        joiner.node.close()
