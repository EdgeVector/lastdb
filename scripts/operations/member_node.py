"""Nodes that share a database over a local relay, for the proofs of shared databases.

`Member` is a `Device` that starts on a fresh home of its own, registers one app and calls the
`databases` extension, reads and writes on the app socket, as an installed app does.
"""
import json
from pathlib import Path
import sys
import uuid

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from harness import node_key, send_unix_request  # noqa: E402
from personal_proof_nodes import Device, wait  # noqa: E402
from record_runs import definition, held, require  # noqa: E402
import v1_records as v1  # noqa: E402

APP = "relayproof"
SCHEMA = "relayproof/Note"


def register(node, schemas=(SCHEMA,)):
    """Register the app with its schemas and the `databases` extension."""
    node.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION, "app": APP, "access": {
        "read": list(schemas), "write": list(schemas), "extensions": ["databases"]}})


def post(node, path, body, extra_headers=None):
    """One call on the app socket. Returns the HTTP status and the reply."""
    headers = {"Content-Type": "application/json", "X-LastDB-App": APP, **(extra_headers or {})}
    status, raw, *_ = send_unix_request(Path(node.socket).with_name("apps.sock"), "POST", path, body, headers)
    try:
        return status, (json.loads(raw) if raw else {})
    except json.JSONDecodeError:
        return status, {"raw": raw[:300].decode("utf-8", "replace")}


def act(node, expect=200, **body):
    """One action of the `databases` extension. The reply, after the status is checked."""
    status, reply = post(node, "/app/x/databases", body)
    require(status == expect, f"{body.get('action')}: HTTP {status} {reply!r}, expected {expect}")
    return reply


def uploaded(node, database):
    """The relay holds every write in the spool of `database`, and there is one."""
    rows = node.call("/api/status")[0]["status"]["databases"]["all"]
    row = next((row for row in rows if row["id"] == database and row.get("state") == "open"), None)
    return row is not None and 0 < row["spool_head"] == row["spool_acked"]


class Member(Device):
    """One real node of a shared database. `db` is the shared database once it is created or accepted."""

    def __init__(self, name, args, out, relay):
        super().__init__(name, args, out, relay)
        self.node.environment["LASTDB_TTL_SWEEP_INTERVAL_SECS"] = "2"
        self.db = self.key = None

    def start(self):
        if not self.node.home.exists():
            self.init()
        super().start()
        register(self.node)
        self.key = node_key(self.node.socket)

    def post(self, path, body, extra_headers=None):
        return post(self.node, path, body, extra_headers)

    def act(self, **body):
        return act(self.node, **body)

    def create_database(self, name, description):
        """A new shared database with the schema of the app."""
        self.db = self.act(action="create", name=name)["database"]["id"]
        schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix=description)
        self.act(action="declare_schema", database=self.db, schema=schema)

    def join(self, owner):
        """Accept the owner's share link."""
        self.db = owner.db
        self.act(action="accept", link=owner.act(action="share_link", database=owner.db)["link"])

    def place(self, database):
        """The secret prefix the files of a shared database go to now. Each snapshot starts a new one."""
        path = self.node.home / "direct-r2" / database / "progress.json"
        return json.loads(path.read_text()).get("prefix") if path.is_file() else None

    def row(self, key):
        status, reply = self.post("/app/read", {"reads": [v1.point(SCHEMA, {"hash": key}, database=self.db)]})
        if status != 200:
            return None
        records = (reply.get("results") or [{}])[0].get("records") or []
        return records[0] if records else None

    def send(self, key, note, mid=None):
        """The write call for a new record. A node that may only propose gets 202 and the id `mid`."""
        item = v1.create_item(SCHEMA, {"hash": key}, {"id": key, "note": note}, database=self.db)
        return self.post("/app/write", v1.contract.write_request([item]),
                         extra_headers={"Idempotency-Key": mid or str(uuid.uuid4())})

    def put(self, key, note):
        """A new record, applied at once."""
        status, reply = self.send(key, note)
        require(status == 200 and reply.get("status") == "applied", f"{self.name} write {key}: HTTP {status} {reply!r}")

    def propose(self, key, note):
        """A new record by a node that may only propose: it waits. The id of the proposal."""
        mid = str(uuid.uuid4())
        status, reply = self.send(key, note, mid)
        require(status == 202 and reply.get("status") == "pending" and reply.get("mutation_id") == mid,
                f"{self.name} proposal {key}: HTTP {status} {reply!r}")
        return mid

    def write_status(self, mid):
        status, reply = self.post("/app/x/databases", {
            "action": "write_status", "database": self.db, "mutation_id": mid})
        return reply.get("status") if status == 200 else f"HTTP {status}"


def converge(members, key, note, writer):
    """Every node holds `key` with `note`, created and last updated by `writer`."""
    for member in members:
        def probe(member=member):
            row = member.row(key)
            return (row and held(row["record"]).get("note") == note
                    and (row.get("created_by"), row.get("updated_by")) == (writer, writer))
        wait(f"{member.name} to hold {key}={note} by {writer[:8]}", probe)


def dump(members):
    for member in members:
        print(f"{member.name} key={str(member.key)[:8]} sync status: {json.dumps(member.sync_status())[:3000]}", file=sys.stderr)
        print("\n".join(member.warnings()), file=sys.stderr)
