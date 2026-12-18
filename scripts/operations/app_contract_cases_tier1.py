"""Tier-1 app contract conformance cases registered into app_contract_cases.CASES."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys

from v1_records import contract
from app_contract_cases import (
    ENTRY, HASH, ITEM, THING, App, case, create, field, held, item, require, schema,
)
from app_contract_cases_ext import BINDER
from app_contract_stdio import command as cli_json, run_command as cli_run

SORTED_APP = "contract-sorted"
SORTED = f"{SORTED_APP}/Metric"
WILD_READ_APP = "contract-wild-read"
WILD_WRITE_APP = "contract-wild-write"
EVOLVE_APP = "contract-evolve"
EVOLVE = f"{EVOLVE_APP}/Doc"
LAUNCHER_APP = "contract-launcher"
LAUNCHER_SCHEMA = f"{LAUNCHER_APP}/Note"
ROUND_BANDS = {"first": 0, "clean": 1, "crash": 2}

# Managed launcher app under test speaks the socket API itself (no harness on its path).
LAUNCHER_BIN = """\
import http.client, json, os, socket, sys

if len(sys.argv) >= 2 and sys.argv[1] == "probe":
    print("ok")
    raise SystemExit(0)

class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=30)
        self._path = path
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(30)
        self.sock.connect(self._path)

def call(sock_path, method, path, body=None):
    conn = UnixHTTP(sock_path)
    headers = {"X-LastDB-Client": "contract-launcher"}
    payload = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload = json.dumps(body).encode("utf-8")
    conn.request(method, path, body=payload, headers=headers)
    resp = conn.getresponse()
    raw = resp.read().decode("utf-8")
    conn.close()
    return resp.status, json.loads(raw)

sock = os.environ["LASTDB_SOCKET_PATH"]
app_id = os.environ["LASTDB_APP"]
data_dir = os.environ["LASTDB_APP_DATA"]
assert app_id == "contract-launcher", app_id
assert os.path.isdir(data_dir), data_dir
st, ver = call(sock, "GET", "/app/version")
assert st == 200 and isinstance(ver.get("app_api_version"), int) and ver["app_api_version"] > 0, (st, ver)
dst, denied = call(sock, "POST", "/app/read", {"reads": [{"kind": "key", "schema": "contract-other/Thing", "key": {"hash": "x"}}]})
assert dst == 200 and (denied["results"][0].get("error") or {}).get("code") == "permission_denied", (dst, denied)
mode, key = sys.argv[1], sys.argv[2]
if mode == "write":
    body = sys.argv[3]
    wst, wrep = call(sock, "POST", "/app/write", {"mutations": [{
        "schema": "contract-launcher/Note", "op": "create",
        "key": {"hash": key}, "record": {"note_id": key, "body": body},
    }]})
    assert wst == 200 and wrep.get("status") == "applied" and wrep.get("written") == 1, (wst, wrep)
    print(json.dumps({"app": app_id, "socket": sock, "data": data_dir, "written": 1}))
elif mode == "read":
    rst, rrep = call(sock, "POST", "/app/read", {"reads": [{"kind": "key", "schema": "contract-launcher/Note", "key": {"hash": key}}]})
    assert rst == 200, (rst, rrep)
    rows = (rrep.get("results") or [{}])[0].get("records") or []
    rec = rows[0]["record"] if rows else None
    print(json.dumps({"app": app_id, "socket": sock, "data": data_dir, "record": rec}))
else:
    raise SystemExit(f"unknown mode: {mode}")
"""


def sorted_schema():
    return schema(SORTED, HASH,
                  field("metric_id", "Stable identifier of the metric."),
                  field("score", "Score ordered ascending.", {"one_of": ["integer", "null"]},
                        key={"sorted": "ascending"}),
                  field("updated_at", "Timestamp ordered largest first.", {"one_of": ["date_time", "null"]},
                        key={"sorted": "largest_first"}))


def evolve_schema(category_key=False, priority_sorted=None, extra_key=False):
    return schema(EVOLVE, HASH,
                  field("doc_id", "Stable identifier of the document."),
                  field("category", "Category field for dynamic alternate key.",
                        key={"alternate_key": True} if category_key else None),
                  field("priority", "Priority field for dynamic sorted key.", "integer",
                        key={"sorted": priority_sorted} if priority_sorted else None),
                  field("extra_tag", "Extra tag for cross-namespace sparse key addition.",
                        key={"alternate_key": True} if extra_key else None))


def tier1_manifests():
    return [
        {"app_id": SORTED_APP, "access": {"read": [SORTED], "write": [SORTED], "extensions": []}, "schemas": [sorted_schema()]},
        {"app_id": WILD_READ_APP, "access": {"read": "*", "write": [], "extensions": ["changes"]}, "schemas": []},
        {"app_id": WILD_WRITE_APP, "access": {"read": [], "write": "*", "extensions": []}, "schemas": []},
        {"app_id": EVOLVE_APP, "access": {"read": [EVOLVE], "write": [EVOLVE], "extensions": []}, "schemas": [evolve_schema()]},
    ]


def _instant(stamp: str) -> float:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def _sorted_round_specs(tag: str):
    band = ROUND_BANDS[tag]
    base = band * 1000
    year = 2026 + band
    return {
        f"sr-{tag}-a": {"score": base - 5, "updated_at": f"{year}-06-01T10:00:00Z"},
        f"sr-{tag}-b": {"score": base + 10, "updated_at": f"{year}-06-02T12:00:00+02:00"},
        f"sr-{tag}-c": {"score": base + 10, "updated_at": f"{year}-06-03T08:00:00Z"},
        f"sr-{tag}-d": {"score": base + 50, "updated_at": f"{year}-06-02T10:00:00Z"},
        f"sr-{tag}-null": {"score": None, "updated_at": None},
    }


@case("sorted-field-range")
def sorted_field_range(app, tag, kept=False):
    client = App(app.node, SORTED_APP)
    band = ROUND_BANDS[tag]
    base, year = band * 1000, 2026 + band
    specs = _sorted_round_specs(tag)
    gone = f"sr-{tag}-gone"
    if not kept:
        muts = [create(SORTED, {"hash": k}, {"metric_id": k, **v}) for k, v in specs.items()]
        muts.append(create(SORTED, {"hash": gone}, {"metric_id": gone, "score": base + 20, "updated_at": f"{year}-06-04T00:00:00Z"}))
        revs = client.write(*muts)
        client.write({"schema": SORTED, "op": "delete", "key": {"hash": gone}, "revision": revs[-1]})

    indexed = {k: v for k, v in specs.items() if v["score"] is not None}
    want_asc = [k for _, k in sorted((v["score"], k) for k, v in indexed.items())]
    want_desc = [k for _, k in sorted((-_instant(v["updated_at"]), k) for k, v in indexed.items())]

    pages = client.read(
        {"kind": "range", "schema": SORTED, "via": "score", "range": {"kind": "field_from", "start": [base - 10], "end": [base + 100]}},
        {"kind": "range", "schema": SORTED, "via": "score", "range": {"kind": "field_from", "start": [base + 10], "end": [base + 50]}, "keys_only": True},
        {"kind": "range", "schema": SORTED, "via": "updated_at", "range": {"kind": "field_from", "start": [f"{year}-06-05T00:00:00Z"], "end": [f"{year}-06-01T00:00:00Z"]}},
        {"kind": "range", "schema": SORTED, "via": "score", "range": {"kind": "all", "hash": "10"}},
    )
    require([r["key"]["hash"] for r in pages[0]["records"]] == want_asc,
            f"ascending sorted range differed: {pages[0]!r} vs {want_asc!r}")
    require([k["hash"] for k in pages[1]["keys"]] == [f"sr-{tag}-b", f"sr-{tag}-c"],
            f"bounded keys_only sorted range differed: {pages[1]!r}")
    require([r["key"]["hash"] for r in pages[2]["records"]] == want_desc,
            f"largest_first sorted range differed: {pages[2]!r} vs {want_desc!r}")
    require((pages[3].get("error") or {}).get("code") == "invalid_request",
            f"sorted field accepted hash parameter: {pages[3]!r}")

    paged, cursor = [], None
    for _ in range(len(want_asc) + 1):
        query = {"kind": "range", "schema": SORTED, "via": "score", "range": {"kind": "field_from", "start": [base - 10], "end": [base + 100]}, "limit": 2}
        if cursor is not None:
            query["cursor"] = cursor
        page = client.read(query)[0]
        require(len(page["records"]) <= 2, f"sorted page exceeded limit: {page!r}")
        paged.extend(r["key"]["hash"] for r in page["records"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    require(paged == want_asc and cursor is None, f"paged sorted range differed: {paged!r} vs {want_asc!r}")


@case("wildcard-schema-access")
def wildcard_schema_access(app, tag, kept=False):
    wild_read = App(app.node, WILD_READ_APP)
    wild_write = App(app.node, WILD_WRITE_APP)
    item_key, thing_key = f"wild-item-{tag}", f"wild-thing-{tag}"
    if not kept:
        wild_write.write(item(item_key, f"wild-{tag}", "from-wild"), create(THING, {"hash": thing_key}, {"thing_id": thing_key}))
        wild_read.refused("/app/write", {"mutations": [item(f"wild-deny-{tag}", None)]}, 403, "permission_denied")
        wild_read.refused("/app/write", {"mutations": [create(THING, {"hash": f"wild-deny-{tag}"}, {"thing_id": "x"})]}, 403, "permission_denied")
        denied = wild_write.read({"kind": "key", "schema": ITEM, "key": {"hash": item_key}}, {"kind": "key", "schema": THING, "key": {"hash": thing_key}})
        require(all((r.get("error") or {}).get("code") == "permission_denied" for r in denied),
                f"write-only wildcard app was allowed to read: {denied!r}")

    rows = wild_read.read({"kind": "key", "schema": ITEM, "key": {"hash": item_key}}, {"kind": "key", "schema": THING, "key": {"hash": thing_key}})
    require(held(rows[0]["records"][0]["record"])["body"] == "from-wild"
            and held(rows[1]["records"][0]["record"])["thing_id"] == thing_key,
            f"wildcard read app could not read across schemas: {rows!r}")
    st, meta = wild_read.post("/app/x/databases", contract.action_request("databases", "schemas"))
    names = {s.get("name") for s in (meta.get("schemas") or [])}
    require(st == 200 and {ITEM, ENTRY, THING, SORTED} <= names,
            f"wildcard read databases schemas omitted installed schemas: {st} {names!r}")
    cst, chg = wild_read.post("/app/x/changes", {"after": 0, "limit": 500})
    seen = {row["schema"] for row in (chg.get("changes") or [])}
    require(cst == 200 and {ITEM, THING} <= seen, f"wildcard read changes omitted schemas: {cst} {seen!r}")


@case("record-author-attribution")
def record_author_attribution(app, tag, kept=False):
    st, ident = app.post("/app/x/mailbox", contract.action_request("mailbox", "identity"))
    node_key = ident.get("signer") if isinstance(ident, dict) else None
    require(st == 200 and isinstance(node_key, str) and len(node_key) == 64
            and all(c in "0123456789abcdef" for c in node_key),
            f"could not read node_key from mailbox identity: {st} {ident!r}")
    name, list_key = f"author-{tag}", f"author-list-{tag}"
    if not kept:
        rev = app.write(item(name, name, "v1"))[0]
        row = app.one(ITEM, {"hash": name})
        require(row and row.get("created_by") == node_key and row.get("updated_by") == node_key,
                f"create did not attribute node_key: {row!r}")
        app.write({**item(name, name, "v2"), "op": "replace", "revision": rev})
        app.write(create(ENTRY, {"hash": list_key, "range": "a"}, {"list": list_key, "position": "a", "body": "A"}))

    pages = app.read(
        {"kind": "key", "schema": ITEM, "key": {"hash": name}},
        {"kind": "range", "schema": ITEM, "via": "tag", "range": {"kind": "all", "hash": name}},
        {"kind": "range", "schema": ENTRY, "range": {"kind": "all", "hash": list_key}},
    )
    for idx, page in enumerate(pages):
        recs = page.get("records") or []
        require(len(recs) == 1 and recs[0].get("created_by") == node_key and recs[0].get("updated_by") == node_key,
                f"author attribution missing or mismatched on read {idx}: {page!r}")


@case("dynamic-field-key-evolution")
def dynamic_field_key_evolution(app, tag, kept=False):
    client = App(app.node, EVOLVE_APP)
    binder = App(app.node, BINDER)
    k1, k2 = f"ev-{tag}-1", f"ev-{tag}-2"
    cat, extra = f"cat-{tag}", f"x-{tag}"
    band = ROUND_BANDS[tag] * 100
    if not kept:
        client.write(
            create(EVOLVE, {"hash": k1}, {"doc_id": k1, "category": cat, "priority": band + 10, "extra_tag": extra}),
            create(EVOLVE, {"hash": k2}, {"doc_id": k2, "category": cat, "priority": band + 30, "extra_tag": extra}),
        )
        if tag == "first":
            pre = client.read({"kind": "range", "schema": EVOLVE, "via": "category", "range": {"kind": "all", "hash": cat}})[0]
            require((pre.get("error") or {}).get("code") == "invalid_request",
                    f"unmarked field accepted via read: {pre!r}")
            app.declare_schema(EVOLVE_APP, evolve_schema(category_key=True, priority_sorted="ascending"))
            by_cat = client.read({"kind": "range", "schema": EVOLVE, "via": "category", "range": {"kind": "all", "hash": cat}})[0]
            require(sorted(r["key"]["hash"] for r in by_cat["records"]) == [k1, k2],
                    f"added alternate_key did not backfill existing records: {by_cat!r}")
            asc = client.read({"kind": "range", "schema": EVOLVE, "via": "priority", "range": {"kind": "field_from", "start": [band], "end": [band + 50]}})[0]
            require([r["key"]["hash"] for r in asc["records"]] == [k1, k2],
                    f"added ascending sorted key did not backfill in order: {asc!r}")
            binder.refused(
                "/app/x/databases",
                contract.action_request("databases", "declare_schema", app_id=EVOLVE_APP,
                                        schema=evolve_schema(category_key=True, priority_sorted="largest_first")),
                403, "permission_denied",
            )
            st, rep = binder.post(
                "/app/x/databases",
                contract.action_request("databases", "declare_schema", app_id=EVOLVE_APP,
                                        schema=evolve_schema(extra_key=True)),
            )
            require(st == 200 and rep.get("schema_name") == EVOLVE,
                    f"cross-namespace sparse key add failed: {st} {rep!r}")
            by_extra = client.read({"kind": "range", "schema": EVOLVE, "via": "extra_tag", "range": {"kind": "all", "hash": extra}})[0]
            require(sorted(r["key"]["hash"] for r in by_extra["records"]) == [k1, k2],
                    f"cross-namespace sparse alternate_key did not backfill: {by_extra!r}")
            app.declare_schema(EVOLVE_APP, evolve_schema(category_key=True, priority_sorted="largest_first", extra_key=False))

    pages = client.read(
        {"kind": "range", "schema": EVOLVE, "via": "category", "range": {"kind": "all", "hash": cat}},
        {"kind": "range", "schema": EVOLVE, "via": "priority", "range": {"kind": "field_from", "start": [band + 50], "end": [band]}},
        {"kind": "range", "schema": EVOLVE, "via": "extra_tag", "range": {"kind": "all", "hash": extra}},
    )
    require(sorted(r["key"]["hash"] for r in pages[0]["records"]) == [k1, k2],
            f"evolved category alternate_key read failed: {pages[0]!r}")
    require([r["key"]["hash"] for r in pages[1]["records"]] == [k2, k1],
            f"evolved largest_first priority read failed: {pages[1]!r}")
    require((pages[2].get("error") or {}).get("code") == "invalid_request",
            f"removed extra_tag mark still served reads: {pages[2]!r}")


@case("managed-app-launcher")
def managed_app_launcher(app, tag, kept=False):
    node = app.node
    apps_root = node.root / "managed-apps"
    env = dict(node.environment, LASTDB_APPS_ROOT=str(apps_root), LASTDB_HOME=str(node.home))
    bin_dir = Path(env["HOME"]) / ".local" / "bin"
    if not getattr(app, "managed_launcher_installed", False):
        bin_dir.mkdir(parents=True, exist_ok=True)
        lastdb_link = bin_dir / "lastdb"
        if not lastdb_link.exists():
            lastdb_link.symlink_to(node.binaries / "lastdb")
        source = node.root / "managed-launcher-source"
        (source / "bin").mkdir(parents=True, exist_ok=True)
        exe = source / "bin" / LAUNCHER_APP
        exe.write_text("#!" + sys.executable + "\n" + LAUNCHER_BIN)
        exe.chmod(0o755)
        manifest = {
            "app_id": LAUNCHER_APP, "version": "0.0.1", "app_api_version": contract.APP_API_VERSION,
            "metadata": {"display_name": "Contract launcher", "description": "Managed launcher conformance app."},
            "access": {"read": [LAUNCHER_SCHEMA], "write": [LAUNCHER_SCHEMA], "extensions": []},
            "schemas": [schema(LAUNCHER_SCHEMA, HASH, field("note_id", "Stable note identifier."),
                               field("body", "Note text."))],
            "install": {
                "links": [{"source": "bin/" + LAUNCHER_APP, "command": LAUNCHER_APP}],
                "probe": [{"argv": ["./bin/" + LAUNCHER_APP, "probe"], "timeout_ms": 15_000}],
            },
        }
        contract.validate("AppManifest", manifest)
        (source / "lastdb-app.json").write_text(json.dumps(manifest) + "\n")
        cli_json(node, env, "app", "install", "--from-checkout", str(source), "--accept-install", "--json")
        app.managed_launcher_installed = True

    key, body = f"ln-{tag}", f"body-{tag}"
    expected_data = (apps_root / LAUNCHER_APP / "data").resolve()
    home_real = node.home.resolve()

    if not kept:
        w = cli_run(node, env, "app", "run", LAUNCHER_APP, LAUNCHER_APP, "write", key, body)
        require(w.returncode == 0, f"lastdb app run write failed: {w.stderr[-1000:]}")
        wdata = json.loads(w.stdout)
        require(wdata["app"] == LAUNCHER_APP and Path(wdata["data"]).resolve() == expected_data
                and not Path(wdata["socket"]).resolve().is_relative_to(home_real),
                f"app run env or socket invalid: {wdata!r}")

    link = bin_dir / LAUNCHER_APP
    require(link.is_symlink(), f"installed command link missing: {link}")
    r = subprocess.run([str(link), "read", key], env=env, capture_output=True, text=True, timeout=60, check=False)
    require(r.returncode == 0, f"command-link launch failed: {r.stderr[-1000:]}")
    rdata = json.loads(r.stdout)
    require(rdata["app"] == LAUNCHER_APP and Path(rdata["data"]).resolve() == expected_data
            and not Path(rdata["socket"]).resolve().is_relative_to(home_real)
            and held(rdata["record"]) == {"note_id": key, "body": body},
            f"command-link read returned unexpected result: {rdata!r}")
