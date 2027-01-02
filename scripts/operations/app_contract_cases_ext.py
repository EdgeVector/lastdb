"""Extended app contract conformance cases registered into app_contract_cases.CASES."""
import base64
from datetime import datetime
import hashlib
import json
from pathlib import Path
import runpy
import secrets
import shutil
import tempfile

from ci.python_sdk_gen import render
from harness import send_unix_request
from v1_records import contract
from app_contract_cases import (
    APP, ENTRY, HASH, ITEM, OTHER, THING, App, case, create, field, held, item, require, schema,
)

BINDER = "contract-binder"
CHANGES_APP = "contract-changes"
RANKED_APP = "contract-ranked"
ASYM_APP = "contract-asym"
WRITE_ONLY_APP = "contract-write-only"
RANKED = f"{RANKED_APP}/Ranked"


def python_sdk():
    with tempfile.TemporaryDirectory() as directory:
        module = Path(directory) / "lastdb_app_python.py"
        module.write_text(render(), encoding="utf-8")
        return runpy.run_path(str(module))


def ranked_schema():
    order = ["severity", {"field": "updated", "order": "largest_first"}, "title"]
    return schema(RANKED, HASH,
                  field("item_id", "Stable identifier of the ranked item."),
                  field("state", "State bucket with compound typed ordering.",
                        key={"alternate_key": {"order_by": order}}),
                  field("severity", "Signed integer severity.", {"one_of": ["integer", "null"]}),
                  field("updated", "Timestamp ordered largest first.", "date_time"),
                  field("title", "Title tiebreaker that may hold #."))


def thing_schema():
    return schema(THING, HASH, field("thing_id", "Stable identifier of the thing."))


def ext_manifests():
    return [
        {"app_id": BINDER, "access": {"read": [ITEM], "write": [ITEM], "extensions": ["app_bind", "databases"]}, "schemas": []},
        {"app_id": CHANGES_APP, "access": {"read": [ITEM, ENTRY], "write": [ITEM, ENTRY], "extensions": ["changes"]}, "schemas": []},
        {"app_id": RANKED_APP, "access": {"read": [RANKED], "write": [RANKED], "extensions": []}, "schemas": [ranked_schema()]},
        {"app_id": ASYM_APP, "access": {"read": [ITEM], "write": [ENTRY], "extensions": []}, "schemas": []},
        {"app_id": WRITE_ONLY_APP, "access": {"read": [], "write": [ENTRY], "extensions": []}, "schemas": []},
    ]


def _sock_json(sock: Path, method: str, path: str, body=None, app_id=None, *, expect_refusal=False):
    headers = {"Content-Type": "application/json", "X-LastDB-Client": "app-contract-ext"}
    if app_id is not None:
        headers["X-LastDB-App"] = app_id
    status, raw, *_ = send_unix_request(sock, method, path, body, headers, timeout=60, unchecked=expect_refusal)
    return status, json.loads(raw)


def _bound_app(node, sock: Path):
    client = App(node, None)
    client.sock = sock
    return client


def cleanup_launcher_dirs(app):
    for path in list(getattr(app, "launcher_dirs", ())):
        shutil.rmtree(path, ignore_errors=True)


@case("bound-capability-socket")
def bound_capability_socket(app, tag, kept=False):
    binder = App(app.node, BINDER)
    other = App(app.node, OTHER)
    db_name, record_key = f"work-{tag}", f"bound-{tag}"
    db_ids = getattr(app, "bound_dbs", {})
    if not kept:
        app.refused("/app/x/app_bind", {"app": OTHER}, 403, "permission_denied")
        status, created = binder.post("/app/x/databases", contract.action_request("databases", "create", name=db_name))
        require(status == 200 and isinstance((created.get("database") or {}).get("id"), str),
                f"binder could not create named database {db_name}: {status} {created!r}")
        db_ids[tag] = created["database"]["id"]
        app.bound_dbs = db_ids
        status, declared = binder.post(
            "/app/x/databases",
            contract.action_request("databases", "declare_schema", database=db_name, app_id=OTHER, schema=thing_schema()),
        )
        require(status == 200 and declared.get("schema_name") == THING,
                f"binder could not declare {THING} in {db_name}: {status} {declared!r}")
    db_id = db_ids[tag]
    parent_bind = app.node.call("/api/apps/bind", {"app": BINDER})
    parent_sock = Path(parent_bind["socket"])
    ver_status, ver = _sock_json(parent_sock, "GET", "/app/version")
    require(ver_status == 200 and ver.get("app_api_version") == contract.APP_API_VERSION
            and set(ver) == {"app_api_version", "signer", "build", "extensions"},
            f"bound socket did not serve GET /app/version with its own reply: {ver_status} {ver!r}")
    shared_ver_status, shared_ver = _sock_json(app.sock, "GET", "/app/version", app_id=APP)
    require(shared_ver_status == 200 and shared_ver == ver,
            f"apps.sock did not serve the same GET /app/version: {shared_ver_status} {shared_ver!r}")
    connect_app = python_sdk()["connect_app"]
    for sock, app_id in ((parent_sock, None), (app.sock, APP)):
        client = connect_app(socket_path=str(sock), app_id=app_id)
        require(client.check_version() == ver, "Python SDK version differs from node")
        feature_status, features = client.call_with_status("appFeatures")
        operations = sorted(name for name, route in contract.ROUTES.items() if route["surface"] == "app")
        actions = {op: sorted(contract.ROUTES[op]["action_replies"]) for op in operations
                   if contract.ROUTES[op]["action_replies"]}
        require(feature_status == 200 and features["operations"] == operations and features.get("actions") == actions,
                "feature discovery must match app operations and their action tables")
        owner_status, owner_ver = _sock_json(sock, "GET", "/api/version", app_id=app_id, expect_refusal=True)
        require(owner_status == 404 and (owner_ver.get("error") or {}).get("code") == "not_found",
                f"an app socket served the owner route /api/version: {owner_status} {owner_ver!r}")
    wrong_status, wrong = _sock_json(parent_sock, "POST", "/app/version", {}, expect_refusal=True)
    require(wrong_status == 400 and (wrong.get("error") or {}).get("code") == "invalid_request",
            f"a known path with another method was not 400 invalid_request: {wrong_status} {wrong!r}")
    parent_client = _bound_app(app.node, parent_sock)
    parent_client.refused("/app/x/app_bind", {"app": OTHER, "launcher_dir": "bad-dir"}, 400, "invalid_request", app_id=None)

    launcher_name = f"lastdb-launched-{secrets.token_hex(16)}"
    launcher_dir = Path("/tmp") / launcher_name
    launcher_dir.mkdir(mode=0o700)
    launcher_dir.chmod(0o700)
    app.launcher_dirs = [*getattr(app, "launcher_dirs", ()), launcher_dir]

    status, child_bind = _sock_json(
        parent_sock, "POST", "/app/x/app_bind",
        {"app": OTHER, "database": db_name, "launcher_dir": launcher_name},
    )
    require(status == 200 and isinstance(child_bind.get("socket"), str),
            f"POST /app/x/app_bind failed: {status} {child_bind!r}")
    child_sock = Path(child_bind["socket"])
    expected_data = (app.node.root / "app-data" / OTHER / "data" / "databases" / db_id).resolve()
    require(child_sock.resolve().parent == launcher_dir.resolve()
            and (launcher_dir.stat().st_mode & 0o777) == 0o700
            and Path(child_bind["data_dir"]).resolve() == expected_data,
            f"delegated socket or data_dir mismatched: {child_bind!r} vs {expected_data}")
    cver_status, cver = _sock_json(child_sock, "GET", "/app/version")
    require(cver_status == 200 and cver == ver,
            f"delegated socket did not serve GET /app/version: {cver_status} {cver!r}")

    child = _bound_app(app.node, child_sock)
    child.refused("/app/read", {"reads": [{"kind": "key", "schema": THING, "key": {"hash": record_key}}]},
                  403, "permission_denied", app_id=APP)
    child.refused("/app/write", {"mutations": [create(THING, {"hash": f"spoof-{tag}"}, {"thing_id": "x"})]},
                  403, "permission_denied", app_id=APP)
    child.refused("/app/write", {"mutations": [item(f"denied-{tag}", None)]},
                  403, "permission_denied", app_id=None)
    denied_read = _sock_json(child_sock, "POST", "/app/read", {"reads": [{"kind": "key", "schema": ITEM, "key": {"hash": "x"}}]})
    require(denied_read[0] == 200 and (denied_read[1]["results"][0].get("error") or {}).get("code") == "permission_denied",
            f"bound socket allowed reading an ungranted schema: {denied_read!r}")

    if not kept:
        wstatus, wreply = _sock_json(
            child_sock, "POST", "/app/write",
            {"mutations": [create(THING, {"hash": record_key}, {"thing_id": record_key})]},
        )
        require(wstatus == 200 and wreply.get("status") == "applied" and wreply.get("written") == 1,
                f"bound database write failed: {wstatus} {wreply!r}")
    for selector in (None, db_name, db_id):
        query = {"kind": "key", "schema": THING, "key": {"hash": record_key}}
        if selector is not None:
            query["database"] = selector
        rstatus, rreply = _sock_json(child_sock, "POST", "/app/read", {"reads": [query]})
        rows = (rreply.get("results") or [{}])[0].get("records") or []
        require(rstatus == 200 and len(rows) == 1 and held(rows[0]["record"]) == {"thing_id": record_key},
                f"bound socket read with selector {selector!r} failed: {rstatus} {rreply!r}")
    cross_read = _sock_json(
        child_sock, "POST", "/app/read",
        {"reads": [{"kind": "key", "database": "default", "schema": THING, "key": {"hash": record_key}}]},
    )
    require(cross_read[0] == 200 and (cross_read[1]["results"][0].get("error") or {}).get("code") == "permission_denied",
            f"bound socket did not refuse another database on read: {cross_read!r}")
    child.refused(
        "/app/write",
        {"database": "default", "mutations": [create(THING, {"hash": f"cross-{tag}"}, {"thing_id": "x"})]},
        403, "permission_denied", app_id=None,
    )
    require(other.one(THING, {"hash": record_key}) is None,
            "bound database write leaked into the default database")
    in_named = other.read({"kind": "key", "database": db_name, "schema": THING, "key": {"hash": record_key}})[0].get("records") or []
    require(len(in_named) == 1 and held(in_named[0]["record"]) == {"thing_id": record_key},
            f"unbound read of {db_name} did not find bound write: {in_named!r}")


@case("changes-feed")
def changes_feed(app, tag, kept=False):
    follower = App(app.node, CHANGES_APP)
    windows = getattr(app, "changes_windows", {})
    k_keep, k_del, list_key = f"chg-keep-{tag}", f"chg-del-{tag}", f"chg-list-{tag}"
    if not kept:
        status, head_only = follower.post("/app/x/changes", {"limit": 0})
        require(status == 200 and head_only.get("changes") == [] and head_only.get("gap") is False
                and isinstance(head_only.get("head"), int) and isinstance(head_only.get("id"), str) and head_only["id"],
                f"initial head-only changes call failed: {status} {head_only!r}")
        start_head = head_only["head"]
        follower.write(item(k_keep, None, "keep"))
        del_rev = follower.write(item(k_del, None, "gone"))[0]
        follower.write(create(ENTRY, {"hash": list_key, "range": "01"},
                              {"list": list_key, "position": "01", "body": "E1"}))
        follower.write({"schema": ITEM, "op": "delete", "key": {"hash": k_del}, "revision": del_rev})
        follower.refused("/app/x/changes", {"after": start_head, "schemas": [THING]}, 403, "permission_denied")
        status, full = follower.post("/app/x/changes", {"after": start_head, "limit": 500})
        require(status == 200 and full.get("gap") is False and len(full.get("changes") or []) == 4,
                f"changes feed did not return all 4 mutations: {status} {full!r}")
        windows[tag] = (head_only["id"], start_head, full["changes"][-1]["seq"])
        app.changes_windows = windows

    feed_id, start_head, end_seq = windows[tag]
    p1_status, p1 = follower.post("/app/x/changes", {"after": start_head, "limit": 2})
    require(p1_status == 200 and p1.get("id") == feed_id and p1.get("gap") is False
            and len(p1.get("changes") or []) == 2 and p1["through"] == p1["changes"][-1]["seq"],
            f"first changes page invalid: {p1_status} {p1!r}")
    p2_status, p2 = follower.post("/app/x/changes", {"after": p1["through"], "limit": 2})
    require(p2_status == 200 and p2.get("id") == feed_id and len(p2.get("changes") or []) == 2
            and p2["changes"][-1]["seq"] == end_seq and p2["head"] >= end_seq,
            f"second changes page invalid: {p2_status} {p2!r}")
    observed = [(row["schema"], row["key"]["hash"], row["key"]["range"], row["deleted"])
                for row in p1["changes"] + p2["changes"]]
    expected = [
        (ITEM, k_keep, None, False),
        (ITEM, k_del, None, False),
        (ENTRY, list_key, "01", False),
        (ITEM, k_del, None, True),
    ]
    require(observed == expected, f"changes entries mismatched: {observed!r} != {expected!r}")
    f_status, filtered = follower.post("/app/x/changes", {"after": start_head, "limit": 500, "schemas": [ITEM]})
    in_window = [row for row in (filtered.get("changes") or []) if row["seq"] <= end_seq]
    require(f_status == 200 and [(r["key"]["hash"], r["deleted"]) for r in in_window]
            == [(k_keep, False), (k_del, False), (k_del, True)],
            f"schema-filtered changes mismatched: {f_status} {filtered!r}")


@case("file-transfer-progress")
def file_transfer_progress(app, tag, kept=False):
    feature_status, features = _sock_json(app.sock, "GET", "/app/features", app_id=app.app_id)
    require(feature_status == 200 and "transfersProgress" in (features.get("operations") or []),
            f"features must list transfersProgress: {feature_status} {features!r}")
    status, reply = app.post("/app/transfers", {})
    require(status == 200 and reply.get("transfers") == [],
            f"idle transfer progress must be an empty list: {status} {reply!r}")
    status, filtered = app.post(
        "/app/transfers",
        {"sha": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
    )
    require(status == 200 and filtered.get("transfers") == [],
            f"unknown sha must return an empty list: {status} {filtered!r}")
    app.refused("/app/transfers", {"sha": "not-a-sha"}, 400, "invalid_request")
    app.refused("/app/transfers", {"extra": True}, 400, "unknown_fields", unchecked=True)


@case("record-files-and-inline")
def record_files_and_inline(app, tag, kept=False):
    stage = app.node.root / "files-stage" / tag
    ext_path = stage / "doc.bin"
    ext_bytes = f"external-file-{tag}\n".encode("utf-8") * 32
    inl_bytes = f"inline-payload-{tag}:".encode("utf-8") + bytes(range(32))
    k_kept, k_clear, k_lost = f"f-kept-{tag}", f"f-clear-{tag}", f"f-lost-{tag}"
    if not kept:
        stage.mkdir(parents=True, mode=0o700)
        ext_path.write_bytes(ext_bytes)
        inl_path = stage / "thumb.bin"
        inl_path.write_bytes(inl_bytes)
        lost_path = stage / "vanish.bin"
        lost_path.write_bytes(b"temporary external bytes")
        escape = stage / "home-link"
        escape.symlink_to(app.node.home / "identity.key")
        for field in ("file", "inline_file"):
            app.refused("/app/write", {"mutations": [{**item(f"bad-{field}-{tag}", None), field: {"path": str(escape)}}]},
                        400, "invalid_request")
        require(app.one(ITEM, {"hash": f"bad-file-{tag}"}) is None, "refused symlink write stored a record")

        file_link = {"path": str(ext_path), "name": "doc.bin", "media_type": "application/octet-stream"}
        inl_link = {"path": str(inl_path), "name": "thumb.bin", "media_type": "application/octet-stream"}
        rev_kept = app.write({**item(k_kept, None, "v1"), "file": file_link, "inline_file": inl_link})[0]
        rev_clear = app.write({**item(k_clear, None, "v1"), "file": file_link, "inline_file": inl_link})[0]
        app.write({**item(k_lost, None, "v1"), "file": {"path": str(lost_path), "name": "vanish.bin", "media_type": "text/plain"}})
        inl_path.unlink()
        lost_path.unlink()
        app.write({**item(k_kept, None, "v2"), "op": "replace", "revision": rev_kept})
        app.write({**item(k_clear, None, "v2"), "op": "replace", "revision": rev_clear, "file": None, "inline_file": None})

    ext_real = str(ext_path.resolve(strict=True))
    want_inline = {
        "name": "thumb.bin",
        "media_type": "application/octet-stream",
        "size": len(inl_bytes),
        "blob_id": hashlib.sha256(inl_bytes).hexdigest(),
        "data": base64.b64encode(inl_bytes).decode("ascii"),
    }
    plain_file = {"name": "doc.bin", "media_type": "application/octet-stream", "size": len(ext_bytes), "local": ext_real}
    pages = app.read(
        {"kind": "key", "schema": ITEM, "key": {"hash": k_kept}},
        {"kind": "key", "schema": ITEM, "key": {"hash": k_kept}, "file": True},
        {"kind": "key", "schema": ITEM, "key": {"hash": k_clear}, "file": True},
        {"kind": "key", "schema": ITEM, "key": {"hash": k_lost}},
        {"kind": "key", "schema": ITEM, "key": {"hash": k_lost}, "file": True},
        {"kind": "key", "schema": ITEM, "key": {"hash": k_kept}, "file": True, "file_dir": str(stage)},
    )
    r0, r1, r2, r3 = (pages[idx]["records"][0] for idx in range(4))
    require(r0["file"] == plain_file and r0["inline_file"] == want_inline,
            f"plain read of file + inline_file differed: {r0!r}")
    require(r1["file"] == {**plain_file, "path": ext_real} and Path(r1["file"]["path"]).read_bytes() == ext_bytes
            and r1["inline_file"] == want_inline,
            f"file: true read of file + inline_file differed: {r1!r}")
    require(r2["file"] is None and r2["inline_file"] is None and held(r2["record"])["body"] == "v2",
            f"clearing file + inline_file left data behind: {r2!r}")
    require(r3["file"]["local"] is None and (pages[4].get("error") or {}).get("code") == "not_found",
            f"missing external file was not reported properly: {r3!r} {pages[4]!r}")
    require((pages[5].get("error") or {}).get("code") == "invalid_request",
            f"file_dir on app socket was not refused: {pages[5]!r}")


def _instant(stamp: str) -> float:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


@case("compound-alternate-key-order")
def compound_alternate_key_order(app, tag, kept=False):
    ranked = App(app.node, RANKED_APP)
    state = f"open-{tag}"
    specs = {
        f"rk-{tag}-a": {"severity": 10, "updated": "2026-11-30T10:00:00Z", "title": "b#1"},
        f"rk-{tag}-b": {"severity": -5, "updated": "2026-11-29T23:00:00-05:00", "title": "z"},
        f"rk-{tag}-c": {"severity": 2, "updated": "2026-11-30T12:30:00+02:00", "title": "a#b"},
        f"rk-{tag}-d": {"severity": 2, "updated": "2026-11-30T10:30:00Z", "title": "a"},
        f"rk-{tag}-e": {"severity": 2, "updated": "2026-12-01T00:00:00+00:00", "title": "m#"},
        f"rk-{tag}-f": {"severity": 100, "updated": "2026-11-30T09:59:59.5Z", "title": "#"},
        f"rk-{tag}-sparse": {"severity": None, "updated": "2026-12-01T00:00:00Z", "title": "skip"},
    }
    gone = f"rk-{tag}-gone"
    if not kept:
        mutations = [
            create(RANKED, {"hash": key}, {"item_id": key, "state": state, **fields})
            for key, fields in specs.items()
        ]
        mutations.append(create(
            RANKED, {"hash": gone},
            {"item_id": gone, "state": state, "severity": 1, "updated": "2026-11-30T10:00:00Z", "title": "gone"},
        ))
        revs = ranked.write(*mutations)
        ranked.write({"schema": RANKED, "op": "delete", "key": {"hash": gone}, "revision": revs[-1]})

    indexed = {k: v for k, v in specs.items() if v["severity"] is not None}
    expected = [
        key for *_, key in sorted(
            (v["severity"], -_instant(v["updated"]), v["title"], key) for key, v in indexed.items()
        )
    ]
    full = ranked.read({"kind": "range", "schema": RANKED, "via": "state", "range": {"kind": "all", "hash": state}})[0]
    require([r["key"]["hash"] for r in full["records"]] == expected,
            f"compound order_by read differed: {[r['key']['hash'] for r in full['records']]!r} != {expected!r}")

    paged, cursor = [], None
    for _ in range(len(expected) + 1):
        query = {"kind": "range", "schema": RANKED, "via": "state", "range": {"kind": "all", "hash": state}, "limit": 2}
        if cursor is not None:
            query["cursor"] = cursor
        page = ranked.read(query)[0]
        require(len(page["records"]) <= 2, f"compound page exceeded limit: {page!r}")
        paged.extend(r["key"]["hash"] for r in page["records"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    require(paged == expected and cursor is None, f"paged compound order_by differed: {paged!r} != {expected!r}")

    bounded = ranked.read(
        {"kind": "range", "schema": RANKED, "via": "state", "range": {"kind": "field_from", "hash": state, "start": [2], "end": [100]}},
        {"kind": "range", "schema": RANKED, "via": "state", "range": {"kind": "field_prefix", "hash": state, "prefix": [2, "2026-11-30T10:30:00Z"]}, "keys_only": True},
    )
    want_mid = [k for k in expected if 2 <= indexed[k]["severity"] < 100]
    want_tie = [f"rk-{tag}-d", f"rk-{tag}-c"]
    require([r["key"]["hash"] for r in bounded[0]["records"]] == want_mid,
            f"compound range bounds differed: {bounded[0]!r} vs {want_mid!r}")
    require([k["hash"] for k in bounded[1]["keys"]] == want_tie,
            f"compound instant-tie prefix differed: {bounded[1]!r} vs {want_tie!r}")


@case("asymmetric-access-and-restricted-schemas")
def asymmetric_access_and_restricted_schemas(app, tag, kept=False):
    asym = App(app.node, ASYM_APP)
    writer_only = App(app.node, WRITE_ONLY_APP)
    list_key = f"asym-list-{tag}"
    if not kept:
        app.write(item(f"asym-item-{tag}", None, "readable"))
        asym.refused("/app/write", {"mutations": [item(f"asym-denied-{tag}", None)]}, 403, "permission_denied")
        asym.write(create(ENTRY, {"hash": list_key, "range": "a"},
                          {"list": list_key, "position": "a", "body": "from-asym"}))
        writer_only.write(create(ENTRY, {"hash": list_key, "range": "b"},
                                 {"list": list_key, "position": "b", "body": "from-write-only"}))

    row = asym.one(ITEM, {"hash": f"asym-item-{tag}"})
    require(row and held(row["record"])["body"] == "readable", f"read-granted app could not read {ITEM}: {row!r}")
    denied_asym = asym.read({"kind": "key", "schema": ENTRY, "key": {"hash": list_key, "range": "a"}})[0]
    require((denied_asym.get("error") or {}).get("code") == "permission_denied",
            f"write-only grant on {ENTRY} allowed /app/read: {denied_asym!r}")
    denied_wo = writer_only.read({"kind": "key", "schema": ENTRY, "key": {"hash": list_key, "range": "b"}})[0]
    require((denied_wo.get("error") or {}).get("code") == "permission_denied",
            f"write-only app was allowed /app/read: {denied_wo!r}")
    entries = app.read({"kind": "range", "schema": ENTRY, "range": {"kind": "all", "hash": list_key}})[0]["records"]
    require([held(r["record"])["body"] for r in entries] == ["from-asym", "from-write-only"],
            f"asymmetric writes were not durable across rounds: {entries!r}")

    status, meta = asym.post("/app/x/databases", contract.action_request(
        "databases", "schemas", include_full=True, include_definition_ids=True))
    names = [s.get("name") for s in (meta.get("schemas") or [])]
    require(status == 200 and names == [ITEM] and meta.get("count") == 1 and "user_hash" not in meta
            and isinstance(meta["schemas"][0].get("definition_id"), str),
            f"restricted databases schemas reply leaked or omitted metadata: {status} {meta!r}")
    asym.refused("/app/x/databases", contract.action_request("databases", "list"), 403, "permission_denied")
    asym.refused("/app/x/databases", contract.action_request("databases", "schemas", database="default"), 403, "permission_denied")
    writer_only.refused("/app/x/databases", contract.action_request("databases", "schemas"), 403, "permission_denied")
