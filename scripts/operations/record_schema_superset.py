"""Two-level Declaration -> Schema superset proof over apps.sock (/v1/x/databases).

Proves Tom's approved Declaration (by hash) -> Schema superset (by name) model:
1. App A declares `superset-a/Item` with `{a, b (alternate_key)}`.
2. App B (cross-namespace on apps.sock with `databases` extension) declares
   `superset-a/Item` with `{a, c (sorted)}` -> merges into superset `{a, b, c}`,
   preserving `b`'s `alternate_key`, preserving `a`'s description when omitted,
   and sparsely indexing `c` (records missing `c` have no `c` entry).
3. App B re-declaring `superset-a/Item` with `{a}` (no `field_keys`) returns
   `resolution: "reuse"` with the superset `definition_id`/`identity_hash` and
   does NOT wipe `b`'s `alternate_key` or `c`'s `sorted` key.
4. App B attempting to modify `b`'s existing `field_key` (via field-object syntax
   or `field_keys` map with `alternate_key: false`) or set `retention` is
   rejected with HTTP 403 `permission_denied`.
5. Breaking core/field changes (type mismatch, conflicting non-empty description,
   `file_required` mismatch) are rejected with HTTP 409 `conflict`.
6. Same-namespace App A re-declaring its subset `{a, b (alternate_key)}` returns
   `reuse` and preserves App B's `c` field and `c`'s `sorted` key; removing `b`'s
   mark removes only `b` while preserving `c` and `c`'s `sorted` key.
7. Cross-namespace App B instantiating a new schema `superset-a/Fresh` with an
   `alternate_key` mark succeeds.
"""
import json
import time

import record_app_api_calls
import v1_records as v1
from record_app_api_calls import create
from record_runs import require

APP_A = "superset-a"
APP_B = "superset-b"
SCHEMA = f"{APP_A}/Item"
FRESH = f"{APP_A}/Fresh"
HARDENED = f"{APP_A}/Hardened"
NO_FIELDS = f"{APP_A}/NoFieldsList"
PRIMARY_HASH = {"primary": {"kind": "hash"}, "alternates": {}}

DECL_A = {
    "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
    "fields": {
        "a": {"type": "String", "description": "item id"},
        "b": {"type": "String", "alternate_key": True},
    },
}
DECL_B = {
    "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
    "fields": {
        "a": {"type": "String"},
        "c": {"type": "String", "sorted": "ascending"},
    },
}
SUBSET_B = {
    "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
    "fields": {"a": {"type": "String"}},
}


def exercise(node, sock, database):
    register_app(node, APP_A, [SCHEMA, FRESH, HARDENED, NO_FIELDS])
    register_app(node, APP_B, [SCHEMA, FRESH, HARDENED, NO_FIELDS])
    row = prove_additive_union(sock, database)
    prove_reuse_without_wiping(sock, database, row)
    prove_cross_namespace_refusals(sock, database)
    prove_same_namespace_control(sock, database)
    prove_owner_socket_cross_namespace_attribution(node, sock, database)
    prove_cross_namespace_hardening(sock, database)
    prove_omitted_fields_list_merge(sock, database)
    prove_cross_namespace_fresh_schema(sock, database)
    print("Schema superset: additive field union, sparse cross-namespace field_keys, "
          "reuse without wiping, 403 key-edit/retention/narrowing refusals, owner-socket "
          "X-LastDB-App attribution, squat protection, and same-namespace control passed",
          flush=True)


def prove_additive_union(sock, database):
    first = declare_ok(sock, APP_A, database, DECL_A, expect_resolution="register")
    require(first.get("schema_name") == SCHEMA, f"unexpected schema_name: {first!r}")
    write_record(sock, APP_A, database, "r0", {"a": "r0", "b": "tag-0"})

    merged = declare_ok(sock, APP_B, database, DECL_B, app_id=APP_A, expect_resolution="register")
    row = fetch_schema(sock, APP_B, database, SCHEMA)
    require(row.get("fields") == ["a", "b", "c"], f"expected union fields [a, b, c]: {row!r}")
    require(row.get("field_descriptions", {}).get("a") == "item id",
            f"omitted description wiped installed description: {row!r}")
    require(row.get("field_keys") == {"b": {"alternate_key": True}, "c": {"sorted": "ascending"}},
            f"merged field_keys mismatch: {row.get('field_keys')!r}")
    require(merged.get("definition_id") == row.get("definition_id")
            and merged.get("identity_hash") == row.get("identity_hash"),
            f"declare reply identity differs from stored superset: {merged!r} vs {row!r}")

    write_record(sock, APP_B, database, "r1", {"a": "r1", "b": "tag-1", "c": "2026-01-01"})
    write_record(sock, APP_B, database, "r2", {"a": "r2", "b": "tag-2"})
    write_record(sock, APP_B, database, "r3", {"a": "r3", "b": "tag-3", "c": "2025-12-31"})
    require(read_via_hash(sock, APP_B, database, "b", "tag-0") == ["r0"], "r0 missing via b")
    require(read_via_hash(sock, APP_B, database, "b", "tag-1") == ["r1"], "r1 missing via b")
    require(read_via_sorted(sock, APP_B, database, "c") == ["r3", "r1"],
            "sparse sorted index c did not return [r3, r1]")
    return row


def prove_reuse_without_wiping(sock, database, row):
    reused = declare_ok(sock, APP_B, database, SUBSET_B, app_id=APP_A, expect_resolution="reuse")
    require(reused.get("definition_id") == row.get("definition_id")
            and reused.get("identity_hash") == row.get("identity_hash"),
            f"reuse reply did not report superset identity: {reused!r}")
    require(read_via_hash(sock, APP_B, database, "b", "tag-1") == ["r1"],
            "cross-namespace subset declaration wiped alternate_key b")
    require(read_via_sorted(sock, APP_B, database, "c") == ["r3", "r1"],
            "cross-namespace subset declaration wiped sorted key c")
    same_mark_b = {
        "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String"}, "b": {"type": "String", "alternate_key": True}},
    }
    declare_ok(sock, APP_B, database, same_mark_b, app_id=APP_A, expect_resolution="reuse")


def prove_cross_namespace_refusals(sock, database):
    edit_mark_obj = {
        "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String"}, "b": {"type": "String", "sorted": "ascending"}},
    }
    key_msg = f"app '{APP_B}' may not modify existing field_key 'b' on namespace '{APP_A}'"
    expect_refused(sock, APP_B, {
        "action": "declare_schema", "database": database, "app_id": APP_A, "schema": edit_mark_obj,
    }, 403, "permission_denied", key_msg)
    clear_mark_map = {
        "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": ["a", "b"], "field_types": {"a": "String", "b": "String"},
        "field_keys": {"b": {"alternate_key": False}},
    }
    expect_refused(sock, APP_B, {
        "action": "declare_schema", "database": database, "app_id": APP_A, "schema": clear_mark_map,
    }, 403, "permission_denied", key_msg)
    expect_refused(sock, APP_B, {
        "action": "declare_schema", "database": database, "app_id": APP_A,
        "schema": SUBSET_B, "retention": {"ttl_days": 7},
    }, 403, "permission_denied",
        f"app '{APP_B}' may not configure retention on namespace '{APP_A}'")

    for bad_schema in (
        {"name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
         "fields": {"a": {"type": "Integer"}}},
        {"name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
         "fields": {"a": {"type": "String", "description": "conflicting description"}}},
        {"name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
         "file_required": True, "fields": {"a": {"type": "String"}}},
    ):
        expect_refused(sock, APP_B, {
            "action": "declare_schema", "database": database, "app_id": APP_A, "schema": bad_schema,
        }, 409, "conflict")


def prove_same_namespace_control(sock, database):
    declare_ok(sock, APP_A, database, DECL_A, expect_resolution="reuse")
    drop_b_key = {
        "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String", "description": "item id"}, "b": {"type": "String"}},
    }
    declare_ok(sock, APP_A, database, drop_b_key, expect_resolution="register")
    after_drop = fetch_schema(sock, APP_A, database, SCHEMA)
    require(after_drop.get("fields") == ["a", "b", "c"]
            and after_drop.get("field_keys") == {"c": {"sorted": "ascending"}},
            f"same-namespace removal of b did not preserve c: {after_drop!r}")
    status, reply = app_post(sock, APP_A, "/v1/read", {
        "reads": [v1.range_read(SCHEMA, {"hash": "tag-1"}, via="b", database=database)],
    })
    err = ((reply.get("results") or [{}])[0]).get("error") or {}
    require(status == 200 and "not declared" in str(err.get("message")),
            f"removed key b was still queryable: {status} {reply!r}")
    require(read_via_sorted(sock, APP_A, database, "c") == ["r3", "r1"],
            "same-namespace removal of b broke preserved key c")


def prove_owner_socket_cross_namespace_attribution(node, sock, database):
    """Owner-socket declare-schema with X-LastDB-App enforces CrossNamespace (place_schemas path)."""
    path = f"/api/databases/{database}/apps/declare-schema"
    subset = {
        "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String"}, "c": {"type": "String"}},
    }
    status, raw = owner_post_as(node.socket, APP_B, path, {"app_id": APP_A, "schema": subset})
    reply = json.loads(raw) if raw else {}
    require(status == 200 and reply.get("resolution") == "reuse",
            f"owner-socket cross-namespace subset did not reuse: {status} {raw!r}")
    after = fetch_schema(sock, APP_A, database, SCHEMA)
    require(after.get("field_keys") == {"c": {"sorted": "ascending"}},
            f"owner-socket cross-namespace subset wiped c key: {after!r}")

    edit_c = {
        "name": SCHEMA, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String"}, "c": {"type": "String", "alternate_key": True}},
    }
    status, raw = owner_post_as(node.socket, APP_B, path, {"app_id": APP_A, "schema": edit_c})
    text = raw.decode()
    require(status == 403 and f"app '{APP_B}' may not modify existing field_key 'c'" in text,
            f"owner-socket cross-namespace key edit was not refused with 403: {status} {raw!r}")


def prove_cross_namespace_hardening(sock, database):
    """CrossNamespace cannot narrow Any or squat descriptions/purpose; owner strips no-ops & reclaims keys."""
    initial = {
        "name": HARDENED, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": ["a", "tag"], "field_types": {"a": "Any", "tag": "String"},
        "field_keys": {"tag": {"alternate_key": False}},
    }
    declare_ok(sock, APP_A, database, initial, expect_resolution="register")
    row = fetch_schema(sock, APP_A, database, HARDENED)
    require(row.get("field_keys") == {}, f"no-op alternate_key:false was not stripped on New: {row!r}")

    narrow = {
        "name": HARDENED, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String"}},
    }
    expect_refused(sock, APP_B, {
        "action": "declare_schema", "database": database, "app_id": APP_A, "schema": narrow,
    }, 403, "permission_denied", f"app '{APP_B}' may not narrow field 'a' on namespace '{APP_A}'")

    squat = {
        "name": HARDENED, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "purpose_statement": "squatted purpose",
        "fields": {
            "a": {"type": "Any", "description": "squatted description"},
            "ext": {"type": "String", "alternate_key": True},
        },
    }
    declare_ok(sock, APP_B, database, squat, app_id=APP_A, expect_resolution="register")
    after_squat = fetch_schema(sock, APP_A, database, HARDENED)
    require(not after_squat.get("purpose_statement")
            and "a" not in (after_squat.get("field_descriptions") or {})
            and after_squat.get("field_keys") == {"ext": {"alternate_key": True}},
            f"cross-namespace squatted owner metadata: {after_squat!r}")

    owner_upgrade = {
        "name": HARDENED, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "purpose_statement": "owner purpose",
        "fields": ["a", "tag"],
        "field_types": {"a": "String", "tag": "String"},
        "field_descriptions": {"a": "owner description"},
        "field_keys": {"ext": {"alternate_key": False}},
    }
    declare_ok(sock, APP_A, database, owner_upgrade, expect_resolution="register")
    reclaimed = fetch_schema(sock, APP_A, database, HARDENED)
    require(reclaimed.get("purpose_statement") == "owner purpose"
            and reclaimed.get("field_descriptions", {}).get("a") == "owner description"
            and reclaimed.get("field_types", {}).get("a") == "String"
            and reclaimed.get("field_keys") == {},
            f"owner upgrade / foreign key reclaim failed: {reclaimed!r}")


def prove_omitted_fields_list_merge(sock, database):
    """An array-form declaration omitting `fields` (only `field_types`) merges cleanly with later declarations."""
    first = {
        "name": NO_FIELDS, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "field_types": {"a": "String"},
        "field_keys": {"a": {"alternate_key": True}},
    }
    declare_ok(sock, APP_A, database, first, expect_resolution="register")
    second = {
        "name": NO_FIELDS, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"b": {"type": "String"}},
    }
    declare_ok(sock, APP_B, database, second, app_id=APP_A, expect_resolution="register")
    merged = fetch_schema(sock, APP_A, database, NO_FIELDS)
    require(merged.get("fields") == ["a", "b"]
            and merged.get("field_keys") == {"a": {"alternate_key": True}},
            f"merge after omitted fields list failed: {merged!r}")


def prove_cross_namespace_fresh_schema(sock, database):
    fresh = {
        "name": FRESH, "schema_type": "Hash", "record_keys": PRIMARY_HASH,
        "fields": {"a": {"type": "String"}, "slug": {"type": "String", "alternate_key": True}},
    }
    declare_ok(sock, APP_B, database, fresh, app_id=APP_A, expect_resolution="register")
    fresh_row = fetch_schema(sock, APP_B, database, FRESH)
    require(fresh_row.get("field_keys") == {"slug": {"alternate_key": True}},
            f"cross-namespace fresh schema lost alternate_key: {fresh_row!r}")


def register_app(node, app_id, schemas):
    reply = node.call("/api/apps/register", {"app": app_id, "access": {
        "read": schemas, "write": schemas, "extensions": ["databases"],
    }})[0]
    require(reply.get("app") == app_id, f"failed to register {app_id}: {reply!r}")


def declare_ok(sock, caller, database, schema, app_id=None, expect_resolution=None):
    body = {"action": "declare_schema", "database": database, "schema": schema}
    if app_id is not None:
        body["app_id"] = app_id
    status, reply = app_post(sock, caller, "/v1/x/databases", body)
    require(status == 200, f"declare_schema by {caller} failed: {status} {reply!r}")
    if expect_resolution is not None:
        require(reply.get("resolution") == expect_resolution,
                f"expected resolution {expect_resolution!r}, got {reply!r}")
    return reply


def expect_refused(sock, caller, body, status, code, message=None):
    got, reply = app_post(sock, caller, "/v1/x/databases", body)
    error = reply.get("error") or {}
    ok = got == status and error.get("code") == code and (message is None or error.get("message") == message)
    require(ok, f"expected {status} {code} {message!r}, got {got} {error!r}")


def fetch_schema(sock, caller, database, name):
    status, reply = app_post(sock, caller, "/v1/x/databases", {
        "action": "schemas", "database": database,
        "include_full": True, "include_definition_ids": True,
    })
    require(status == 200, f"schemas list failed: {status} {reply!r}")
    matches = [row for row in reply.get("schemas") or [] if row.get("name") == name]
    require(len(matches) == 1, f"expected 1 row for {name}, got {matches!r}")
    return matches[0]


def write_record(sock, caller, database, key, record):
    item = create(SCHEMA, {"hash": key}, record, database=database)
    status, reply = app_post(sock, caller, "/v1/write", {"mutations": [item]})
    require(status == 200 and reply.get("written") == 1, f"write {key} failed: {status} {reply!r}")


def read_via_hash(sock, caller, database, via, hash_value):
    return read_via(sock, caller, v1.range_read(SCHEMA, {"hash": hash_value}, via=via, database=database))


def read_via_sorted(sock, caller, database, via):
    return read_via(sock, caller, v1.range_read(SCHEMA, {}, via=via, database=database))


def read_via(sock, caller, item):
    deadline = time.monotonic() + 30
    while True:
        status, reply = app_post(sock, caller, "/v1/read", {"reads": [item]})
        require(status == 200, f"read via failed: {status} {reply!r}")
        first = (reply.get("results") or [{}])[0]
        error = first.get("error")
        if error and error.get("code") == "key_filling" and time.monotonic() < deadline:
            time.sleep(0.1)
            continue
        require(not error, f"read via returned error: {error!r}")
        return [row["key"]["hash"] for row in first.get("records") or []]


def app_post(sock, caller, path, body):
    status, raw, _, _, _ = record_app_api_calls.send_unix_request(sock, "POST", path, body, {
        "Content-Type": "application/json", "X-LastDB-App": caller,
    })
    return status, json.loads(raw) if raw else {}


def owner_post_as(sock, caller, path, body):
    status, raw, _, _, _ = record_app_api_calls.send_unix_request(sock, "POST", path, body, {
        "Content-Type": "application/json", "X-LastDB-App": caller,
    })
    return status, raw
