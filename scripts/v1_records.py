"""One implementation of POST /app/read and POST /app/write for CI scripts.

Every request item is built and checked by scripts/lib/lastdb_contract.py, and
every reply is checked against the same contract. A keyed read is one read
item. Up to 64 items share one request. A key listing is a keys_only read, one
page at a time. A write is create, replace, or delete. Create does not read
first. Replace and delete read the revision when the caller did not already
name one, then write. A write sends no key value: LastDB computes the keys of
marked fields.
"""

from pathlib import Path
import sys

_LIB = str(Path(__file__).resolve().parent / "lib")
if _LIB not in sys.path:
    sys.path.insert(0, _LIB)

import lastdb_contract as contract  # noqa: E402

READ_LIMIT = contract.limit("ReadRequest", "reads", "maxItems")


def reply_body(reply):
    """Benchmarks return (body, elapsed, receipt). Other clients return the body."""
    return reply[0] if isinstance(reply, tuple) else reply


def checked(node, operation, body, request):
    """The reply checked against the contract, unless the node is a previous build that this contract does not bind."""
    return contract.check_reply(operation, 200, body, request) if getattr(node, "contract_bound", True) else body


def _item_error(path, index, item):
    error = item.get("error") if isinstance(item, dict) else None
    if error:
        raise RuntimeError(f"{path} item {index}: {error}")


def read_items(node, items, *, strict=True):
    """POST /app/read. `items` holds 1 to 64 reads.

    A bad whole reply raises. An item error raises when strict is true.
    The app API proof sets strict false and reads the error on that item.
    """
    if not items:
        return []
    request = contract.read_request(items)
    body = reply_body(node.call(contract.route("read")["path"], request))
    results = checked(node, "read", body, request)["results"]
    if len(results) != len(items):
        raise RuntimeError(f"{contract.route('read')['path']} returned {len(results)} results for {len(items)} reads")
    if strict:
        for index, item in enumerate(results):
            _item_error(contract.route("read")["path"], index, item)
    return results


def read_all(node, items):
    """Every read item, in order, in requests of at most 64."""
    found = []
    for start in range(0, len(items), READ_LIMIT):
        found.extend(read_items(node, items[start:start + READ_LIMIT]))
    return found


def flat_records(results):
    rows = []
    for page in results:
        rows.extend(page["records"])
    return rows


def write_items(node, mutations):
    """POST /app/write. Return the applied reply. Do not send an empty list."""
    if not mutations:
        return {"status": "applied", "written": 0, "revisions": []}
    request = contract.write_request(mutations)
    body = reply_body(node.call(contract.route("write")["path"], request))
    checked(node, "write", body, request)
    if body.get("written") != len(mutations) or len(body.get("revisions") or []) != len(mutations):
        raise RuntimeError("a write did not report one revision for each mutation: " + repr(body))
    return body


def key_input(key):
    """A request key from a hash string or a {hash, range} dict. hash is required."""
    if not isinstance(key, dict):
        return contract.key(key)
    unknown = set(key) - {"hash", "range"}
    if unknown or "hash" not in key:
        raise contract.ContractError(f"a key is {{hash, range?}}, got {sorted(key)}")
    return contract.key(key["hash"], key.get("range"))


def create_item(schema, key, record, *, database=None, file=None):
    return contract.write_create(schema, key_input(key), record, database=database, file=file)


def _draft(item, **options):
    """A replace or delete whose revision `commit` reads first. write_items checks it once filled."""
    item.update({name: value for name, value in options.items() if value is not None})
    return item


def replace_item(schema, key, record, revision=None, *, database=None, file=None):
    if revision is None:
        return _draft({"schema": schema, "op": "replace", "key": key_input(key), "record": record},
                      database=database, file=file)
    return contract.write_replace(schema, key_input(key), record, revision, database=database, file=file)


def delete_item(schema, key, revision=None, *, database=None):
    if revision is None:
        return _draft({"schema": schema, "op": "delete", "key": key_input(key)}, database=database)
    return contract.write_delete(schema, key_input(key), revision, database=database)


def point(schema, key, **options):
    return contract.read_by_key(schema, key_input(key), **options)


def range_span(span):
    """The range `span` with its `kind`. A span that names its kind is sent as it is; the
    others get the kind of their members: {hash} all, {hash, prefix} prefix, {hash, start,
    end} bounds, {} sorted, and lists of typed values field_prefix, field_from, field_until."""
    if "kind" in span:
        return span
    names = set(span) - {"hash"}
    typed = any(isinstance(span[name], list) for name in names)
    if not names:
        kind = "all" if "hash" in span else "sorted"
    elif names == {"prefix"}:
        kind = "field_prefix" if typed else "prefix"
    elif "start" in names:
        kind = "field_from" if typed else "bounds"
    elif names == {"end"}:
        kind = "field_until"
    else:
        raise contract.ContractError(f"no range form has the members {sorted(span)}")
    return {"kind": kind, **span}


def range_read(schema, span, **options):
    return contract.read_by_range(schema, range_span(span), **options)


def key_list(schema, *, limit=None, cursor=None, database=None):
    return contract.read_key_list(schema, limit=limit, cursor=cursor, database=database)


def commit(node, mutations):
    """Fill a missing revision from /app/read, then POST /app/write.

    Create skips the read. An item that already names its revision skips the
    read, so a replay keeps the revision the caller saved. Build a replace or
    delete without a revision with replace_item or delete_item and no revision.
    """
    if not mutations:
        return []
    pending = [dict(item) for item in mutations]
    needed = [index for index, item in enumerate(pending) if item.get("op") != "create" and "revision" not in item]
    if needed:
        reads = [
            point(pending[index]["schema"], pending[index]["key"], database=pending[index].get("database"))
            for index in needed
        ]
        for index, page in zip(needed, read_all(node, reads)):
            rows = page["records"]
            if len(rows) != 1:
                raise RuntimeError("a replace or delete names a key that is not one record")
            pending[index]["revision"] = rows[0]["revision"]
            if pending[index].get("op") == "delete":
                pending[index].pop("record", None)
                pending[index].pop("file", None)
    return write_items(node, pending)["revisions"]
