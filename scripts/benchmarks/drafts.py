"""Partial edits for the LastDB benchmark client. Explicit conditions stay explicit."""

import threading

import v1_records as v1

MAX_RETRIES = 8


def identity(database, schema, key):
    return database, schema, key["hash"], key.get("range")


class KnownRows:
    """One workload's bounded working set of complete, revisioned point reads.

    The owner supplies only the records it plans to edit. Never use these to
    answer a read. Individual snapshots are replaced, never edited in place.
    """

    def __init__(self, capacity):
        self.capacity = capacity
        self.lock = threading.Lock()
        self.rows = {}

    def remember(self, schema, rows, database=None):
        with self.lock:
            for row in rows:
                address = identity(database, schema, row["key"])
                if address not in self.rows and len(self.rows) >= self.capacity:
                    raise ValueError("Too many records in the edit working set")
                if not row["revision"] or not isinstance(row["record"], dict):
                    raise ValueError("Expected the complete record and its revision")
                self.rows[address] = (row["revision"], row["record"])

    def verify(self, schema, row, database=None):
        with self.lock:
            if self.rows[identity(database, schema, row["key"])] != (row["revision"], row["record"]):
                raise ValueError("Stored record or revision differs from the acknowledged write")

    def snapshot(self, addresses):
        with self.lock:
            return {i: self.rows.get(key) for i, key in addresses.items()}

    def acknowledge(self, addresses, previous, request, reply):
        revisions = reply.get("revisions")
        items = request["mutations"]
        if (reply.get("status") != "applied" or reply.get("written") != len(items)
                or not isinstance(revisions, list) or len(revisions) != len(items)
                or not all(isinstance(r, str) and r for r in revisions)):
            raise RuntimeError("Cannot advance records without an applied revision for every item")
        with self.lock:
            for index, key in addresses.items():
                # Keep a late reply from overwriting another writer's newer snapshot.
                if previous[index] is not None and self.rows.get(key) is previous[index]:
                    self.rows[key] = (revisions[index], items[index]["record"])


def has_drafts(body):
    mutations = body.get("mutations") if isinstance(body, dict) else None
    return bool(mutations) and any(item["op"] != "create" and "revision" not in item for item in mutations)


def effective_database(body):
    named = {item["database"] for item in body["mutations"] if "database" in item}
    if "database" in body:
        named.add(body["database"])
    if len(named) > 1:
        raise ValueError("One batch cannot name several databases")
    return next(iter(named), None)


def fetch(send, database, mutations, missing):
    current = {}
    for start in range(0, len(missing), v1.READ_LIMIT):
        group = missing[start:start + v1.READ_LIMIT]
        request = v1.contract.read_request([
            v1.point(mutations[i]["schema"], mutations[i]["key"], database=database) for i in group])
        reply = v1.reply_body(send(v1.contract.route("read")["path"], request, receipt=True))
        pages = v1.contract.check_reply("read", 200, reply, request)["results"]
        for index, page in zip(group, pages, strict=True):
            if "error" in page:
                raise RuntimeError(f"/app/read item {index}: {page['error']}")
            rows = page["records"]
            schema = mutations[index]["schema"]
            expected = identity(database, schema, mutations[index]["key"])
            if len(rows) != 1 or identity(database, schema, rows[0]["key"]) != expected or not rows[0]["revision"]:
                raise RuntimeError("An edit needs the exact key and current revision")
            current[index] = rows[0]["revision"], rows[0]["record"]
    return current


def write_drafts(send, body, known, on_conflict):
    """Send one atomic write. Only unconstrained field edits can be rebased."""
    database, mutations = effective_database(body), body["mutations"]
    drafts = [i for i, item in enumerate(mutations) if item["op"] != "create" and "revision" not in item]
    edits = {i: identity(database, mutations[i]["schema"], mutations[i]["key"])
             for i in drafts if mutations[i]["op"] == "replace"}
    previous = known.snapshot(edits) if known is not None else {}
    for attempt in range(MAX_RETRIES + 1):
        missing = [i for i in drafts if attempt or previous.get(i) is None]
        current = fetch(send, database, mutations, missing)
        filled = [dict(item) for item in mutations]
        for index in drafts:
            revision, record = current[index] if index in current else previous[index]
            filled[index]["revision"] = revision
            if index in edits:
                filled[index]["record"] = {**record, **mutations[index]["record"]}
        request = v1.contract.write_request(filled, database=database)
        try:
            result = send("/app/write", request)
        except RuntimeError as error:
            if (attempt == MAX_RETRIES or len(edits) != len(mutations)
                    or not getattr(error, "revision_conflict", False)):
                raise
            on_conflict()
            continue
        if known is not None:
            known.acknowledge(edits, previous, request, result[0])
        return result
    raise RuntimeError("Benchmark write did not commit")
