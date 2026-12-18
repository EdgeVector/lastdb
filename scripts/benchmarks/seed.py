"""Choose the declaration once, before measuring either side of a comparison."""
import json

from harness import send_unix_request
import v1_records as v1

SEED_PATH = "/api/schemas/seed-system"

# These main revisions between #2591 and #2592 took a map but PascalCase types.
# Restrict the exception to those exact baselines. Never replay a refused seed.
PASCAL_MAP_BASES = {
    "aa05774e39e44a0933d42397e906c2054fb1cf68",
    "54eac5cbb10a34ada82f38bd58a14a6b35a25fdf",
    "0ac776180998d3aff68f21bc383ea4f0785bd389",
    "4627f633c01869c970c9714b631812a3c6cdefb6",
}


def seed(node, schema):
    body = v1.contract.build("SeedSystemSchemaRequest", isolated_copy=True, schema=schema)
    if node.revision not in PASCAL_MAP_BASES:
        node.call(SEED_PATH, body)
        return
    from operations.previous_build import pascal_map
    headers = {"Content-Type": "application/json", "X-LastDB-Client": "github-benchmark"}
    status, raw, _, _, _ = send_unix_request(
        node.socket, "POST", node.wire_path(SEED_PATH), {**body, "schema": pascal_map(schema)},
        headers, timeout=60, contract_check=False)
    if status != 200:
        raise RuntimeError(f"{SEED_PATH}: HTTP {status}: {raw[:600]!r}")
    v1.contract.check_reply(v1.contract.operation_for("POST", SEED_PATH), status, json.loads(raw), body)
