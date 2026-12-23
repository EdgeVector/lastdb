#!/usr/bin/env python3
"""CI check: the version in a route path is the version of the route's contract.

Tom, 2026-12-15: "I don't want the route version and the API version to disagree."
Decision: decision-2026-12-15-route-path-version-equals-contract-version.

1. Each contract version is written once, in a macro of its contract crate, and each route
   prefix expands that macro: app `/app/v<APP_API_VERSION>/`, owner `/api/v<API_VERSION>/`,
   relay `/relay/v<PROTOCOL>/`, Cloud `/v<CLOUD_API_VERSION>/` and `/mailbox/v<CLOUD_API_VERSION>/`.
   Signed files use the version of their own grammar.
   A Rust route string that writes a version by hand is refused.
2. Every path of a generated contract document is under its contract's prefix, and the
   document's `info.version` is the contract version.
3. Any route-shaped string in the tree (code, scripts, docs, workflows) that names a version of
   a contract family names the current one. The only other prefixes allowed are the served
   aliases (`contracts/lastdb_api/src/route/aliases.rs`, each with a reason and a retire step)
   and the exceptions below for stored objects and historical references.
4. Additions do not raise a version: when a contract version rose against `--base`, some path
   or component schema of the base document changed or went away.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VERSION_RS = "contracts/lastdb_api/src/version.rs"
RELAY_RS = "contracts/relay_protocol/src/lib.rs"
CLOUD_RS = "contracts/lastdb_cloud_api/src/lib.rs"
ALIASES_RS = "contracts/lastdb_api/src/route/aliases.rs"
SNAP = "contracts/snapshots"

# These are permanent links to objects on mailbox_origin, outside the Cloud API.
# Only a GET with the expected operation and origin can use either unversioned path.
MAILBOX_OBJECTS = {"/m/{address}": "mailboxPublicRead", "/d/{address}": "deliverPublicRead"}

# Each tree has its own signed document format. Only these GETs use its prefix.
SIGNED_TREES = {
    "lists": ("LIST_GRAMMAR", "registry.rs",
              {"registrySignedReleaseList", "registryPrivateSignedReleaseList"}),
    "rank": ("RANK_GRAMMAR", "registry_rank.rs", {"registrySignedRank"}),
    "recommend": ("RECOMMEND_GRAMMAR", "registry_recommend.rs", {"registrySignedRecommend"}),
    "health": ("HEALTH_GRAMMAR", "registry_health.rs", {"registrySignedHealth"}),
    "node": ("NODE_LIST_GRAMMAR", "node_release.rs", {"nodeList", "nodeListSig"}),
}

# Deliberate mentions outside the API surface. (path glob, regex, reason).
EXCEPTIONS = [
    ("docs/designs/node-self-update.md", r"legacy `/v1/node` tree",
     "documents when to retire the legacy node tree"),
    ("scripts/release/node_list_read.py", r'^LEGACY_NODE_TREE = "/v1/node"$',
     "the publisher also writes the legacy node tree until move day"),
    ("scripts/ci/route_versions.py", r".*", "this check names the families it checks"),
]

FAMILIES = {
    # family: (regex with the version as group 1, contract)
    **{tree: (rf"/{tree}/v(\d+)\b", name) for tree, (name, _, _) in SIGNED_TREES.items()},
    "app": (r"/app/v(\d+)/", "APP_API_VERSION"),
    "owner": (r"/api/v(\d+)/", "API_VERSION"),
    "relay": (r"/relay/v(\d+)/", "PROTOCOL"),
    "mailbox": (r"""(?:/|["'])mailbox/v(\d+)/""", "CLOUD_API_VERSION"),
    "cloud": (r"""(?<!/api)(?<!/app)(?<!/relay)(?<!/mailbox)(?:/|["'])v(\d+)/"""
              r"(?:auth|developer|usage|apps|health|lists|rank|recommend|node)\b", "CLOUD_API_VERSION"),
}

DOCUMENTS = {
    "lastdb-app-api.openapi.json": ("APP_API_VERSION", "/app/v{}/"),
    "lastdb-owner-api.openapi.json": ("API_VERSION", "/api/v{}/"),
    "lastdb-cloud-relay.openapi.json": ("PROTOCOL", "/relay/v{}/"),
    "lastdb-cloud.openapi.json": ("CLOUD_API_VERSION", "/v{}/"),
}

# Rust route tables write no version by hand.
HAND_WRITTEN = re.compile(r'"/?(?:(?:app|api|relay|mailbox|lists|rank|recommend|health|node)/v\d|v\d+/)')
UNVERSIONED_CLOUD = re.compile(r"""(?:/|["'])api/(?:auth|developer)/""")
RUST_ROOTS = ("contracts/", "lastdb_node/src/", "reference_relay/src/", "lastdb_app_client/")

TEXT_SUFFIXES = {".rs", ".py", ".ts", ".js", ".mjs", ".md", ".json", ".yml", ".yaml", ".toml",
                 ".sh", ".in", ".txt", ".swift"}


def read(rel: str, base: str | None = None) -> str | None:
    if base is None:
        path = ROOT / rel
        return path.read_text(encoding="utf-8") if path.is_file() else None
    shown = subprocess.run(["git", "show", f"{base}:{rel}"], cwd=ROOT, capture_output=True,
                           text=True, check=False)
    return shown.stdout if shown.returncode == 0 else None


def macro_number(text: str, macro: str) -> int | None:
    found = re.search(rf"macro_rules! {macro} \{{\s*\(\) => \{{\s*(\d+)\s*\}};", text)
    return int(found[1]) if found else None


def constant(text: str, name: str, kind: str = "u32") -> int | None:
    """A version constant: a literal, a quoted literal, or the macro it expands."""
    found = re.search(rf"pub const {name}: {re.escape(kind)} = ([^;]+);", text)
    if not found:
        return None
    value = found[1].strip()
    if re.fullmatch(r'"?\d+"?', value):
        return int(value.strip('"'))
    macro = re.search(r"([a-z_]+)!\(\)", value)
    return macro_number(text, macro[1]) if macro else None


def versions(base: str | None = None) -> dict[str, int | None]:
    api, relay, cloud = read(VERSION_RS, base) or "", read(RELAY_RS, base) or "", read(CLOUD_RS, base) or ""
    return {
        "APP_API_VERSION": constant(api, "APP_API_VERSION"),
        "API_VERSION": constant(api, "API_VERSION"),
        "PROTOCOL": constant(relay, "PROTOCOL", "&str"),
        "CLOUD_API_VERSION": constant(cloud, "CLOUD_API_VERSION"),
        **{name: constant(read(f"contracts/lastdb_cloud_api/src/{file}", base) or "", name)
           for name, file, _ in SIGNED_TREES.values()},
    }


def tracked_files() -> list[str]:
    out = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True)
    return [f for f in out.stdout.splitlines() if Path(f).suffix in TEXT_SUFFIXES]


def alias_prefixes(errors: list[str]) -> list[str]:
    text = read(ALIASES_RS) or ""
    entries = re.findall(r"RouteAlias \{(.*?)\n    \}", text, re.S)
    prefixes = []
    for entry in entries:
        source = re.search(r'from: "([^"]+)"', entry)
        if not source or not re.search(r'reason: "[^"]{10,}"', entry) or "retire:" not in entry:
            errors.append(f"{ALIASES_RS}: every alias needs `from`, a `reason` and a `retire` step")
            continue
        prefixes.append(source[1])
    if not entries:
        errors.append(f"{ALIASES_RS}: no RouteAlias entries could be read")
    return prefixes


def allowed(rel: str, line: str, patterns) -> bool:
    return any(Path(rel).match(glob) and re.search(rx, line) for glob, rx, _ in patterns)


def mailbox_object(path: str, methods: dict) -> bool:
    if path not in MAILBOX_OBJECTS or set(methods) != {"get"}:
        return False
    op = methods["get"]
    return (op.get("operationId") == MAILBOX_OBJECTS[path]
            and [server.get("url") for server in op.get("servers", [])] == ["https://{mailbox_host}"])


def check_documents(current: dict[str, int | None], errors: list[str]) -> None:
    for name, (constant_name, prefix) in DOCUMENTS.items():
        text = read(f"{SNAP}/{name}")
        if text is None:
            errors.append(f"{SNAP}/{name} is missing")
            continue
        document = json.loads(text)
        version = current[constant_name]
        if str(document.get("info", {}).get("version")) != str(version):
            errors.append(f"{SNAP}/{name}: info.version {document.get('info', {}).get('version')} "
                          f"is not {constant_name} {version}")
        for path, methods in document.get("paths", {}).items():
            expected = constant_name
            want = prefix.format(version)
            if constant_name == "CLOUD_API_VERSION":
                if mailbox_object(path, methods):
                    continue
                if any(op.get("operationId", "").startswith("mailbox") for op in methods.values()):
                    want = f"/mailbox/v{version}/"
                if set(methods) == {"get"}:
                    operation = methods["get"].get("operationId")
                    for tree, (grammar, _, operations) in SIGNED_TREES.items():
                        if operation in operations:
                            expected = grammar
                            want = f"/{tree}/v{current[grammar]}/"
                            break
            if not path.startswith(want):
                errors.append(f"{SNAP}/{name}: {path} is not under {want} ({expected})")


def check_tree(current: dict[str, int | None], errors: list[str]) -> None:
    for rel in tracked_files():
        try:
            lines = (ROOT / rel).read_text(encoding="utf-8").splitlines()
        except (UnicodeDecodeError, OSError):
            continue
        rust_table = rel.endswith(".rs") and rel.startswith(RUST_ROOTS)
        for number, line in enumerate(lines, 1):
            if rust_table and HAND_WRITTEN.search(line) and not line.lstrip().startswith("//"):
                errors.append(f"{rel}:{number}: a route string writes its version by hand; "
                              "expand the contract's path macro instead")
            if UNVERSIONED_CLOUD.search(line) and not allowed(rel, line, EXCEPTIONS):
                errors.append(f"{rel}:{number}: unversioned Cloud API path")
            for family, (rx, constant_name) in FAMILIES.items():
                for match in re.finditer(rx, line):
                    if int(match[1]) == current[constant_name]:
                        continue
                    if allowed(rel, line, EXCEPTIONS):
                        continue
                    errors.append(f"{rel}:{number}: {match[0]} names {family} version {match[1]}, "
                                  f"but {constant_name} is {current[constant_name]}")


def schemas_and_paths(text: str) -> tuple[dict, dict]:
    document = json.loads(text)
    return document.get("paths", {}), document.get("components", {}).get("schemas", {})


def check_rise(base: str, current: dict[str, int | None], errors: list[str]) -> None:
    """A version that rose needs a base path or component schema that changed or went away."""
    before = versions(base)
    for name, (constant_name, _) in DOCUMENTS.items():
        old_version, new_version = before.get(constant_name), current[constant_name]
        if old_version is None or new_version is None or new_version <= old_version:
            continue
        old_text, new_text = read(f"{SNAP}/{name}", base), read(f"{SNAP}/{name}")
        if old_text is None or new_text is None:
            continue
        (old_paths, old_schemas), (new_paths, new_schemas) = (schemas_and_paths(old_text),
                                                              schemas_and_paths(new_text))
        changed = any(new_paths.get(path) != body for path, body in old_paths.items()) or any(
            new_schemas.get(schema) != body for schema, body in old_schemas.items())
        if not changed:
            errors.append(f"{constant_name} rose from {old_version} to {new_version}, but every path and "
                          f"schema of {SNAP}/{name} at the base is unchanged: an addition keeps the version")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", help="base commit for the rule that additions keep the version")
    args = parser.parse_args()
    errors: list[str] = []
    current = versions()
    for name, value in current.items():
        if value is None:
            errors.append(f"{name}: no readable version constant")
    if errors:
        print("\n".join(f"::error::{e}" for e in errors))
        return 1
    alias_prefixes(errors)
    check_documents(current, errors)
    check_tree(current, errors)
    if args.base and not re.fullmatch(r"0*", args.base):
        check_rise(args.base, current, errors)
    for error in errors:
        print(f"::error::{error}")
    if errors:
        return 1
    print("route path versions equal their contract versions: "
          + ", ".join(f"{k} {v}" for k, v in current.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
