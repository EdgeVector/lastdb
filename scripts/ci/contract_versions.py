#!/usr/bin/env python3
"""The version rules of the contracts gate (`scripts/ci/check_contracts.py`).

One version per contract, compared with the base commit. Which rule a contract follows
depends on whether its two sides are released together.

| Contract | Number | Snapshot | Rule |
|---|---|---|---|
| Owner socket and CLI | `API_VERSION` | owner document, socket surface | 1 |
| Home | `HOME_FORMAT` | disk format manifest, schema ids | 1 |
| App socket | `APP_API_VERSION` | app document | 2 |
| Relay | `relay_protocol::PROTOCOL` | relay document | 2 |
| Cloud API | `CLOUD_API_VERSION` | cloud document | 2 |
| Frozen commands | `APP_API_VERSION` | `cli` of the socket surface | 2 (`contract_cli.py`) |

Rule 1 (one build, or stored bytes): the snapshot changed if and only if the number
changed. The number itself is left out of the comparison where the snapshot repeats it.
Rule 2 (sides released apart): what exists at the base never changes. A new path, a new
method, a new schema and a new member of an action union are additions and need no new
number. A change to anything that exists, or a removal, needs a higher number, and a
higher number without such a change is refused. `description` text is not a shape and is
left out. An app behavior is removed only with a higher `APP_API_VERSION`.
A number only rises. There is no label and no run without a base commit.

The SDK release rule: the major version of `@lastdb/app-sdk`, `lastdb_app_client` and
`lastdb_api` is `APP_API_VERSION`, the client names its `lastdb_api` exactly, and when
`API_VERSION` changes against the base commit the three package versions change with it
(the client is generated from both documents, and `lastdb_api` holds both sockets' types).
An app checks `app_api_version` only, so it does not have to move with them.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

SURFACE_SNAPSHOT = "lastdb-api-surface.json"
SNAP_DIR = Path("contracts/snapshots")
VERSION_RS = "contracts/lastdb_api/src/version.rs"
API_CRATE_TOML = "contracts/lastdb_api/Cargo.toml"
CLIENT_TOML = "lastdb_app_client/Cargo.toml"
NPM_PACKAGE = "lastdb_app_sdk/package.json"
# Each contract number: the file that defines it and the literal the gate reads.
NUMBERS = {
    "API_VERSION": (VERSION_RS, re.compile(r"pub const API_VERSION: u32 = ([0-9]+);")),
    "APP_API_VERSION": (VERSION_RS, re.compile(r"pub const APP_API_VERSION: u32 = ([0-9]+);")),
    "PROTOCOL": ("contracts/relay_protocol/src/lib.rs", re.compile(r'pub const PROTOCOL: &str = "([0-9]+)";')),
    "CLOUD_API_VERSION": (
        "contracts/lastdb_cloud_api/src/lib.rs",
        re.compile(r"pub const CLOUD_API_VERSION: u32 = ([0-9]+);"),
    ),
    "HOME_FORMAT": ("contracts/disk_format/src/versions.rs", re.compile(r"pub const HOME_FORMAT: u32 = ([0-9]+);")),
}
APP_DOC = "lastdb-app-api.openapi.json"
OWNER_DOC = "lastdb-owner-api.openapi.json"
DISK_MANIFEST = "disk-format.manifest.json"
# (label, number, rule, snapshot files). Every snapshot belongs to exactly one contract.
CONTRACTS = (
    ("Owner socket and CLI", "API_VERSION", 1, (OWNER_DOC, SURFACE_SNAPSHOT)),
    ("Home", "HOME_FORMAT", 1, ("disk-format.manifest.json", "schema-ids.json")),
    ("App socket", "APP_API_VERSION", 2, (APP_DOC,)),
    ("Relay", "PROTOCOL", 2, ("lastdb-cloud-relay.openapi.json",)),
    ("Cloud API", "CLOUD_API_VERSION", 2, ("lastdb-cloud.openapi.json",)),
)
TOML_PKG_VERSION_RE = re.compile(r'(?m)^version\s*=\s*"([^"]+)"')
TOML_API_DEP_VERSION_RE = re.compile(
    r'(?m)^lastdb_api\s*=\s*\{[^}]*version\s*=\s*"([^"]+)"'
)
NPM_VERSION_RE = re.compile(r'(?m)^\s*"version":\s*"([^"]+)"')


def git_show(base: str, rel_path: str) -> str | None:
    shown = subprocess.run(["git", "show", f"{base}:{rel_path}"], capture_output=True, text=True, check=False)
    return shown.stdout if shown.returncode == 0 else None


def number_in(name: str, text: str | None) -> int | None:
    match = NUMBERS[name][1].search(text or "")
    return int(match[1]) if match else None


def head_number(name: str) -> int | None:
    path = Path(NUMBERS[name][0])
    return number_in(name, path.read_text(encoding="utf-8") if path.is_file() else None)


def base_number(name: str, base: str) -> int | None:
    return number_in(name, git_show(base, NUMBERS[name][0]))


def api_version(text: str | None) -> int | None:
    return number_in("API_VERSION", text)


def _json(text: str | None):
    return json.loads(text) if text else None


def _without_number(filename: str, doc):
    """A rule 1 snapshot without the place where it repeats its own number."""
    if not isinstance(doc, dict):
        return doc
    if filename == OWNER_DOC:
        info = {k: v for k, v in (doc.get("info") or {}).items() if k != "version"}
        return {**doc, "info": info}
    if filename == SURFACE_SNAPSHOT:
<<<<<<< HEAD
        return {k: v for k, v in doc.items() if k != "api_version"}
    if filename == DISK_MANIFEST:
        own = ("HOME_FORMAT", "RECORD_NODE_BYTES")
        versions = {k: v for k, v in (doc.get("versions") or {}).items() if k not in own}
        return {**doc, "versions": versions}
=======
        # `cli` is the frozen command list: rule 2, in `scripts/ci/contract_cli.py`.
        return {k: v for k, v in doc.items() if k not in ("api_version", "cli")}
>>>>>>> 72ee899ae (Freeze the commands other programs call; the CLI checks its daemon's build)
    return doc


def _shape(node):
    """The document without `description` text (a string under that key is prose, not a shape)."""
    if isinstance(node, dict):
        return {k: _shape(v) for k, v in node.items() if not (k == "description" and isinstance(v, str))}
    if isinstance(node, list):
        return [_shape(v) for v in node]
    return node


def _is_ref(item) -> bool:
    return isinstance(item, dict) and set(item) == {"$ref"}


def _grew_union(before, after, base_names) -> bool:
    """An action union gained members, each a schema that did not exist at the base."""
    for key in ("oneOf", "anyOf"):
        if not (isinstance(before, dict) and isinstance(after, dict)):
            return False
        if set(before) != {key} or set(after) != {key}:
            continue
        old, new = before[key], after[key]
        if not all(_is_ref(item) for item in old + new):
            return False
        if [item for item in new if item in old] != old:
            return False
        extra = [item for item in new if item not in old]
        return bool(extra) and all(item["$ref"].rsplit("/", 1)[-1] not in base_names for item in extra)
    return False


def existing_shape_changes(base_doc, head_doc) -> list[str]:
    """Every path, method, schema and document-level value of the base that is gone or different."""
    before, after = _shape(base_doc), _shape(head_doc)
    found: list[str] = []
    for key, old in before.items():
        new = after.get(key)
        if key == "info":
            if (old or {}).get("title") != (new or {}).get("title"):
                found.append("info.title")
        elif key == "x-lastdb-app-api-version":
            continue
        elif key == "paths":
            for path, item in old.items():
                if path not in (new or {}):
                    found.append(f"path {path} (removed)")
                    continue
                found += [f"{part} {path}" for part, value in item.items() if new[path].get(part) != value]
        elif key == "components":
            for group, entries in old.items():
                now = (new or {}).get(group) or {}
                for name, entry in entries.items():
                    if name not in now:
                        found.append(f"{group}/{name} (removed)")
                    elif now[name] != entry and not (group == "schemas" and _grew_union(entry, now[name], entries)):
                        found.append(f"{group}/{name}")
        elif new != old:
            found.append(key)
    return found


def removed_behaviors(base: str) -> list[str]:
    """App behavior ids of the base surface that the head surface no longer promises."""
    prior = _json(git_show(base, f"contracts/snapshots/{SURFACE_SNAPSHOT}")) or {}
    path = SNAP_DIR / SURFACE_SNAPSHOT
    now = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    kept = {entry.get("id") for entry in now.get("app_behaviors") or []}
    return [f"behavior {entry['id']} (removed)" for entry in prior.get("app_behaviors") or []
            if entry.get("id") not in kept]


def _changed_files(base: str, files: tuple[str, ...], rule: int) -> list[str]:
    """Rule 1: files that differ. Rule 2: the existing shapes that differ, named."""
    found: list[str] = []
    for filename in files:
        prior = _json(git_show(base, f"contracts/snapshots/{filename}"))
        path = SNAP_DIR / filename
        now = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None
        if rule == 1:
            if _without_number(filename, prior) != _without_number(filename, now):
                found.append(filename)
        elif prior is not None and now is None:
            found.append(f"{filename} (removed)")
        elif prior is not None:
            found += existing_shape_changes(prior, now)
    return found


def check_contract(base: str, label: str, name: str, rule: int, files: tuple[str, ...]) -> tuple[bool, str]:
    """One contract against the base commit: rule 1 or rule 2 for its own number."""
    head = head_number(name)
    if head is None:
        print(f"::error::{NUMBERS[name][0]} has no literal `{name}`")
        return False, f"no {name}"
    prior = base_number(name, base)
    changed = _changed_files(base, files, rule)
    if name == "APP_API_VERSION":
        changed += removed_behaviors(base)
    shown = ", ".join(changed[:12]) + (f" and {len(changed) - 12} more" if len(changed) > 12 else "")
    what = "snapshot" if rule == 1 else "existing shape"
    if prior is None:
        # The number is new in this change: there is nothing to compare it with yet.
        if rule == 2 and changed:
            print(f"::error::{label}: {name} is new here and an existing shape changed: {shown}")
            return False, f"{name} {head} (new), existing shapes changed"
        print(f"{label}: {name} {head} (first baseline)")
        return True, f"{name} {head} (first baseline)"
    if head < prior:
        print(f"::error::{label}: {name} went down: {prior} -> {head}")
        return False, f"{name} {prior} -> {head}"
    if changed and head == prior:
        print(
            f"::error::{label}: {'the snapshot changed' if rule == 1 else 'an existing shape changed or went away'} "
            f"but {name} did not. Set {name} to {prior + 1} in {NUMBERS[name][0]} in the same change"
            + ("" if rule == 1 else ", or add a new path, schema or action and leave what exists as it is")
            + f". Changed: {shown}"
        )
        return False, f"{what} changed, {name} still {head}"
    if not changed and head != prior:
        print(
            f"::error::{label}: {name} changed ({prior} -> {head}) but no {what} of its contract did. "
            f"Change {name} only with the contract change it names."
        )
        return False, f"{name} {prior} -> {head} without a {what} change"
    if changed:
        print(f"{label}: {name} {prior} -> {head} with {shown}")
        return True, f"{name} {prior} -> {head}"
    print(f"{label}: {name} {head}, no {what} change")
    return True, f"{name} {head}"


def check_version_rules(base: str, snapshot_files: tuple[str, ...]) -> list[tuple[str, str, int, bool, str]]:
    """(label, number, rule, ok, note) for each contract."""
    owned = [name for _label, _number, _rule, files in CONTRACTS for name in files]
    if sorted(owned) != sorted(snapshot_files):
        raise SystemExit("check_contracts: every snapshot must belong to exactly one contract")
    return [(label, name, rule, *check_contract(base, label, name, rule, files))
            for label, name, rule, files in CONTRACTS]


def _first_match(pattern: re.Pattern[str], text: str | None) -> str | None:
    if text is None:
        return None
    match = pattern.search(text)
    return match.group(1) if match else None


def _read_path(rel_path: str) -> str:
    return Path(rel_path).read_text(encoding="utf-8")


def check_sdk_release_rule(base: str) -> tuple[bool, str]:
    """SDK majors are APP_API_VERSION; an API_VERSION change publishes the three packages."""
    head_api = api_version(_read_path(VERSION_RS))
    head_app_api = head_number("APP_API_VERSION")
    head_npm = _first_match(NPM_VERSION_RE, _read_path(NPM_PACKAGE))
    head_client = _first_match(TOML_PKG_VERSION_RE, _read_path(CLIENT_TOML))
    head_api_crate = _first_match(TOML_PKG_VERSION_RE, _read_path(API_CRATE_TOML))
    head_api_dep = _first_match(TOML_API_DEP_VERSION_RE, _read_path(CLIENT_TOML))
    for label, value in (
        ("API_VERSION", head_api),
        (NPM_PACKAGE, head_npm),
        (CLIENT_TOML, head_client),
        (API_CRATE_TOML, head_api_crate),
        (f"{CLIENT_TOML} lastdb_api dependency", head_api_dep),
    ):
        if value is None:
            print(f"::error::sdk release rule: missing version in {label}")
            return False, f"missing {label}"
    if head_api_dep != f"={head_api_crate}":
        print(
            f"::error::{CLIENT_TOML} depends on lastdb_api {head_api_dep!r}; it must name the "
            f"contract it was generated from exactly: \"={head_api_crate}\" ({API_CRATE_TOML})"
        )
        return False, f"lastdb_api dep {head_api_dep} is not ={head_api_crate}"
    off_major = [
        f"{label} {value}"
        for label, value in ((NPM_PACKAGE, head_npm), (CLIENT_TOML, head_client), (API_CRATE_TOML, head_api_crate))
        if value.split(".")[0] != str(head_app_api)
    ]
    if off_major:
        print(
            f"::error::The SDK major version is APP_API_VERSION ({head_app_api}). "
            f"Not on it: {', '.join(off_major)}"
        )
        return False, f"SDK major is not APP_API_VERSION {head_app_api}"
    base_api = api_version(git_show(base, VERSION_RS))
    if base_api is None:
        print(f"sdk release rule: {base} has no {VERSION_RS}; first baseline")
        return True, f"API_VERSION {head_api}, SDK {head_npm} (first baseline)"
    if head_api == base_api:
        print(f"sdk release rule: API_VERSION {head_api} unchanged; SDK {head_npm}")
        return True, f"API_VERSION {head_api}, SDK {head_npm}"
    base_npm = _first_match(NPM_VERSION_RE, git_show(base, NPM_PACKAGE))
    base_client = _first_match(TOML_PKG_VERSION_RE, git_show(base, CLIENT_TOML))
    base_api_crate = _first_match(TOML_PKG_VERSION_RE, git_show(base, API_CRATE_TOML))
    stuck = []
    if head_npm == base_npm:
        stuck.append(f"{NPM_PACKAGE} still {head_npm}")
    if head_client == base_client:
        stuck.append(f"{CLIENT_TOML} still {head_client}")
    if head_api_crate == base_api_crate:
        stuck.append(f"{API_CRATE_TOML} still {head_api_crate}")
    if stuck:
        print(
            f"::error::API_VERSION changed ({base_api} -> {head_api}) but the published SDK "
            "versions did not. Raise @lastdb/app-sdk, lastdb_app_client, and lastdb_api in the "
            "same change so the release pipeline publishes the client generated from the new "
            f"documents. Still unchanged: {', '.join(stuck)}"
        )
        return False, f"API_VERSION {base_api} -> {head_api} without an SDK version bump"
    print(
        f"sdk release rule: API_VERSION {base_api} -> {head_api}; "
        f"SDK {base_npm} -> {head_npm}; lastdb_api {base_api_crate} -> {head_api_crate}"
    )
    return True, f"API_VERSION {base_api} -> {head_api}, SDK {base_npm} -> {head_npm}"
