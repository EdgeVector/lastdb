#!/usr/bin/env python3
"""The version rules of the contracts gate (`scripts/ci/check_contracts.py`).

One version per contract, compared with the base commit. Which rule a contract follows
depends on whether its two sides are released together.

| Contract | Number | Snapshot | Rule |
|---|---|---|---|
| Owner socket | `API_VERSION` | owner document | 1 |
| Home | `HOME_FORMAT` | disk format manifest, schema ids | 1 |
| App socket | `APP_API_VERSION` | app document | 2 |
| Relay | `relay_protocol::PROTOCOL` | relay document | 2 |
| Cloud API | `CLOUD_API_VERSION` | cloud document | 2 |
| Frozen commands | additive only | `cli` of the socket surface | 2 (`contract_cli.py`) |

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
the app document changes all three packages advance. An owner-only change advances
only the shared Rust types and the exact workspace dependency on them.
An app checks `app_api_version` only, so it does not have to move with them.
"""

from __future__ import annotations

import json
import re
import subprocess
import tomllib
from pathlib import Path

from contract_actions import normalize_action_additions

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
    ("Owner socket", "API_VERSION", 1, (OWNER_DOC,)),
    ("Home", "HOME_FORMAT", 1, ("disk-format.manifest.json", "schema-ids.json")),
    ("App socket", "APP_API_VERSION", 2, (APP_DOC,)),
    ("Relay", "PROTOCOL", 2, ("lastdb-cloud-relay.openapi.json",)),
    ("Cloud API", "CLOUD_API_VERSION", 2, ("lastdb-cloud.openapi.json",)),
)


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


def json_equal(a, b) -> bool:
    """Compare contract values without Python treating booleans as 0 and 1."""
    if type(a) is not type(b):
        return type(a) in (int, float) and type(b) in (int, float) and a == b
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(json_equal(val, b[key]) for key, val in a.items())
    if isinstance(a, (list, tuple)):
        return len(a) == len(b) and all(json_equal(x, y) for x, y in zip(a, b))
    return a == b


def _without_number(filename: str, doc):
    """A rule 1 snapshot without the place where it repeats its own number."""
    if not isinstance(doc, dict):
        return doc
    if filename == OWNER_DOC:
        info = {k: v for k, v in (doc.get("info") or {}).items() if k != "version"}
        # Publishing checks use the same distinction between prose and wire
        # shapes for both sockets. Regeneration still compares every byte.
        return _shape({**doc, "info": info})
    if filename == DISK_MANIFEST:
        versions = dict(doc.get("versions") or {})
        number = versions.pop("HOME_FORMAT", None)
        marker = versions.get("RECORD_NODE_BYTES")
        if isinstance(marker, dict):
            # Ignore just the repeated number, preserving the rest of the marker bytes.
            prefix = f"format={number}\n"
            normalized = marker.copy()
            for key, start in (("hex", prefix.encode().hex()), ("utf8", prefix)):
                value = marker.get(key)
                if isinstance(value, str) and value.startswith(start):
                    normalized[key] = ("format", value[len(start):])
            versions["RECORD_NODE_BYTES"] = normalized
        return {**doc, "versions": versions}
    return doc


def _shape(node):
    """The document without `description` text (a string under that key is prose, not a shape)."""
    if isinstance(node, dict):
        return {k: _shape(v) for k, v in node.items() if not (k == "description" and isinstance(v, str))}
    if isinstance(node, list):
        return [_shape(v) for v in node]
    return node


def existing_shape_changes(base_doc, head_doc) -> list[str]:
    """Every path, method, schema and document-level value of the base that is gone or different."""
    before, after = _shape(base_doc), _shape(head_doc)
    normalize_action_additions(before, after)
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
                found += [f"{part} {path}" for part, value in item.items() if part not in new[path] or not json_equal(new[path][part], value)]
        elif key == "components":
            for group, entries in old.items():
                now = (new or {}).get(group) or {}
                for name, entry in entries.items():
                    if name not in now:
                        found.append(f"{group}/{name} (removed)")
                    elif not json_equal(now[name], entry):
                        found.append(f"{group}/{name}")
        elif key not in after or not json_equal(new, old):
            found.append(key)
    return found


def changed_behaviors(base: str) -> list[str]:
    """A behavior keeps its identity and introduction version. Wording is descriptive."""
    prior = _json(git_show(base, f"contracts/snapshots/{SURFACE_SNAPSHOT}")) or {}
    path = SNAP_DIR / SURFACE_SNAPSHOT
    now = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    kept = {entry["id"]: entry["since"] for entry in now.get("app_behaviors") or []}
    return [f"behavior {entry['id']} (removed or since changed)"
            for entry in prior.get("app_behaviors") or [] if not json_equal(kept.get(entry["id"]), entry["since"])]


def _changed_files(base: str, files: tuple[str, ...], rule: int) -> list[str]:
    """Rule 1: files that differ. Rule 2: the existing shapes that differ, named."""
    found: list[str] = []
    for filename in files:
        prior = _json(git_show(base, f"contracts/snapshots/{filename}"))
        path = SNAP_DIR / filename
        now = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None
        if rule == 1:
            if not json_equal(_without_number(filename, prior), _without_number(filename, now)):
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
        changed += changed_behaviors(base)
    shown = ", ".join(changed[:12]) + (f" and {len(changed) - 12} more" if len(changed) > 12 else "")
    what = "snapshot shape" if rule == 1 else "existing shape"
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
            f"::error::{label}: {'the snapshot shape changed' if rule == 1 else 'an existing shape changed or went away'} "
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


def check_version_rules(base: str, snapshot_files: tuple[str, ...],
                        cli_changes: list[str]) -> list[tuple[str, str, int, bool, str]]:
    """(label, number, rule, ok, note) for each contract."""
    owned = [name for _label, _number, _rule, files in CONTRACTS for name in files]
    if sorted([*owned, SURFACE_SNAPSHOT]) != sorted(snapshot_files):
        raise SystemExit("check_contracts: unclassified or missing snapshot")
    results = [(label, name, rule, *check_contract(base, label, name, rule, files))
               for label, name, rule, files in CONTRACTS]
    for change in cli_changes:
        print(f"::error::Frozen CLI: {change}. Preserve this command and add a new form.")
    results.append(("Frozen CLI", "additive only", 2, not cli_changes,
                    f"{len(cli_changes)} breaking changes"))
    return results


def package_version(path: str, text: str | None) -> str | None:
    if text is None:
        return None
    package = json.loads(text) if path == NPM_PACKAGE else tomllib.loads(text).get("package", {})
    version = package.get("version")
    return version if isinstance(version, str) else None


def _read_path(rel_path: str) -> str:
    return Path(rel_path).read_text(encoding="utf-8")


def _release_key(version: str) -> tuple:
    """SemVer precedence. Numeric prerelease parts precede text and final releases."""
    core, sep, suffix = version.split("+", 1)[0].partition("-")
    parts = tuple((0, int(v)) if v.isdigit() else (1, v) for v in suffix.split("."))
    return tuple(map(int, core.split("."))), not sep, parts


def check_sdk_release_rule(base: str) -> tuple[bool, str]:
    """SDK majors are APP_API_VERSION; owner-only changes require only the shared Rust types."""
    head_api = api_version(_read_path(VERSION_RS))
    head_app_api = head_number("APP_API_VERSION")
    head_npm = package_version(NPM_PACKAGE, _read_path(NPM_PACKAGE))
    head_client = package_version(CLIENT_TOML, _read_path(CLIENT_TOML))
    head_api_crate = package_version(API_CRATE_TOML, _read_path(API_CRATE_TOML))
    dependency = tomllib.loads(_read_path(CLIENT_TOML)).get("dependencies", {}).get("lastdb_api")
    head_api_dep = dependency.get("version") if isinstance(dependency, dict) else dependency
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
    if head_npm != head_client:
        problem = f"TypeScript SDK {head_npm} differs from Rust SDK {head_client}"
        print(f"::error::{problem}")
        return False, problem
    previous = _json(git_show(base, f"contracts/snapshots/{APP_DOC}"))
    current = _json((SNAP_DIR / APP_DOC).read_text(encoding="utf-8"))
    # Additions keep the app major but still require published clients that expose them.
    app_changed = not json_equal(_shape(previous), _shape(current))
    problems = []
    for path, version in (
        (NPM_PACKAGE, head_npm),
        (CLIENT_TOML, head_client),
        (API_CRATE_TOML, head_api_crate),
    ):
        old = package_version(path, git_show(base, path))
        if old is None:
            continue
        requires_release = app_changed or (path == API_CRATE_TOML and head_api != base_api)
        if version == old and not requires_release:
            continue
        try:
            advanced = _release_key(version) > _release_key(old)
        except ValueError:
            problems.append(f"{path} cannot compare versions {old!r} and {version!r}")
            continue
        if not advanced:
            problems.append(f"{path} must advance beyond {old}, got {version}")
    if problems:
        reason = "app contract changed" if app_changed else f"API_VERSION {base_api} -> {head_api}"
        print(f"::error::SDK release rule ({reason}): " + ", ".join(problems))
        return False, ", ".join(problems)
    note = f"API_VERSION {head_api}, SDK {head_npm}, lastdb_api {head_api_crate}"
    print(f"sdk release rule: {note}")
    return True, note
