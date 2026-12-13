#!/usr/bin/env python3
"""Derive the lastdbd socket surface from the contract.

The Rust constants in `contracts/lastdb_api/src/version.rs` are the only hand-edited
interface version numbers (`API_VERSION`, `APP_API_VERSION`) and the two closed name lists
(`Capability` and `Extension`, each one `closed_names!` block). The routes come from the generated OpenAPI
documents (`contracts/snapshots/lastdb-app-api.openapi.json` and
`lastdb-owner-api.openapi.json`), which the `contracts` job regenerates byte for byte from
the `ROUTES` table of `contracts/lastdb_api/src/route.rs`.

This script derives one committed file from those sources:

  contracts/snapshots/lastdb-api-surface.json  routes, capabilities, versions, app behaviors

`--write` regenerates it. `--check` fails when it is out of date, when `Extension` does
not name exactly the `/v1/x/<name>` routes, or when an app behavior names a `since` above
`APP_API_VERSION`. The SDKs take their routes and versions from the generated contract
clients (`scripts/ci/ts_sdk_gen.py`, `lastdb_app_client/build.rs`), not from this file.

There is no supported range. The version rules (one number per contract; any change to this
surface changes `API_VERSION` in the same change) are `scripts/ci/check_contracts.py`.

`app_behaviors` is the list `APP_BEHAVIORS` of `contracts/lastdb_api/src/behaviors.rs`: what
an installed app may rely on. `scripts/operations/app_contract_conformance.py` proves each
one on a real node.
"""

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VERSION = "contracts/lastdb_api/src/version.rs"
BEHAVIORS = "contracts/lastdb_api/src/behaviors.rs"
APP_API = "contracts/snapshots/lastdb-app-api.openapi.json"
OWNER_API = "contracts/snapshots/lastdb-owner-api.openapi.json"
SURFACE = "contracts/snapshots/lastdb-api-surface.json"

EXTENSION_PREFIX = "/v1/x/"


def constant(name):
    match = re.search(rf"pub const {name}: u32 = ([0-9]+);", (ROOT / VERSION).read_text())
    if match is None:
        raise SystemExit(f"api-surface: {VERSION} has no literal `pub const {name}: u32`")
    return int(match[1])


def closed_names(enum):
    """The wire names of one `closed_names!` block of the contract, in source order."""
    text = (ROOT / VERSION).read_text()
    block = re.search(rf"closed_names! \{{.*?\b{enum}, [A-Z_]+ \{{(.*?)\n    \}}\n\}}", text, re.S)
    names = re.findall(r'^\s+[A-Za-z0-9]+ => "([a-z0-9_]+)",$', block[1], re.M) if block else []
    if not names or len(names) != block[1].count("=>") or len(set(names)) != len(names):
        raise SystemExit(f"api-surface: {VERSION} has no readable `closed_names!` block for {enum}; "
                         "keep each name as `Variant => \"name\",` on one line")
    return names


def capabilities():
    return sorted(closed_names("Capability"))


def extensions_json():
    """The names of `Extension`, in the order the node reports them."""
    return closed_names("Extension")


BEHAVIOR_ENTRY = re.compile(
    r'AppBehavior \{\s*id: "([a-z0-9-]+)",\s*since: ([0-9]+),\s*promise: "([^"\\]+)",\s*\}')


def app_behaviors():
    """`APP_BEHAVIORS`, in source order: what an installed app may rely on."""
    text = (ROOT / BEHAVIORS).read_text()
    found = [{"id": name, "since": int(since), "promise": promise}
             for name, since, promise in BEHAVIOR_ENTRY.findall(text)]
    ids = [row["id"] for row in found]
    # Every `AppBehavior {` after the struct definition is one entry of the list.
    if not found or len(found) != text.count("AppBehavior {") - 1 or len(set(ids)) != len(ids):
        raise SystemExit(f"api-surface: {BEHAVIORS} holds an entry this script cannot read, or an id twice; "
                         "keep each entry as `id`, `since`, `promise`, one field per line")
    return found


def spec_paths(rel):
    try:
        spec = json.loads((ROOT / rel).read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise SystemExit(f"api-surface: {rel} cannot be read: {error}")
    return set(spec.get("paths") or {})


def contract_routes():
    """The routes of both documents, and the names of the app API extensions."""
    paths = spec_paths(APP_API) | spec_paths(OWNER_API)
    extensions = sorted(p[len(EXTENSION_PREFIX):] for p in paths if p.startswith(EXTENSION_PREFIX))
    routes = sorted(p for p in paths if not p.startswith(EXTENSION_PREFIX))
    return routes, extensions


def current_surface():
    routes, extensions = contract_routes()
    return {
        "api_version": constant("API_VERSION"),
        "app_api_version": constant("APP_API_VERSION"),
        "capabilities": capabilities(),
        "routes": routes,
        "extensions": extensions,
        "app_behaviors": app_behaviors(),
    }


def surface_text(surface):
    return json.dumps(surface, indent=2) + "\n"


def errors_of(surface):
    errors = []
    if extensions_json() != surface["extensions"]:
        errors.append(
            "Extension does not name exactly the /v1/x/ routes of the contract "
            f"{json.dumps(surface['extensions'])}; edit the Extension block in {VERSION}"
        )
    ahead = sorted(row["id"] for row in surface["app_behaviors"] if row["since"] > surface["app_api_version"])
    if ahead:
        errors.append(f"a behavior names a `since` above APP_API_VERSION {surface['app_api_version']}: "
                      + ", ".join(ahead))
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="regenerate the committed file")
    mode.add_argument("--check", action="store_true", help="fail when a rule is broken")
    args = parser.parse_args()

    surface = current_surface()
    outputs = {SURFACE: surface_text(surface)}
    if args.write:
        for path, text in outputs.items():
            (ROOT / path).write_text(text)
            print(f"api-surface: wrote {path}")
    errors = errors_of(surface)
    if args.check:
        for path, text in outputs.items():
            file = ROOT / path
            if not file.is_file() or file.read_text() != text:
                errors.append(f"{path} is out of date; run: python3 scripts/lints/api_surface.py --write")
    if errors:
        for error in errors:
            print(f"api-surface: FAIL {error}", file=sys.stderr)
        return 1
    print(f"api-surface: OK api_version={surface['api_version']} "
          f"app_api_version={surface['app_api_version']} "
          f"routes={len(surface['routes'])} capabilities={len(surface['capabilities'])} "
          f"extensions={len(surface['extensions'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
