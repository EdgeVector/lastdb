#!/usr/bin/env python3
"""Derive the lastdbd socket surface from the contract.

The Rust constants in `contracts/lastdb_api/src/version.rs` are the only hand-edited
interface version numbers (`API_VERSION`, `APP_API_VERSION`) and the two closed name lists
(`Capability` and `Extension`, each one `closed_names!` block). The routes come from the generated OpenAPI
documents (`contracts/snapshots/lastdb-app-api.openapi.json` and
`lastdb-owner-api.openapi.json`), which the `contracts` job regenerates byte for byte from
the `ROUTES` table of `contracts/lastdb_api/src/route.rs`.

This script derives one committed file from those sources:

  contracts/snapshots/lastdb-api-surface.json  app behaviors and frozen CLI commands

`--write` regenerates it. `--check` fails when it is out of date, when `Extension` does
not name exactly the `/app/x/<name>` routes, or when an app behavior names a `since` above
`APP_API_VERSION`. The SDKs take their routes and versions from the generated contract
clients (`scripts/ci/ts_sdk_gen.py`, `lastdb_app_client/build.rs`), not from this file.

The OpenAPI documents own the routes, versions and closed name lists. Only app
behaviors and the frozen CLI lack their own entries in those documents.

`cli` is the frozen command list: the commands other programs call, with their arguments,
exit codes and `--json` types. It comes from the clap definitions of the build
(`lastdb __frozen-commands`), which this script cannot run. `--cli FILE` gives that output;
the `contracts` job and `scripts/ci/sync_contracts.py` pass it. Without `--cli` the committed
list is kept as it is.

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
STABILITY = "docs/stability.md"

def constant(name):
    """A version constant of the contract. It expands the one macro that writes the number."""
    text = (ROOT / VERSION).read_text()
    match = re.search(rf"pub const {name}: u32 = ([a-z_]+)!\(\);", text)
    number = match and re.search(
        rf"macro_rules! {match[1]} \{{\s*\(\) => \{{\s*([0-9]+)\s*\}};\s*\}}", text)
    if not number:
        raise SystemExit(f"api-surface: {VERSION} has no `pub const {name}: u32 = <macro>!();` "
                         "whose macro writes one number")
    return int(number[1])


def stability_versions():
    """The two Today cells of the stability page's API version table."""
    text = (ROOT / STABILITY).read_text()
    rows = re.findall(
        r"^\| `(app_api_version|api_version)` \| ([0-9]+) \|", text, re.M
    )
    versions = {}
    for name, value in rows:
        if name in versions:
            raise SystemExit(f"api-surface: {STABILITY} has more than one Today cell for `{name}`")
        versions[name] = int(value)
    missing = [name for name in ("app_api_version", "api_version") if name not in versions]
    if missing:
        raise SystemExit(
            f"api-surface: {STABILITY} has no Today cell for "
            + ", ".join(f"`{name}`" for name in missing)
        )
    return versions


def closed_names(enum):
    """The wire names of one `closed_names!` block of the contract, in source order."""
    text = (ROOT / VERSION).read_text()
    block = re.search(rf"closed_names! \{{.*?\b{enum}, [A-Z_]+ \{{(.*?)\n    \}}\n\}}", text, re.S)
    names = re.findall(r'^\s+[A-Za-z0-9]+ => "([a-z0-9_]+)",$', block[1], re.M) if block else []
    if not names or len(names) != block[1].count("=>") or len(set(names)) != len(names):
        raise SystemExit(f"api-surface: {VERSION} has no readable `closed_names!` block for {enum}; "
                         "keep each name as `Variant => \"name\",` on one line")
    return names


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
    app, owner = spec_paths(APP_API), spec_paths(OWNER_API)
    app_prefix = f"/app/v{constant('APP_API_VERSION')}/"
    owner_prefix = f"/api/v{constant('API_VERSION')}/"
    if not app or any(not re.fullmatch(rf"{app_prefix}(?:x/)?[a-z][a-z0-9_]*", path) for path in app):
        raise SystemExit(f"api-surface: app routes must use {app_prefix}<operation> or {app_prefix}x/<extension>")
    if any(not path.startswith(owner_prefix) for path in owner):
        raise SystemExit(f"api-surface: owner-only routes must use {owner_prefix}")
    paths = app | owner
    extension_prefix = f"{app_prefix}x/"
    extensions = sorted(p[len(extension_prefix):] for p in paths if p.startswith(extension_prefix))
    routes = sorted(p for p in paths if not p.startswith(extension_prefix))
    return routes, extensions


# The contract document that holds a `--json` type of a frozen command, and where its schemas are.
CLI_DOCUMENTS = {
    "owner": (OWNER_API, ("components", "schemas")),
    "app": (APP_API, ("components", "schemas")),
    "cloud": ("contracts/snapshots/lastdb-cloud.openapi.json", ("components", "schemas")),
    "home": ("contracts/snapshots/disk-format.manifest.json", ("schemas",)),
}


def frozen_commands(cli_file):
    """The frozen command list: from the build's own output, else the committed one."""
    path = Path(cli_file) if cli_file else ROOT / SURFACE
    try:
        loaded = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise SystemExit(f"api-surface: {path} cannot be read: {error}")
    cli = loaded if cli_file else loaded.get("cli")
    if not isinstance(cli, dict) or not cli.get("commands"):
        raise SystemExit(f"api-surface: {path} holds no frozen command list; "
                         "run: python3 scripts/ci/sync_contracts.py --from-run <run_id>")
    return cli


def cli_type_errors(cli):
    """Every frozen JSON output must name a document and a schema in it."""
    errors, schemas = [], {}
    # Clap does not expose these rules after construction. Require the builders
    # that register them for reflection as well as enforcing them in the parser.
    for path in (ROOT / "lastdb_node/src/bin/lastdb/cli_defs").glob("*.rs"):
        if path.name == "relations.rs":
            continue
        for attr in re.findall(r"#\[arg\((.*?)\)\]", path.read_text(), re.S):
            if re.search(r"\b(?:requires\w*|required_unless\w*|required_if\w*)\s*[=(]", attr):
                errors.append(f"{path.name}: use a LinkedArg builder for CLI requirements")
    for command in cli["commands"]:
        for row in command.get("json") or []:
            document = row.get("document")
            if document not in CLI_DOCUMENTS:
                errors.append(f"{command['path']}: unknown document {document!r}")
                continue
            if document not in schemas:
                rel, keys = CLI_DOCUMENTS[document]
                node = json.loads((ROOT / rel).read_text())
                for key in keys:
                    node = node.get(key) or {}
                schemas[document] = node
            for name in [row["type"]] + ([row["failure_type"]] if "failure_type" in row else []):
                if name not in schemas[document]:
                    errors.append(f"frozen command {command['path']}: --json type {name} is not a schema "
                                  f"of {CLI_DOCUMENTS[document][0]}")
    return errors


def current_surface(cli_file=None):
    return {
        "app_behaviors": app_behaviors(),
        "cli": frozen_commands(cli_file),
    }


def surface_text(surface):
    return json.dumps(surface, indent=2) + "\n"


def enum_names(schema):
    """The names of a closed enum, or of an open one (`x-lastdb-open`, the names under `oneOf`)."""
    if "enum" in schema:
        return schema["enum"]
    return [name for part in schema.get("oneOf", []) for name in part.get("enum", [])]


def errors_of(surface):
    errors = []
    _, extensions = contract_routes()
    documented = stability_versions()
    for cell, constant_name in (("app_api_version", "APP_API_VERSION"), ("api_version", "API_VERSION")):
        expected = constant(constant_name)
        if documented[cell] != expected:
            errors.append(f"{STABILITY}: `{cell}` Today is {documented[cell]}, expected {expected}")
    for rel, version in ((APP_API, "APP_API_VERSION"), (OWNER_API, "API_VERSION")):
        doc = json.loads((ROOT / rel).read_text())
        if doc["info"]["version"] != str(constant(version)):
            errors.append(f"{rel}: expected {version}")
        for kind, names in (("Extension", extensions_json()),):
            if enum_names(doc["components"]["schemas"][kind]) != names:
                errors.append(f"{rel}: {kind} names differ from {VERSION}")
    if extensions_json() != extensions:
        errors.append(
            "Extension does not name exactly the /app/x/ routes of the contract "
            f"{json.dumps(extensions)}; edit the Extension block in {VERSION}"
        )
    version = constant("APP_API_VERSION")
    ahead = sorted(row["id"] for row in surface["app_behaviors"] if not 1 <= row["since"] <= version)
    if ahead:
        errors.append(f"a behavior names a `since` outside 1 through APP_API_VERSION {version}: "
                      + ", ".join(ahead))
    return errors + cli_type_errors(surface["cli"])


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="regenerate the committed file")
    mode.add_argument("--check", action="store_true", help="fail when a rule is broken")
    parser.add_argument("--cli", help="output of `lastdb __frozen-commands` of this build")
    args = parser.parse_args()

    surface = current_surface(args.cli)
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
                errors.append(f"{path} is out of date; run: python3 scripts/ci/sync_contracts.py --from-run <run_id> "
                              "(or python3 scripts/lints/api_surface.py --write when no command changed)")
    if errors:
        for error in errors:
            print(f"api-surface: FAIL {error}", file=sys.stderr)
        return 1
    print(f"api-surface: OK app_behaviors={len(surface['app_behaviors'])} "
          f"frozen_commands={len(surface['cli']['commands'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
