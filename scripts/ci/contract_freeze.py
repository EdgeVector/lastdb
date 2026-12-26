"""Reject changes that break either the first frozen contract or a later addition.

The baseline is a commit, never a second hand-maintained copy of the contracts.
Read it from the base's first-parent history so feature-branch commits, rebases
and squash merges cannot silently replace it.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import tomllib

from contract_actions import normalize_action_additions

ROOT = Path(__file__).resolve().parents[2]
MARKER = "contracts/freeze.toml"
SNAP = "contracts/snapshots/"
DOCUMENTS = {
    "app": "lastdb-app-api", "owner": "lastdb-owner-api",
    "relay": "lastdb-cloud-relay", "cloud": "lastdb-cloud",
}
VECTORS = ("mutation_log/vectors/keys", "mutation_log/vectors/protocol",
           "portable_formats/vectors/formats", "portable_formats/vectors/install")
HTTP = {"get", "put", "post", "delete", "patch", "head", "options", "trace"}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def read(revision, path):
    if revision:
        return git("show", f"{revision}:{path}")
    return (ROOT / path).read_text().strip()


def snapshot(revision, name):
    return json.loads(read(revision, SNAP + name + ".json"))


def require(ok, message):
    if not ok:
        raise ValueError(message)


def exact(old, new, where):
    # True and 1 compare equal in Python, but are distinct JSON contract values.
    require(json.dumps(old, sort_keys=True) == json.dumps(new, sort_keys=True),
            f"{where} changed")


def keyed(items, *fields):
    rows = {tuple(row[k] for k in fields): row for row in items}
    require(len(rows) == len(items), f"duplicate identities in {fields}")
    return rows


def retained(old, new, where):
    for name in old:
        require(name in new, f"{where} lost {name}")
        exact(old[name], new[name], f"{where} {name}")


def shape(value):
    """Ignore prose in schema objects, never a field whose name is description."""
    if isinstance(value, list):
        return [shape(v) for v in value]
    if isinstance(value, dict):
        return {k: shape(v) for k, v in value.items()
                if not (k in {"description", "summary"} and isinstance(v, str))}
    return value


def open_values(old, new, where):
    """Allow new values only on enums with an explicit unknown-value fallback."""
    for key in ("enum", "oneOf"):
        if key not in old:
            continue
        before, after = old[key], new.get(key, [])
        if before == after:
            continue
        # Open enums may mix an enum of strings with non-string alternatives.
        if key == "oneOf":
            before, after = list(before), list(after)
            enum_groups = [v for v in before if v.get("type") == "string" and "enum" in v]
            for group in enum_groups:
                candidates = [v for v in after if v.get("type") == "string" and "enum" in v]
                require(len(candidates) == 1, f"{where} changed its string variant")
                open_values(group, candidates[0], where)
                exact(group, candidates[0], where)
            if before == after:
                continue
        # Only simple string extensions are inferred safe. Tagged unions require
        # coordinated catch-all exclusions and a discriminator review.
        def literal(item):
            if key == "oneOf" and isinstance(item, dict) and set(item) <= {"type", "const"}:
                return item.get("const")
            return item

        names = [literal(item) for item in after]
        require(all(isinstance(name, str) for name in names)
                and len(set(names)) == len(names) and all(v in after for v in before),
                f"{where} changed an existing variant or its fallback")
        new[key] = before
        if "x-lastdb-retryable" in old:
            retry = new.get("x-lastdb-retryable", [])
            require(set(retry) <= set(names), f"{where} has an unknown retry code")
            exact(sorted(old["x-lastdb-retryable"]), sorted(set(retry) & set(before)), where)
            new["x-lastdb-retryable"] = old["x-lastdb-retryable"]


def schema(old, new, where):
    """New optional members must leave all existing constraints and required sets intact."""
    if not isinstance(old, dict) or not isinstance(new, dict):
        exact(old, new, where)
        return
    if old.get("x-lastdb-open") is True:
        open_values(old, new, where)
    if "items" in old and "items" in new:
        schema(old["items"], new["items"], where + "[]")
    if "properties" in old:
        before, after = old["properties"], new.get("properties", {})
        for key in before:
            require(key in after, f"{where} lost field {key}")
            schema(before[key], after[key], f"{where}.{key}")
        # A closed reader cannot accept new members. Introduce a distinct
        # operation for an extended closed record, or negotiate it first.
        if old.get("additionalProperties", True) is True:
            for key in after.keys() - before.keys():
                require(key not in new.get("required", ()), f"{where}.{key} became required")
                del after[key]
    exact(old, new, where)


def app_error_default(before, after):
    """Permit only an additive fallback to the app's existing shared refusal.

    Existing successes, statuses, methods and the shared Error component stay
    under exact comparison. Once present the fallback cannot be changed or lost.
    """
    error = {"$ref": "#/components/responses/Error"}
    for method in HTTP & before.keys() & after.keys():
        prior = before[method]["responses"]
        current = after[method]["responses"]
        if "default" in prior or current.get("default") != error:
            continue
        refusals = [reply for code, reply in prior.items() if code.startswith(("4", "5"))]
        if refusals and all(reply == error for reply in refusals):
            del current["default"]


def document(old, new, name):
    old, new = shape(old), shape(new)
    normalize_action_additions(old, new)
    prior, current = old["components"], new["components"]
    for key in ("responses", "parameters", "securitySchemes", "headers"):
        if key in prior:
            retained(prior[key], current[key], f"{name}.{key}")
            current[key] = prior[key]
    for key, value in prior["schemas"].items():
        require(key in current["schemas"], f"{name} lost schema {key}")
        # This rendered explanation repeats the machine mapping checked below.
        if key == "Error" and "x-lastdb-error-http-status" in old:
            value.pop("x-lastdb-status-codes", None)
            current["schemas"][key].pop("x-lastdb-status-codes", None)
        schema(value, current["schemas"][key], f"{name}.{key}")
    current["schemas"] = prior["schemas"]
    for path, item in old["paths"].items():
        require(path in new["paths"], f"{name} lost {path}")
        now = new["paths"][path]
        if name == "app":
            app_error_default(item, now)
        require(now.keys() - item.keys() <= HTTP, f"{name} changed path options on {path}")
        retained(item, now, f"{name} {path}")
    new["paths"] = old["paths"]
    field = "x-lastdb-error-http-status"
    if field in old:
        retained(old[field], new[field], name + " status")
        new[field] = old[field]
    exact(old, new, name + " version, limits, security or metadata")


def arguments(before, after, label):
    old, new = keyed(before, "name"), keyed(after, "name")
    retained(old, new, label)
    for key in new.keys() - old.keys():
        require(key[0].startswith("--") and new[key].get("required") is False,
                f"{label} added a positional or required argument {key}")
    # Reordering positionals changes the invocation even when all names survive.
    exact([a["name"] for a in before if not a["name"].startswith("-")],
          [a["name"] for a in after if not a["name"].startswith("-")], label)


def surface(before, after):
    retained(keyed(before["app_behaviors"], "id"), keyed(after["app_behaviors"], "id"),
             "app behavior")
    old, new = before["cli"], after["cli"]
    arguments(old.pop("global_args"), new.pop("global_args"), "global flags")
    commands = keyed(new.pop("commands"), "program", "path")
    for key, command in keyed(old.pop("commands"), "program", "path").items():
        require(key in commands, f"lost CLI command {key}")
        current = commands[key]
        arguments(command.pop("args"), current.pop("args"), str(key))
        exact(command, current, f"{key} exit codes, relations or JSON bindings")
    exact(old, new, "global CLI rules")


def disk(before, after):
    old, new = shape(before), shape(after)
    require(new["versions"]["HOME_FORMAT"] >= old["versions"]["HOME_FORMAT"],
            "home writer regressed")
    old_rows, new_rows = old["snapshot"]["row_kinds"], new["snapshot"]["row_kinds"]
    prior = keyed(old_rows, "collection", "at")
    retained(prior, keyed(new_rows, "collection", "at"), "snapshot row kind")
    identity = lambda row: (row["collection"], row["at"])
    exact([identity(row) for row in old_rows],
          [identity(row) for row in new_rows if identity(row) in prior], "snapshot row order")
    new["snapshot"]["row_kinds"] = old_rows
    # Writer bytes change with the counter. The minimum and the grammar stay fixed.
    for versions in (old["versions"], new["versions"]):
        writer = versions.pop("HOME_FORMAT")
        reader = versions["HOME_MIN_READER"]
        for key, text in (("HOME_FORMAT_BYTES", f"writer={writer}\nmin_reader={reader}\n"),
                          ("ACCEPTED_HOME_FORMAT_BYTES", f"format={writer}\n")):
            exact({"hex": text.encode().hex(), "utf8": text}, versions.pop(key), key)
    for key, value in old["schemas"].items():
        schema(value, new["schemas"][key], "stored " + key)
    new["schemas"] = old["schemas"]
    for key in ("versions", "binary_formats", "crypto_domains", "layout", "kv"):
        if isinstance(old[key], dict):
            retained(old[key], new[key], key)
            new[key] = old[key]
    retained(keyed(old["stored"], "root", "at"), keyed(new["stored"], "root", "at"),
             "stored path or encoding")
    new["stored"] = old["stored"]
    exact(old, new, "disk layout")


def compare(base):
    for family, filename in DOCUMENTS.items():
        name = filename + ".openapi"
        document(snapshot(base, name), snapshot(None, name), family)
    surface(snapshot(base, "lastdb-api-surface"), snapshot(None, "lastdb-api-surface"))
    disk(snapshot(base, "disk-format.manifest"), snapshot(None, "disk-format.manifest"))
    exact(snapshot(base, "schema-ids"), snapshot(None, "schema-ids"), "schema identity")
    labels = "contracts/labels.toml"
    def bindings(ref):
        rows = tomllib.loads(read(ref, labels))["label"]
        return {key: (row["value"], row["use"]) for key, row in keyed(rows, "const").items()}
    retained(bindings(base), bindings(None), "signed label")
    for item in VECTORS:
        path = "contracts/" + item + ".json"
        exact(json.loads(read(base, path)), json.loads(read(None, path)), item)
    print(f"Additive compatibility preserved against {base}")


def check(base):
    base = git("rev-parse", "--verify", base + "^{commit}")
    marker = read(None, MARKER)
    config = tomllib.loads(marker)
    for family, filename in DOCUMENTS.items():
        version = snapshot(None, filename + ".openapi")["info"]["version"]
        exact(str(config[family]), version, family + " version")
    exact(config["min_reader"], snapshot(None, "disk-format.manifest")["versions"]["HOME_MIN_READER"],
          "minimum home reader")
    added = git("log", "--first-parent", "--diff-filter=A", "--format=%H", base, "--", MARKER)
    if not added:
        require(base == config["previous"], "unexpected freeze parent, review the new base")
        print(f"Establishing the initial frozen shapes after {base}")
        return
    require(len(added.splitlines()) == 1, "freeze marker was replaced")
    exact(config["previous"], git("rev-parse", added + "^1"), "freeze parent")
    for revision in dict.fromkeys((added, base)):
        exact(read(revision, MARKER), marker, "freeze marker")
        compare(revision)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    try:
        check(parser.parse_args().base)
    except (KeyError, TypeError, ValueError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"::error::Contract freeze: {error}") from error
