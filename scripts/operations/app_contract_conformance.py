#!/usr/bin/env python3
"""App contract conformance: on one real node, every behavior LastDB promises to an installed app.

The app contract is the only thing LastDB and an app share: the shape of the app API (the
OpenAPI snapshot) and the behaviors of `APP_BEHAVIORS` in contracts/lastdb_api/src/behaviors.rs.
LastDB proves the behaviors here, on every build, with code of this repository only. An app
proves itself on a released LastDB in its own repository. LastDB CI installs no registry app
(Tom, 2026-12-07), so this check is what stands between a change and the apps.

One node on a fresh generated home. A sample app is installed the way `lastdb app install`
does it on the owner socket: its grant (POST /api/apps/register) and each schema of its
manifest (POST /api/apps/declare-schema). After that every call is the app's: the app socket,
its app id, its grant. The cases are in app_contract_cases.py, one per behavior.

Three rounds prove the behavior `restart`: every case on the started node, then again after a
clean stop and start, then again after a crash (SIGKILL). After each start the records of the
earlier rounds are read before anything new is written.

The check fails when a behavior has no case and when a case has no behavior. When an app breaks
on a build that passed this check, add the missing behavior and its case. Do not run the app here.

  --daemon/--cli                        the build under test (CI, every PR and main push)
  --bundle/--manifest/--version/--source  the packaged release bundle (nightly and stable)

Synthetic data only. No primary access, no cloud, no registry, no app repository.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "release")]
from app_contract_cases import APP, CASES, App, manifests, require  # noqa: E402

SURFACE = _OPS.parents[1] / "contracts" / "snapshots" / "lastdb-api-surface.json"
# A round's name is part of a field name the sample app adds in that round.
ROUNDS = ("first", "clean", "crash")


def promised():
    """The behaviors of the app contract: the generated copy of `APP_BEHAVIORS`."""
    return {row["id"]: row["promise"] for row in json.loads(SURFACE.read_text())["app_behaviors"]}


def install(node):
    """The owner-socket calls of an install, for each app. Returns the call that declares a schema."""
    def declare_schema(app_id, schema):
        return node.call("/api/apps/declare-schema", {"app_id": app_id, "schema": schema})

    for manifest in manifests():
        for schema in manifest["schemas"]:
            reply = declare_schema(manifest["app_id"], schema)
            require(reply.get("schema_name") == schema["name"], f"a schema was not declared: {reply!r}")
        reply = node.call("/api/apps/register", {"app": manifest["app_id"], "access": manifest["access"]})
        require(reply.get("app") == manifest["app_id"], f"an app was not registered: {reply!r}")
    return declare_schema


def run(node, say=print):
    """Prove every behavior on the started node. The node is running again when this returns."""
    behaviors = promised()
    covered = set(CASES) | {"restart"}
    require(covered == set(behaviors),
            "the behaviors of the app contract and the cases of this check differ: "
            f"no case for {sorted(set(behaviors) - covered)}, no behavior for {sorted(covered - set(behaviors))}")
    app = App(node, APP)
    app.declare_schema, app.rounds = install(node), []
    for tag in ROUNDS:
        if app.rounds:
            node.stop(crash=tag == "crash")
            node.start()
            for earlier in app.rounds:
                for behavior, check in CASES.items():
                    attempt(behavior, f"what round {earlier} left, after the {tag} start", check, app, earlier, True)
        app.rounds.append(tag)
        for behavior, check in CASES.items():
            attempt(behavior, f"round {tag}", check, app, tag, False)
        say(f"App contract, round {tag}: {len(CASES)} behaviors hold"
            + ("" if tag == "first" else f", and the records of {len(app.rounds) - 1} earlier round(s) are read"))
    for name in sorted(behaviors):
        say(f"  {name}: {behaviors[name]}")
    return {"schema": "lastdb.app-contract.conformance.v1", "passed": True, "rounds": list(ROUNDS),
            "behaviors": sorted(behaviors)}


def attempt(behavior, when, check, app, tag, kept):
    try:
        check(app, tag, kept)
    except Exception as error:
        raise RuntimeError(f"app contract behavior `{behavior}` does not hold ({when}): {error}") from error


def build_version(daemon):
    done = subprocess.run([str(daemon), "--version"], check=True, capture_output=True, text=True, timeout=20)
    return done.stdout.split()[-1]


def main():
    from nightly_probe import OwnedNode, unpack
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "bundle", "manifest"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--version")
    parser.add_argument("--source")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    packaged = args.bundle is not None
    if packaged != (args.manifest is not None and args.version is not None and args.source is not None) \
            or packaged == (args.daemon is not None and args.cli is not None):
        parser.error("give --daemon and --cli, or --bundle, --manifest, --version and --source")
    args.output.mkdir(parents=True, exist_ok=True)
    version = args.version if packaged else build_version(args.daemon)
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), args.output, version)
    try:
        if packaged:
            unpack(args.bundle, json.loads(args.manifest.read_text()), node.binaries, version, args.source)
        else:
            shutil.copy2(args.daemon, node.binaries / "lastdbd")
            shutil.copy2(args.cli, node.binaries / "lastdb")
        node.start()
        result = run(node)
    finally:
        node.close()
    result.update(version=version, packaged=packaged, daemon_stopped=True, home_removed=True)
    (args.output / "conformance.json").write_text(json.dumps(result, indent=2) + "\n")
    line = (f"App contract conformance passed on {version}: {len(result['behaviors'])} behaviors, "
            "each after a start, a clean restart and a crash.")
    print(line, flush=True)
    with open(os.environ.get("GITHUB_STEP_SUMMARY", os.devnull), "a", encoding="utf-8") as stream:
        stream.write(line + "\n")


if __name__ == "__main__":
    main()
