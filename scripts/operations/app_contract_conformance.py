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
its app id, its grant. The managed behaviors also install this repository's
small local sample through `app install --from-checkout`, without a registry,
declaring the advertised extensions and refusing an unknown extension without
changing the installed app. They check its mailbox capability, inherited log
descriptors and content isolation. The cases are in
app_contract_cases.py, one per behavior.

Three rounds prove the behavior `restart`: every case on the started node, then again after a
clean stop and start, then again after a crash (SIGKILL). After each start the records of the
earlier rounds are read before anything new is written.

The `shared-` behaviors need several nodes and a relay. Their case is LastDB's own shared database
proof (shared_database_proof.py): a publisher and its members as real nodes that sync through the
relay at --relay-url, every call on the app socket. It runs when --relay-url is given. A run without
a relay proves the one-node behaviors and names the ones it did not run; --all refuses that.

Every exchange is checked against the API contract (scripts/lib/lastdb_contract.py, through
harness.send_unix_request): every reply against the response of its status, and every request
the node accepted.

The check fails when a behavior has no case and when a case has no behavior. When an app breaks
on a build that passed this check, add the missing behavior and its case. Do not run the app here.

  --daemon/--cli                        the build under test (CI, every PR and main push)
  --relay-url/--relay-data/--all        with --daemon/--cli: also the `shared-` behaviors, on that relay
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
from v1_records import contract  # noqa: E402
from app_contract_cases import APP, CASES, App, cleanup_launcher_dirs, manifests, require  # noqa: E402
from app_contract_cases_tier1 import tier1_manifests  # noqa: E402


SURFACE = _OPS.parents[1] / "contracts" / "snapshots" / "lastdb-api-surface.json"
# A round's name is part of a field name the sample app adds in that round.
ROUNDS = ("first", "clean", "crash")
# The behaviors that need several nodes and a relay, and the proof of this repository that is their case.
RELAY_CASES = {"shared-write": "shared_database_proof.py", "shared-read": "shared_database_proof.py"}


def promised():
    """The behaviors of the app contract: the generated copy of `APP_BEHAVIORS`."""
    return {row["id"]: row["promise"] for row in json.loads(SURFACE.read_text())["app_behaviors"]}


def install(node):
    """The owner-socket calls of an install, for each app. Returns the call that declares a schema."""
    def declare_schema(app_id, schema):
        return node.call("/api/apps/declare-schema", {"app_id": app_id, "schema": schema})

    for manifest in [*manifests(), *tier1_manifests()]:
        for schema in manifest["schemas"]:
            reply = declare_schema(manifest["app_id"], schema)
            require(reply.get("schema_name") == schema["name"], f"a schema was not declared: {reply!r}")
        data_dir = node.root / "app-data" / manifest["app_id"] / "data"
        data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        reply = node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": manifest["app_id"], "access": manifest["access"], "data": str(data_dir),
        })
        require(reply.get("app") == manifest["app_id"], f"an app was not registered: {reply!r}")
    return declare_schema


def run(node, say=print):
    """Prove every behavior on the started node. The node is running again when this returns."""
    behaviors = promised()
    covered = set(CASES) | {"restart"} | set(RELAY_CASES)
    require(covered == set(behaviors),
            "the behaviors of the app contract and the cases of this check differ: "
            f"no case for {sorted(set(behaviors) - covered)}, no behavior for {sorted(covered - set(behaviors))}")
    app = App(node, APP)
    app.declare_schema, app.rounds = install(node), []
    try:
        for tag in ROUNDS:
            if app.rounds:
                node.stop(crash=tag == "crash")
                cleanup_launcher_dirs(app)
                app.launcher_dirs = []
                node.start()
                for earlier in app.rounds:
                    for behavior, check in CASES.items():
                        attempt(behavior, f"what round {earlier} left, after the {tag} start", check, app, earlier, True)
            app.rounds.append(tag)
            for behavior, check in CASES.items():
                attempt(behavior, f"round {tag}", check, app, tag, False)
            say(f"App contract, round {tag}: {len(CASES)} behaviors hold"
                + ("" if tag == "first" else f", and the records of {len(app.rounds) - 1} earlier round(s) are read"))
    except BaseException:
        node.stop()
        raise
    finally:
        cleanup_launcher_dirs(app)
    proven = sorted(set(behaviors) - set(RELAY_CASES))
    for name in proven:
        say(f"  {name}: {behaviors[name]}")
    return {"schema": "lastdb.app-contract.conformance.v1", "passed": True, "rounds": list(ROUNDS),
            "behaviors": proven, "needs_relay": sorted(RELAY_CASES)}


def run_shared(args, say=print):
    """Prove the `shared-` behaviors: the shared database proof on real nodes and the relay."""
    behaviors = promised()
    for script in sorted(set(RELAY_CASES.values())):
        ids = sorted(name for name, case in RELAY_CASES.items() if case == script)
        command = [sys.executable, str(_OPS / script), "--daemon", str(args.daemon), "--cli", str(args.cli),
                   "--relay-url", args.relay_url, "--revision", args.revision or "unknown",
                   "--output", str(args.output / "shared")]
        if args.relay_data is not None:
            command += ["--relay-data", str(args.relay_data)]
        if subprocess.run(command, check=False).returncode != 0:
            named = ", ".join(f"`{name}`" for name in ids)
            raise RuntimeError(f"app contract behavior {named} does not hold: {script} failed (its output is above)")
        for name in ids:
            say(f"  {name}: {behaviors[name]}")
    return sorted(RELAY_CASES)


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
    parser.add_argument("--relay-url", help="a relay for the `shared-` behaviors (CI: a reference_relay of the run)")
    parser.add_argument("--relay-data", type=Path, help="the data directory of that reference relay")
    parser.add_argument("--revision", help="the source revision, for the shared database proof")
    parser.add_argument("--all", action="store_true", help="fail unless every promised behavior ran")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    packaged = args.bundle is not None
    if packaged != (args.manifest is not None and args.version is not None and args.source is not None) \
            or packaged == (args.daemon is not None and args.cli is not None):
        parser.error("give --daemon and --cli, or --bundle, --manifest, --version and --source")
    if args.relay_url is None and args.all or args.relay_url is not None and packaged:
        parser.error("--all needs --relay-url, and --relay-url needs --daemon and --cli")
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
    line = (f"App contract conformance passed on {version}: {len(result['behaviors'])} behaviors, "
            "each after a start, a clean restart and a crash")
    if args.relay_url is not None:
        shared = run_shared(args)
        result["behaviors"], result["needs_relay"] = sorted(result["behaviors"] + shared), []
        line += f"; {len(shared)} shared database behaviors on real nodes and a relay."
    else:
        line += f". Not run here (they need a relay): {', '.join(result['needs_relay'])}."
    (args.output / "conformance.json").write_text(json.dumps(result, indent=2) + "\n")
    print(line, flush=True)
    with open(os.environ.get("GITHUB_STEP_SUMMARY", os.devnull), "a", encoding="utf-8") as stream:
        stream.write(line + "\n")


if __name__ == "__main__":
    main()
