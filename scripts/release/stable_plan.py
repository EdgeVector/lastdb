#!/usr/bin/env python3
"""Freeze, gate, and compatibility-prove a stable LastDB release.

Exact-source gates wait on log-sync-proofs-complete. Deployed Exemem proofs
retry bare 5xx on presigned store GETs (see personal_proof_segments.store_download).
"""

from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from nightly_package import write_json
from nightly_gates import RELEASE_GATE_WAIT_SECONDS, choose_source, wait_gates
from nightly_plan import _capture
from stable_place import place_manifest_schemas
from stable_plan_apps import (
    APPS,
    TAP,
    api,
    app_sources,
    installed_app_sources,
)

# The one shipped target (the Homebrew formula and the primary). Compatibility and the
# smoke test run this bundle, so the tested bytes are the bytes Homebrew installs.
TARGET = "aarch64-apple-darwin"


def load(path):
    result = json.loads(Path(path).read_text())
    if (result.get("repository") != "EdgeVector/lastdb"
            or not re.fullmatch(r"[0-9a-f]{40}", result.get("source", ""))
            or not re.fullmatch(r"\d+\.\d+\.\d+", result.get("version", ""))
            or result.get("tag") != "v" + result["version"]
            or type(result.get("publish")) is not bool):
        raise ValueError("Invalid stable plan")
    return result


def make(output):
    source = _capture(["git", "rev-parse", "HEAD"]).strip()
    event = os.environ["GITHUB_EVENT_NAME"]
    publish = event != "pull_request"
    if publish and os.environ.get("GITHUB_REF") != "refs/heads/main":
        raise ValueError("Stable publication only runs from main")
    if _capture(["git", "status", "--porcelain"]).strip():
        raise ValueError("Release source must be clean")
    if publish:
        # Stop at once when a gate of this source was cancelled or failed; wait only for running gates.
        choose_source(source)
    formula = api(f"repos/{TAP}/contents/Formula/lastdb.rb?ref=main")
    match = re.search(r'^\s*version "(\d+)\.(\d+)\.(\d+)"', base64.b64decode(formula["content"]).decode(), re.M)
    if match is None:
        raise ValueError("The stable formula has no explicit numeric version")
    version = ".".join((*match.groups()[:2], str(int(match[3]) + 1)))
    plan = {"repository": "EdgeVector/lastdb", "source": source, "version": version,
            "base": os.environ.get("BASE_SHA") or _capture(["git", "rev-parse", "HEAD^"]).strip(),
            "tag": "v" + version, "publish": publish, "event_name": event,
            "epoch": int(_capture(["git", "show", "-s", "--format=%ct", source])),
            "run_url": f"https://github.com/EdgeVector/lastdb/actions/runs/{os.environ['GITHUB_RUN_ID']}",
            "apps": app_sources()}
    plan["installed_apps"] = {} if publish else installed_app_sources(plan["apps"])
    marker = f"<!-- lastdb-stable:v1 source={source} "
    rows = api(f"repos/{TAP}/releases?per_page=100")
    skip = publish and any(not row["draft"] and not row["prerelease"] and marker in row.get("body", "") for row in rows)
    Path(output).write_text(json.dumps(plan, indent=2) + "\n")
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        for key in ("source", "version", "tag", "base"):
            stream.write(f"{key}={plan[key]}\n")
        stream.write(f"skip={str(skip).lower()}\n")
    return plan


def command(argv, environment, directory, output, name, body=None, timeout=300, retain_output=True, accept_exit=(0,)):
    with (output / (name + ".log")).open("w") as log:
        result = subprocess.run(argv, cwd=directory, env=environment, input=body, text=True,
                                stdout=subprocess.PIPE, stderr=log, timeout=timeout)
        if result.returncode not in accept_exit or len(result.stdout) > 1024 ** 2:
            raise RuntimeError(f"App operation {name} failed; see its CI artifact")
        if retain_output:
            log.write(result.stdout)
    return result.stdout


def source_for(node, plan, app, output, environment, cli):
    prefix = [str(cli), "--data-dir", str(node.home), "app"]
    # The owned home sets ENVIRONMENT=dev so the daemon stays off the cloud.
    # Frozen stable SHAs come from the prod index, so name that index here.
    registry = ["--env", "prod", "--channel", "stable"]
    resolved = subprocess.run([*prefix, "list", app, *registry, "--json"],
                              env=environment, capture_output=True, text=True, timeout=60)
    if resolved.returncode == 0 and json.loads(resolved.stdout).get("sha") == plan["apps"][app]:
        command([*prefix, "install", app, *registry, "--accept-install"],
                environment, output, output, app + "-registry-install", timeout=600)
        active = Path(environment["LASTDB_APPS_ROOT"]) / app / "current"
        receipt = json.loads((active / "lastdb-app-install.json").read_text())
        if receipt["sha"] != plan["apps"][app] or receipt.get("inactive") is not False:
            raise ValueError("The activated registry app differs from the frozen source")
        write_json(output / (app + ".install-receipt.json"), receipt)
        return active / "source", True
    source = output / app
    command(["git", "clone", "--no-checkout", f"https://github.com/EdgeVector/{app}.git", str(source)],
            environment, output, output, app + "-clone")
    command(["git", "checkout", "--detach", plan["apps"][app]], environment, source, output, app + "-checkout")
    manifest = json.loads((source / "lastdb-app.json").read_text())
    for phase in ("prepare", "probe"):
        for index, step in enumerate(manifest["install"][phase]):
            command(step["argv"], environment, source, output, f"{app}-{phase}-{index}",
                    timeout=min(step.get("timeout_s", 300), 600), accept_exit=tuple(step.get("accept_exit", [0])))
    return source, False


def install_candidate_launcher(node):
    """Give the isolated HOME the exact verified candidate CLI used by this proof."""
    candidate = (node.binaries / "lastdb").resolve(strict=True)
    if not candidate.is_file() or not os.access(candidate, os.X_OK):
        raise ValueError("The packaged candidate launcher is not an executable file")
    launcher = Path(node.environment["HOME"]) / ".local/bin/lastdb"
    launcher.parent.mkdir(parents=True, exist_ok=True)
    if launcher.exists() or launcher.is_symlink():
        raise ValueError("The isolated HOME already has a LastDB launcher")
    launcher.symlink_to(candidate)


def prove_apps(node, plan, output, declare=True):
    install_candidate_launcher(node)
    observed = node.call("/api/version")
    local_bin = node.root / "os-home/.local/bin"
    local_bin.mkdir(parents=True, mode=0o700, exist_ok=True)
    launcher = local_bin / "lastdb"
    if not launcher.exists() and not launcher.is_symlink():
        launcher.symlink_to(node.binaries / "lastdb")
    environment = {**os.environ, **node.environment,
                   "PATH": os.pathsep.join((str(node.binaries), str(local_bin), os.environ["PATH"])),
                   "LASTDB_APPS_ROOT": str(node.root / "managed-apps"),
                   "LASTSECRETS_SOCKET_PATH": str(node.socket), "LASTDB_SOCKET_PATH": str(node.socket)}
    for name in ("GH_TOKEN", "GITHUB_TOKEN", "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
                 "ACTIONS_RUNTIME_TOKEN", "LASTDB_APP"):
        environment.pop(name, None)
    results = {}
    for app in APPS:
        source, installed = source_for(node, plan, app, output, environment, node.binaries / "lastdb")
        manifest = json.loads((source / "lastdb-app.json").read_text())
        if manifest["app_id"] != app:
            raise ValueError("App source identity differs")
        link = next(item for item in manifest["install"]["links"] if item["command"] == app)
        # An access manifest no longer declares schemas in init. Place them on
        # the owner socket and run the program itself. The installed command
        # link would start the launcher, which sets the app socket and the app id.
        restricted = isinstance(manifest.get("access"), dict)
        if restricted:
            place_manifest_schemas(node, manifest)
        executable = (
            source / link["source"] if restricted or not installed
            else Path(environment["HOME"]) / ".local/bin" / app)
        run = lambda args, name, body=None, retain_output=True: command(
            [str(executable), *args], environment, source, output, app + "-" + name, body, retain_output=retain_output)
        if app == "brain":
            run(["init"], "init")
            value = "CI stable smoke record"
            run(["put", "ci-release-smoke", "--type", "concept"], "put", value)
            if value not in run(["get", "ci-release-smoke", "--type", "concept"], "get"):
                raise RuntimeError("Brain did not return the acknowledged record")
        else:
            run(["init"], "init")
            value = "generated-nonsecret-ci-value"
            run(["put", "ci-release-smoke", "--label", "CI smoke test", "--provider", "ci",
                 "--purpose", "release", "--env", "dev", "--value-stdin"], "put", value)
            if run(["get", "ci-release-smoke"], "get", retain_output=False).strip() != value:
                raise RuntimeError("LastSecrets did not return the acknowledged value")
        if not declare:
            results[app] = {"sha": plan["apps"][app], "installed_from_registry": installed, "complete": True}
            continue
        statement = output / (app + ".declaration.json")
        command([str(node.binaries / "lastdb"), "--data-dir", str(node.home), "app", "publish",
                 "--manifest", str(source / "lastdb-app.json"), "--channel", "stable",
                 "--prepare", str(statement)], environment, source, output, app + "-declaration")
        declaration = json.loads(statement.read_text())
        if declaration["sha"] != plan["apps"][app]:
            raise ValueError("The validated app commit differs from the plan")
        results[app] = {"sha": declaration["sha"], "api_version": declaration["api_version"],
                        "outbox_format_version": observed["current_outbox_format_version"],
                        "installed_from_registry": installed, "declaration": declaration, "complete": True}
    write_json(output / "apps.json", results)
    return results


def prove_compatibility(plan_path, bundles, output):
    from nightly_package import digest, document, validate_bundle
    from nightly_probe import OwnedNode, operations, unpack
    plan = load(plan_path)
    output.mkdir(parents=True)
    target = TARGET
    validate_bundle(bundles, target, plan)
    bundle = bundles / f"lastdb-{target}.tar.gz"
    manifest = document(bundles / f"lastdb-{target}.manifest.json")
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), output, plan["version"])
    try:
        unpack(bundle, manifest, node.binaries, plan["version"], plan["source"])
        observed = operations(node)
        apps = prove_apps(node, plan, output)
    finally:
        node.close()
    installed = {}
    for api_version, sources in plan.get("installed_apps", {}).items():
        older = output / f"api-{api_version}"
        older.mkdir()
        node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), older, plan["version"])
        try:
            unpack(bundle, manifest, node.binaries, plan["version"], plan["source"])
            operations(node)
            installed[api_version] = prove_apps(node, {**plan, "apps": sources}, older, declare=False)
        except Exception as error:
            raise RuntimeError(
                f"The apps in the signed stable list for app API {api_version} do not work against this "
                f"build ({error}). Keep the app API compatible, or raise "
                "MIN_SUPPORTED_APP_API_VERSION in lastdb_node/src/version.rs above "
                f"{api_version} and run python3 scripts/lints/api_surface.py --write.") from error
        finally:
            node.close()
    write_json(output / "installed-app-compatibility.json", {
        "schema": "lastdb.installed.app.compatibility.v1", "source": plan["source"],
        "run_url": plan["run_url"], "api_version": observed["api_version"],
        "min_supported_api_version": observed.get("min_supported_api_version"),
        "lists": installed, "complete": True})
    write_json(output / "app-compatibility.json", {
        "schema": "lastdb.app.compatibility.proof.v1", "source": plan["source"],
        "run_url": plan["run_url"], "lastdb_source": plan["source"], "lastdb_build": plan["version"],
        "api_version": observed["api_version"], "outbox_format_version": observed["current_outbox_format_version"],
        "bundle_sha256": digest(bundle), "apps": apps, "complete": True,
        "daemon_stopped": True, "home_removed": True})


def verify_signature(directory, signing):
    """The pair carries its manifest's signature; developer-id must also pass Gatekeeper as notarized."""
    notarized = False
    for name in ("lastdb", "lastdbd"):
        path = str(directory / name)
        subprocess.run(["codesign", "--verify", "--strict", "--verbose=2", path],
                       check=True, capture_output=True, text=True, timeout=60)
        if signing != "developer-id":
            continue
        details = subprocess.run(["codesign", "--display", "--verbose=4", path],
                                 capture_output=True, text=True, timeout=60).stderr
        if "Authority=Developer ID Application" not in details or "runtime" not in details:
            raise RuntimeError(f"{name} lacks the Developer ID signature or the hardened runtime")
        # Gatekeeper reads the ticket of a bare executable online; retry a transient lookup briefly.
        for attempt in range(3):
            check = subprocess.run(["spctl", "--assess", "--type", "open", "--context",
                                    "context:primary-signature", "-vv", path],
                                   capture_output=True, text=True, timeout=120)
            if check.returncode == 0 and "Notarized Developer ID" in check.stdout + check.stderr:
                break
            time.sleep(5)
        else:
            raise RuntimeError(f"Gatekeeper does not accept {name} as a notarized Developer ID program")
        notarized = True
    return {"signing": signing, "codesign_verified": True, "notarized": notarized}


def smoke_release(plan_path, bundles, output):
    """Run the shipped Mac bundle once and fail fast. It replaces the one-hour window (Tom, 2026-11-29)."""
    from harness import HOME_FORMAT
    from nightly_package import digest, document, validate_bundle
    from nightly_probe import OwnedNode, operations, unpack
    plan = load(plan_path)
    output.mkdir(parents=True)
    started, beginning = datetime.now(timezone.utc), time.monotonic()
    validate_bundle(bundles, TARGET, plan)
    bundle = bundles / f"lastdb-{TARGET}.tar.gz"
    manifest = document(bundles / f"lastdb-{TARGET}.manifest.json")
    if plan["publish"] and manifest.get("signing") != "developer-id":
        raise ValueError("A published release requires the Developer ID signed and notarized bundle")
    node = OwnedNode(Path(tempfile.mkdtemp(prefix="ldb-rel-", dir="/tmp")), output, plan["version"])
    try:
        unpack(bundle, manifest, node.binaries, plan["version"], plan["source"])
        signature = verify_signature(node.binaries, manifest["signing"])
        # Start to one ok health check, 8 records written and read by key and by range, an
        # update, a clean stop and start, a crash stop and start, and reads after each.
        version = operations(node)
        apps = prove_apps(node, plan, output)
        node.stop()
    finally:
        node.close()
    duration = time.monotonic() - beginning
    checks = ("bundle", "signature", "health", "keyed_read", "range_read", "update",
              "clean_restart", "crash_recovery", "apps", "clean_stop")
    write_json(output / "smoke.json", {
        "schema": "lastdb.stable.smoke.v1", "source": plan["source"], "version": plan["version"],
        "target": TARGET, "bundle_sha256": digest(bundle), **signature,
        "api_version": version["api_version"], "home_format": HOME_FORMAT,
        "outbox_format_version": version["current_outbox_format_version"],
        "started_at": started.isoformat(), "ended_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(duration, 1), "apps": apps,
        "checks": {name: True for name in checks}, "passed": True,
        "daemon_stopped": True, "home_removed": True, "run_url": plan["run_url"]})
    line = (f"Stable smoke test passed in {duration:.1f} seconds on {TARGET} "
            f"({signature['signing']}, notarized: {signature['notarized']}).")
    print(line, flush=True)
    with open(os.environ.get("GITHUB_STEP_SUMMARY", os.devnull), "a") as stream:
        stream.write(line + "\n")


NODE_ASSET = f"lastdb-{TARGET}"
# v0.23.65 starts the stable API 52 series. v0.23.64 reports API 51.
FLOOR_API = 52
FLOOR_NODE = "0.23.65"
FLOOR_SOURCE = "cb0e315d20fd1238a2bcba8442f7d9a1db195405"
FLOOR_URL = f"https://github.com/EdgeVector/homebrew-lastdb/releases/download/v{FLOOR_NODE}"
FLOOR_SHA = "5f1783c8cf6b1451de578b97d96862f312ba1a43293ad22f81625db3d02090a6"
FLOOR_MANIFEST_SHA = "434f5dfc0eaf655f18734c9de0fdd4478f60c0be43ea03f8c82760edbeda0ab3"
PREVIOUS_SDK = "0.25.0"
PREVIOUS_TS = f"https://github.com/EdgeVector/lastdb/releases/download/sdk-v{PREVIOUS_SDK}"
PREVIOUS_TS_SHA = "24145801f499f4741d8d3e19dea2ac702a7559b2506ab1bdc6432e90a44ef7f9"
PREVIOUS_RUST = "507535325149042811bc95f76f87f83068523745"


def prove_sdk_compatibility(plan_path, bundles, output):
    from nightly_package import digest, document, validate_bundle
    from nightly_probe import download_sdk_input, package_sdks, prepare_consumer, prove_sdk_consumer

    plan = load(plan_path)
    validate_bundle(bundles, TARGET, plan)
    output.mkdir()
    work = output.resolve()
    contract = (Path(__file__).resolve().parents[2] / "lastdb_node/src/version.rs").read_text()
    if f"pub const MIN_SUPPORTED_API_VERSION: u32 = {FLOOR_API};" not in contract.splitlines():
        raise ValueError("Update the pinned oldest stable node when the socket API floor changes")
    floor_bundle = work / f"{NODE_ASSET}.tar.gz"
    floor_manifest = work / f"{NODE_ASSET}.manifest.json"
    download_sdk_input(f"{FLOOR_URL}/{floor_bundle.name}", floor_bundle, FLOOR_SHA)
    download_sdk_input(f"{FLOOR_URL}/{floor_manifest.name}", floor_manifest, FLOOR_MANIFEST_SHA)
    old_tarball = work / f"lastdb-app-sdk-{PREVIOUS_SDK}.tgz"
    download_sdk_input(f"{PREVIOUS_TS}/{old_tarball.name}", old_tarball, PREVIOUS_TS_SHA)

    version, tarball, crate, crate_sha = package_sdks(work)
    current = work / "current"
    prepare_consumer(current, tarball, "{ path = " + json.dumps(str(crate)) + " }")
    prove_sdk_consumer(current, floor_bundle, document(floor_manifest), FLOOR_NODE, FLOOR_SOURCE, FLOOR_API)

    previous = work / "previous"
    prepare_consumer(previous, old_tarball, '{ git = "https://github.com/EdgeVector/lastdb.git", '
                     f'rev = "{PREVIOUS_RUST}", version = "={PREVIOUS_SDK}" }}')
    candidate = bundles / f"{NODE_ASSET}.tar.gz"
    api = prove_sdk_consumer(previous, candidate, document(bundles / f"{NODE_ASSET}.manifest.json"),
                             plan["version"], plan["source"])

    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write(
            "## Packaged SDK compatibility\n\n"
            f"- SDK {version} npm tarball `{digest(tarball)}` and crate `{crate_sha}` passed "
            f"against [stable node {FLOOR_NODE}]({FLOOR_URL}/{floor_bundle.name}) "
            f"(socket API {FLOOR_API}, SHA-256 `{FLOOR_SHA}`).\n"
            f"- SDK {PREVIOUS_SDK} [TypeScript tarball]({PREVIOUS_TS}/{old_tarball.name}) "
            f"(SHA-256 `{PREVIOUS_TS_SHA}`) and "
            f"[Rust Git dependency](https://github.com/EdgeVector/lastdb/tree/{PREVIOUS_RUST}/lastdb_app_client) "
            f"passed against candidate {plan['version']} (socket API {api}, source `{plan['source']}`, "
            f"bundle SHA-256 `{digest(candidate)}`).\n"
            "- Each consumer checked the owner socket version, then created a synthetic record and "
            "read back its exact key, value, and committed revision using a registered app grant "
            "over the app socket.\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("plan").add_argument("--plan", type=Path, required=True)
    gates_cmd = sub.add_parser("gates")
    gates_cmd.add_argument("--plan", type=Path, required=True)
    gates_cmd.add_argument("--wait-seconds", type=int, default=RELEASE_GATE_WAIT_SECONDS)
    for name in ("compatibility", "sdk-compatibility", "smoke"):
        bundle_cmd = sub.add_parser(name)
        bundle_cmd.add_argument("--plan", type=Path, required=True)
        bundle_cmd.add_argument("--bundles", type=Path, required=True)
        bundle_cmd.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "plan":
        print(json.dumps(make(args.plan), sort_keys=True))
    elif args.command == "gates":
        print(json.dumps(wait_gates(load(args.plan), args.wait_seconds), sort_keys=True))
    elif args.command == "compatibility":
        prove_compatibility(args.plan, args.bundles, args.output)
    elif args.command == "sdk-compatibility":
        prove_sdk_compatibility(args.plan, args.bundles, args.output)
    else:
        smoke_release(args.plan, args.bundles, args.output)


if __name__ == "__main__":
    main()
