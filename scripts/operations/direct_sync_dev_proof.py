#!/usr/bin/env python3
"""End-to-end Direct Sync proof using real daemons and synthetic identities.

It runs on the live DEV service, or with --reference-relay on a relay of this machine.

Binaries must be built with `--features direct-r2-dev`. Each journey and its
transport verification are recorded in summary.json.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]

from direct_sync_dev_journeys import (  # noqa: E402
    Proof, SNAPSHOT, counts, failure_report, matched, prove_fresh_restore, prove_multi_db_owned,
    prove_prefix_rotation_and_revocation, prove_shared_member, start_fresh, verified,
)
from direct_sync_dev_nodes import SCHEMA, converge, error_code, wait  # noqa: E402
import v1_records as v1  # noqa: E402
from record_runs import require  # noqa: E402

FILE_PUT = "/relay/v5/attachment/put"
FILE_GET = "/relay/v5/attachment/get"
ENVIRONMENTS = _OPS.parents[1] / "lastdb_node" / "environments.json"


def require_read_only(reader):
    reader.require_unenrolled()
    require(not reader.transfers("PUT"), "public reader attempted a Direct Sync upload")
    writes = [row for row in reader.relay()
              if row.get("route") in ("/relay/v5/log/put", "/relay/v5/log/append", FILE_PUT)]
    require(not writes, "public reader sent a relay write request")


def prove_public_any_read(proof):
    owner = proof.owner
    database, private = proof.databases
    locator = proof.locator
    reader, _ = start_fresh(proof, "reader")
    require(reader.key not in (owner.key, proof.member.key), "public reader is not a fresh identity")
    proof.grant(database, "any", "read")
    wait("public grant publication", lambda: owner.drained(database), (owner,))
    proof.join(reader, database)
    converge((reader,), database, proof.expected[database], (owner,))
    snapshots = matched(reader.reads(locator, database, SNAPSHOT), owner.uploads(locator, database))
    require(bool(snapshots), "public reader did not read the owner's snapshot from R2")

    reader_start = len(reader.transfers())
    owner_start = len(owner.transfers())
    proof.write(owner, database, "public-update", "published-after-public-join")
    converge((reader,), database, proof.expected[database], (owner,))
    bundles = wait(
        "public reader to read the new owner bundle",
        lambda: matched(reader.reads(locator, database, ("bundle",), reader_start),
                        owner.uploads(locator, database, ("bundle",), owner_start)),
        (owner, reader))

    status, reply = reader.send_note(database, "reader-write", "forbidden")
    require(status == 403, f"public reader write returned HTTP {status} ({error_code(reply)})")
    require(owner.row("reader-write", database) is None
            and reader.row("reader-write", database) is None,
            "refused public reader write created a record")
    require(private not in reader.databases(), "public reader received the private database")
    require(not reader.reads(locator, private), "public reader read the private database")
    require_read_only(reader)
    reader.require_direct_marker()
    return verified(
        {"owner_locator_share": (reader.name, database) in proof.verified_joins,
         "auto_enabled_direct_home": bool(reader.require_direct_marker()),
         "write_refused": status == 403},
        direct_r2_read_verified=bool(snapshots and bundles),
        unenrolled_reader=not any((reader.node.home / name).exists() for name in (
            "cloud-credentials.json", ".native_backup_credentials.pending",
            ".native_backup_registration.json")),
        reads=counts(reader.reads(locator, database)), database=database)


def read_attachment(node, database):
    folder = node.node.root / "read-files"
    folder.mkdir(mode=0o700, exist_ok=True)
    item = v1.point(SCHEMA, {"hash": "attachment"}, database=database, file=True)
    item["file_dir"] = str(folder)
    rows = v1.read_items(node.node, [item], strict=False)[0].get("records")
    path = (rows[0].get("file") or {}).get("path") if rows else None
    if not path:
        return None
    exported = Path(path).resolve()
    require(exported.is_relative_to(folder.resolve()),
            f"{node.name}: attachment was not exported into its private directory")
    return exported.read_bytes()


def prove_attachment(proof):
    owner = proof.owner
    database = proof.databases[0]
    locator = proof.locator
    readers = (proof.restored, proof.member, proof.reader)
    content = b"synthetic Direct Sync attachment\n" + bytes(range(64))
    source = owner.node.root / "attachment.bin"
    source.write_bytes(content)
    before_put = owner.relay_count(FILE_PUT)
    before_get = {node.name: node.relay_count(FILE_GET) for node in readers}
    owner_start = len(owner.transfers())
    starts = {node.name: len(node.transfers()) for node in readers}
    try:
        item = v1.create_item(SCHEMA, {"hash": "attachment"}, {"id": "attachment", "note": "file"},
                              database=database,
                              file={"path": str(source), "media_type": "application/octet-stream"})
        reply = owner.node.call("/app/write", v1.contract.write_request([item]))[0]
        require(reply.get("status") == "applied", "owner attachment write was not applied")
        wait("owner attachment upload",
             lambda: owner.drained(database) and owner.relay_count(FILE_PUT) > before_put
             and owner.uploads(locator, database, ("bundle",), owner_start), (owner,))
    finally:
        source.unlink(missing_ok=True)

    results = {}
    for node in readers:
        def received(node=node):
            data = read_attachment(node, database)
            if data is None:
                return False
            require(data == content, f"{node.name}: attachment content differs")
            return True

        wait(f"{node.name} to read the attachment", received, (owner, node))
        downloads = node.relay_count(FILE_GET) - before_get[node.name]
        require(downloads > 0, f"{node.name}: attachment was read without the B2 attachment route")
        direct = matched(node.reads(locator, database, ("bundle",), starts[node.name]),
                         owner.uploads(locator, database, ("bundle",), owner_start))
        require(bool(direct), f"{node.name}: attachment record was not read from Direct Sync")
        results[node.name] = {"attachment_downloads": downloads, "direct_bundle_reads": len(direct)}
    require_read_only(proof.reader)
    return verified(
        {"owner_attachment_upload": owner.relay_count(FILE_PUT) > before_put,
         "all_readers_received_attachment": len(results) == len(readers)},
        direct_r2_read_verified=all(r["direct_bundle_reads"] > 0 for r in results.values()),
        attachment_bytes=len(content), attachment_sha256=hashlib.sha256(content).hexdigest(),
        readers=results)


JOURNEYS = (
    ("multi_db_owned", prove_multi_db_owned),
    ("fresh_device_restore", prove_fresh_restore),
    ("shared_member", prove_shared_member),
    ("public_any_read", prove_public_any_read),
    ("attachment", prove_attachment),
    ("prefix_rotation_and_revocation", prove_prefix_rotation_and_revocation),
)


def dev_configuration():
    """Read the same runtime DEV configuration sources as the daemon."""
    raw = os.environ.get("LASTDB_DEV_ENVIRONMENTS_JSON")
    if raw is None:
        explicit = os.environ.get("LASTDB_DEV_ENVIRONMENTS_FILE")
        if explicit is not None:
            path = Path(explicit).expanduser() if explicit else None
        else:
            base = os.environ.get("XDG_CONFIG_HOME")
            path = (Path(base) if base else Path.home() / ".config") / "lastdb" / "dev-environments.json"
        raw = path.read_text() if path is not None and path.is_file() else ""
    runtime = {}
    if raw.strip():
        try:
            value = json.loads(raw)
        except ValueError:
            raise RuntimeError("DEV configuration is not valid JSON") from None
        require(isinstance(value, dict), "DEV configuration is not an object")
        runtime = value.get("environments", {}).get("dev") if "environments" in value else value
        runtime = runtime or {}
        require(isinstance(runtime, dict), "DEV configuration is not an object")
    compiled = json.loads(ENVIRONMENTS.read_text())["environments"]
    defaults = compiled.get("dev") or {}
    return {**defaults, **{k: v for k, v in runtime.items() if v}}, compiled


def https_origin(value, label):
    require(isinstance(value, str) and bool(value), f"{label} is not configured")
    parsed = urlsplit(value)
    require(parsed.scheme == "https" and bool(parsed.hostname) and not parsed.username
            and not parsed.password and not parsed.query and not parsed.fragment,
            f"{label} must be an HTTPS URL without credentials, query, or fragment")
    return value.rstrip("/")


def start_relay(args):
    """Start the local relay, which is the admission address and the read origin at once."""
    root = args.output / "relay"
    root.mkdir(mode=0o700)
    address = root / "address"
    with address.open("w") as out, (root / "relay.log").open("w") as log:
        process = subprocess.Popen(
            [str(args.reference_relay.resolve()), "--listen", "127.0.0.1:0", "--data-dir", str(root / "data")],
            stdin=subprocess.DEVNULL, stdout=out, stderr=log)
    deadline = time.monotonic() + 30
    while not address.read_text().endswith("\n"):
        require(process.poll() is None and time.monotonic() < deadline, "the local relay did not start")
        time.sleep(0.05)
    args.relay_url = args.read_origin = "http://" + address.read_text().split()[0]
    return process


def configure(args):
    for name in ("daemon", "cli"):
        value = getattr(args, name)
        found = shutil.which(value) if os.sep not in value else value
        path = Path(found or value).resolve()
        require(path.is_file() and os.access(path, os.X_OK), f"--{name} is not an executable file")
        setattr(args, name, str(path))
    if args.reference_relay is not None:
        require(args.relay_url is None and args.read_origin is None,
                "--reference-relay takes no --relay-url or --read-origin")
        return start_relay(args)
    dev, compiled = dev_configuration()
    args.relay_url = https_origin(args.relay_url, "--relay-url")
    configured = https_origin(dev.get("cloud_api"), "configured DEV cloud API")
    require(args.relay_url == configured, "--relay-url differs from the configured DEV cloud API")
    expected_read = dev.get("direct_r2_read_origin")
    selected = args.read_origin if args.read_origin is not None else expected_read
    args.read_origin = https_origin(selected, "--read-origin")
    require(urlsplit(args.read_origin).path in ("", "/"), "--read-origin must not have a path")
    # An explicit --read-origin overrides the DEV default for every generated node.
    production = compiled.get("prod") or {}
    prod_hosts = {urlsplit(v).hostname for v in production.values()
                  if isinstance(v, str) and v.startswith("https://")}
    require(urlsplit(args.relay_url).hostname not in prod_hosts
            and urlsplit(args.read_origin).hostname not in prod_hosts,
            "the proof cannot use a production endpoint")
    require(urlsplit(args.read_origin).hostname != urlsplit(args.relay_url).hostname,
            "the R2 read origin must be separate from the relay")
    return None


def redact(text, proof):
    text = str(text)
    secrets = set()
    if proof is not None:
        for node in proof.nodes:
            try:
                node.remember_secrets()
            except OSError:
                pass
            secrets.update(node.secrets)
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            text = text.replace(secret, "[redacted]")
    text = re.sub(r"lastdb-read-v\d+\.[A-Za-z0-9_-]+", "[redacted share link]", text)
    text = re.sub(r"https?://[^\s\"'<>]+", "[redacted URL]", text)
    return text


def daemon_snapshot(node, proof):
    """Capture the daemon's exit status and redacted logs before cleanup."""
    process = node.node.process
    row = {"returncode": process.poll() if process is not None else None}
    path = node.out / "node.log"
    try:
        text = path.read_text(errors="replace") if path.is_file() else ""
        row["log_tail"] = [line[:300] for line in redact(text, proof).splitlines()[-24:]]
    except Exception as error:  # noqa: BLE001 still report what we can
        row["log_tail"] = [f"log unreadable ({type(error).__name__})"]
    try:
        row["failures"] = [redact(line, proof)[:300] for line in node.failures()]
    except Exception as error:  # noqa: BLE001 still report what we can
        row["failures"] = [f"unreadable ({type(error).__name__})"]
    try:
        row["transfers"] = {method: counts(node.transfers(method)) for method in ("PUT", "GET")}
    except Exception as error:  # noqa: BLE001 still report what we can
        row["transfers"] = f"unreadable ({type(error).__name__})"
    return row


def cleanup(proof, failed):
    errors, removed, daemons = [], {}, {}
    for node in reversed(proof.nodes):
        try:
            node.remember_secrets()
        except Exception as error:  # noqa: BLE001 continue removing every owned home
            errors.append(f"{node.name}: secret collection failed ({type(error).__name__})")
        try:
            if failed:
                daemons[node.name] = daemon_snapshot(node, proof)
        except Exception as error:  # noqa: BLE001 the node must still close
            daemons[node.name] = {"returncode": None, "failures": [f"unreadable ({type(error).__name__})"],
                                  "log_tail": []}
        try:
            node.close()
        except Exception as error:  # noqa: BLE001 continue removing every owned home
            errors.append(f"{node.name}: {redact(error, proof)}")
        removed[node.name] = not node.node.root.exists() and not node.out.exists()
    return {
        "local_cleanup_passed": not errors and all(removed.values()),
        "removed_nodes": removed,
        "errors": errors,
        **({"daemons": daemons} if failed else {}),
        "remote_data": {
            "deleted": False,
            "reason": "Direct Sync homes do not support cloud deletion through the LastDB CLI; "
                      "encrypted synthetic objects remain under DEV service retention.",
        },
    }


def run(proof, journeys):
    for name, journey in JOURNEYS:
        started = time.monotonic()
        journeys[name]["status"] = "running"
        try:
            result = journey(proof)
            require(result.get("passed") is True, f"{name} did not pass")
            checks = result["checks"]
            if name == "multi_db_owned":
                result.update(auto_enabled=checks["auto_enabled_before_enrollment"],
                              database_count=len(result["databases"]))
            elif name == "shared_member":
                result.update(member_published=checks["proposal_published"],
                              owner_locator_share=checks["owner_locator_share"])
            elif name == "public_any_read":
                result.update(owner_locator_share=checks["owner_locator_share"])
            journeys[name] = {**result, "status": "passed"}
        except BaseException as error:
            journeys[name] = {"passed": False, "status": "failed",
                              "direct_r2_read_verified": False,
                              "error": redact(error, proof)[:2000] or type(error).__name__,
                              **failure_report(error)}
            raise
        finally:
            journeys[name]["duration_seconds"] = round(time.monotonic() - started, 3)
        print(f"{name}: passed", flush=True)


def interrupted(signum, _frame):
    raise KeyboardInterrupt(f"interrupted by signal {signum}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--reference-relay", type=Path, help="run on this relay program instead of live DEV")
    parser.add_argument("--relay-url",
                        help="configured DEV admission and attachment origin")
    parser.add_argument("--read-origin", help="DEV R2 read origin used by every generated node")
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--version-marker", help="expected /api/version marker of a published binary")
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    journeys = {name: {"passed": False, "status": "not_run", "direct_r2_read_verified": False}
                for name, _ in JOURNEYS}
    proof, relay, failure, cleaned, details = None, None, None, None, {}
    previous = signal.signal(signal.SIGTERM, interrupted)
    try:
        relay = configure(args)
        proof = Proof(args)
        run(proof, journeys)
    except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001 record failure and clean up
        failure = redact(error, proof)[:2000] or type(error).__name__
        details = failure_report(error)
    finally:
        if proof is not None:
            cleaned = cleanup(proof, failure is not None)
        if relay is not None:
            relay.terminate()
            relay.wait(timeout=30)
            if failure is None:
                shutil.rmtree(args.output / "relay")
        signal.signal(signal.SIGTERM, previous)

    passed = (failure is None and cleaned is not None and cleaned["local_cleanup_passed"]
              and all(row["passed"] for row in journeys.values()))
    result = {
        "source_revision": args.revision,
        "passed": passed,
        "relay": "local relay" if args.reference_relay else "configured DEV relay",
        "read_origin": "local relay" if args.reference_relay else "configured DEV R2 read origin",
        "direct_r2_read_verified": all(row["direct_r2_read_verified"] for row in journeys.values()),
        "journeys": journeys,
        "cleanup": cleaned,
    }
    if failure is not None:
        result["failure"] = failure
    result.update(details)
    encoded = json.dumps(result, indent=2) + "\n"
    leaked = proof is not None and any(
        secret and secret in encoded for node in proof.nodes for secret in node.secrets)
    withheld = leaked or re.search(r"lastdb-read-v\d+\.|X-Amz-(?:Signature|Credential)=", encoded, re.I)
    if withheld:
        passed = False
        encoded = json.dumps({"source_revision": args.revision, "passed": False,
                              "failure": "summary withheld because it contained sensitive data"},
                             indent=2) + "\n"
    summary = args.output / "summary.json"
    fd = os.open(summary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(encoded)
    if not passed:
        if withheld:
            print("Direct Sync DEV proof failed: summary withheld because it contained sensitive data",
                  file=sys.stderr)
        else:
            print(f"Direct Sync DEV proof failed: {failure or 'cleanup or verification failed'}",
                  file=sys.stderr)
            if details:
                print(f"failure location: {details['failure_location']}", file=sys.stderr)
                print("failure stack: " + " <- ".join(reversed(details["failure_stack"])), file=sys.stderr)
        print(encoded, file=sys.stderr, end="")
        raise SystemExit(1)
    print("Direct Sync DEV proof passed", flush=True)


if __name__ == "__main__":
    main()
