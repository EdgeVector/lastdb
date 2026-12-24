#!/usr/bin/env python3
"""Exercise the built Schema Advisor CLI with the bundled examples and a signed local catalogue.

`app recommend` reads a signed recommendation document from the same catalogue and one
install receipt that this proof writes."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from dev_session_quickstart import APP, ORIGIN, commit, encode, sign_entry, write_catalog, write_signed_document
from dev_session_security import sign_tarball_meta
from upgrade_proof_sample_app import sample_manifest
from v1_records import contract

CHANNELS = {"stable": 17, "next": 23}
VERSION = "0.1.0"
SCHEMA = f"{APP}/Note"
# An installed app that the catalogue does not list, and what the registry says goes with it.
INSTALLED = "advisor-installed"
RELATED = {"score": 100, "reason": f"Hand-picked to go with {INSTALLED}."}
PROFILE = {"display_name": "Advisor Sample", "category": "productivity", "tags": ["notes", "sample"]}


def run(bin_path: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    cmd = [str(bin_path), *args]
    result = subprocess.run(cmd, text=True, capture_output=True, timeout=120, stdin=subprocess.DEVNULL)
    warnings = ("registry catalog unavailable", "signed registry rank unavailable",
                "skipping catalog schemas", "raw.githubusercontent.com")
    if result.returncode or any(warning in result.stderr for warning in warnings):
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise SystemExit(f"advisor command failed or used fallback advice: {' '.join(cmd)}")
    return result


def write_rank(index, key, listing, score):
    """Take the portable schema digest from the same CLI that declares the sample."""
    now = datetime.now(timezone.utc)
    channel, api = listing["channel"], listing["api_version"]
    links = {"dependency": 0, "reader_writer": 0, "adoption": 1, "indexer": 0}
    doc = {
        "kind": contract.SIGNED_KINDS["RankDocumentDto"], "environment": "dev",
        "channel": channel, "api_version": api, "seq": 1,
        "generated_at": now.isoformat(timespec="seconds"),
        "expires_at": (now + timedelta(days=1)).isoformat(timespec="seconds"),
        "apps": [{"app_id": APP, "score": score, "links": links}],
        "schemas": [{"name": SCHEMA, "definition_hash": listing["access"]["read"][SCHEMA],
                     "apps": [APP], "score": score, "links": links}],
    }
    path = contract.SIGNED_OBJECTS["registrySignedRank"][1].format(channel=channel, api_version=api)
    write_signed_document(index / path, key, doc)


def write_recommend(index, key, listing):
    """Sign one row for the installed app and one for the listed app, which names it back."""
    now = datetime.now(timezone.utc)
    channel, api = listing["channel"], listing["api_version"]
    doc = {
        "kind": contract.SIGNED_KINDS["RecommendDocumentDto"], "environment": "dev",
        "channel": channel, "api_version": api, "seq": 1,
        "generated_at": now.isoformat(timespec="seconds"),
        "expires_at": (now + timedelta(days=1)).isoformat(timespec="seconds"),
        "apps": [{"app_id": INSTALLED, "related": [{"app_id": APP, **RELATED}]},
                 {"app_id": APP, "related": [{"app_id": INSTALLED, "score": 60,
                                              "reason": f"{INSTALLED} requires it."}]}],
    }
    path = contract.SIGNED_OBJECTS["registrySignedRecommend"][1].format(channel=channel, api_version=api)
    write_signed_document(index / path, key, doc)


def write_store(index, key, listing):
    """Sign the store document: one category and the profile of the listed app."""
    now = datetime.now(timezone.utc)
    channel, api = listing["channel"], listing["api_version"]
    doc = {
        "kind": contract.SIGNED_KINDS["StoreDocumentDto"], "environment": "dev",
        "channel": channel, "api_version": api, "seq": 1,
        "generated_at": now.isoformat(timespec="seconds"),
        "expires_at": (now + timedelta(days=1)).isoformat(timespec="seconds"),
        "categories": [{"id": PROFILE["category"], "name": "Productivity"}],
        "apps": [{"app_id": APP, **PROFILE,
                  "skills": [{"name": "use-sample", "description": "Use the sample."}]}],
    }
    path = contract.SIGNED_OBJECTS["registrySignedStore"][1].format(channel=channel, api_version=api)
    write_signed_document(index / path, key, doc)


def write_receipt(work: Path, entry) -> None:
    """Put one install receipt under HOME. `app recommend` reads only which apps have one."""
    listing = {name: entry[name] for name in (
        "channel", "app_version", "source", "sha", "api_version", "lastdb_build",
        "publisher_account", "publisher_key", "publisher_sig", "status", "published_at")}
    receipt = {"version": 1, "app_id": INSTALLED, "sha": entry["sha"], "app_version": entry["app_version"],
               "channel": entry["channel"], "index": "local", "trust": "local_checkout",
               "publisher": entry["publisher_key"], "consent_hash": "0" * 64, "inactive": False,
               "installed_at_ms": 0, "listing": {"app_id": INSTALLED, **listing}}
    target = work / ".local/share/lastdb-apps" / INSTALLED / "current" / "lastdb-app-install.json"
    target.parent.mkdir(parents=True)
    target.write_text(json.dumps(receipt))


def check_recommend(bin_path: Path, channel: str, installed: bool) -> None:
    flags = ["--env", "dev", "--channel", channel]
    found = json.loads(run(bin_path, ["app", "recommend", *flags, "--json"]).stdout)
    expected = {"channel": channel, "environment": "dev", "installed": [], "apps": []}
    if installed:
        expected["installed"] = [INSTALLED]
        row = found.get("apps", [{}])[0] if found.get("apps") else {}
        expected["apps"] = [{**row, "app_id": APP, "version": VERSION, "score": RELATED["score"],
                             "reasons": [{"installed_app": INSTALLED, **RELATED}]}]
    if found != expected:
        raise SystemExit(f"unexpected app recommend output on {channel}: {found!r}")
    table = run(bin_path, ["app", "recommend", *flags]).stdout
    wanted = (APP, RELATED["reason"]) if installed else ("No apps are installed",)
    if any(text not in table for text in wanted):
        raise SystemExit(f"unexpected app recommend table on {channel}: {table!r}")


def prepare_catalog(bin_path: Path, work: Path) -> tuple[str, Path]:
    index = work / "index"
    source = work / "source"
    launcher = source / "bin" / APP
    launcher.parent.mkdir(parents=True)
    launcher.write_text(f"#!/bin/sh\necho '{APP} {VERSION}'\n")
    launcher.chmod(0o755)
    manifest = sample_manifest(APP, VERSION, ORIGIN, "Note", "item_label")
    path = source / "lastdb-app.json"
    path.write_text(json.dumps(manifest))
    draft = work / "note.json"
    draft.write_text(json.dumps(manifest["schemas"][0]))
    sha = commit(source, "Declare the local advisor sample")
    archive = subprocess.check_output(["git", "archive", "--format=tar.gz", sha], cwd=source, timeout=60)
    target = index / "tarballs" / APP / f"{sha}.tar.gz"
    target.parent.mkdir(parents=True)
    target.write_bytes(archive)

    registry, publisher = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    os.environ.update(LASTDB_REGISTRY_INDEX=str(index), LASTDB_DEV_ENVIRONMENTS_JSON=json.dumps(
        {"registry_list_keys": [encode(registry.public_key().public_bytes_raw())]}))
    tarballs = sign_tarball_meta(publisher, sha, archive, APP)
    for channel, score in CHANNELS.items():
        preview = run(bin_path, ["app", "publish", "--manifest", str(path), "--env", "dev",
                                 "--channel", channel, "--dry-run", "--json"])
        report = json.loads(preview.stdout)
        listing = report["listing"]
        if (not report["ok"] or listing["sha"] != sha or listing["app_id"] != APP
                or listing["api_version"] != contract.APP_API_VERSION or listing["channel"] != channel
                or report["tarball"]["tarball_sha256"] != hashlib.sha256(archive).hexdigest()):
            raise SystemExit(f"sample preview differs from the committed source on {channel}")
        entry = sign_entry(listing, publisher)
        write_catalog(index, registry, listing["api_version"], 1, [entry], [entry],
                      tarballs=tarballs, channel=channel)
        write_rank(index, registry, listing, score)
        write_recommend(index, registry, listing)
        write_store(index, registry, listing)
        check_recommend(bin_path, channel, installed=False)
    write_receipt(work, entry)
    for channel in CHANNELS:
        check_recommend(bin_path, channel, installed=True)
    return sha, draft


def check_catalog(bin_path: Path, sha: str, draft: Path, channel: str, score: int):
    flags = ["--env", "dev", "--channel", channel, "--json"]
    browse = json.loads(run(bin_path, ["app", "search", *flags]).stdout)
    apps = browse.get("apps")
    if browse.get("channel") != channel or browse.get("environment") != "dev" or len(apps) != 1:
        raise SystemExit(f"unexpected app search output: {browse!r}")
    expected = {"app_id": APP, "version": VERSION, "score": score, "dependencies": {},
                "schemas_read": [SCHEMA], "schemas_write": [SCHEMA], **PROFILE}
    if not apps[0].get("publisher_account") or any(apps[0].get(k) != v for k, v in expected.items()):
        raise SystemExit(f"search did not return the ranked sample: {apps!r}")
    filtered = json.loads(run(bin_path, ["app", "search", APP, *flags]).stdout)
    if filtered.get("query") != APP or filtered.get("apps") != apps:
        raise SystemExit(f"app search query missed the sample: {filtered!r}")
    # The store tokens: every token must match, and free text also reads the display name.
    for query, wanted in (("tag:notes category:productivity", apps), ("tag:notes tag:absent", []),
                          ("category:finance", []), ("advisor sample", apps),
                          (f"publisher:{ORIGIN.split('/')[3]} reads:{SCHEMA}", apps)):
        found = json.loads(run(bin_path, ["app", "search", query, *flags]).stdout)
        if found.get("apps") != wanted:
            raise SystemExit(f"app search {query!r} returned {found!r}")

    reviewed = json.loads(run(bin_path, ["app", "review", str(draft), *flags]).stdout)
    for finding in reviewed["items"][0]["findings"]:
        evidence = finding["evidence"]
        schema = evidence.get("schema", {})
        if (finding["kind"] == "similar_schema" and evidence.get("rank_score") == score
                and schema.get("app_id") == APP and schema.get("schema_name") == SCHEMA
                and schema.get("channel") == channel and schema.get("sha") == sha
                and schema.get("app_api_version") == contract.APP_API_VERSION):
            return {"search_apps": len(apps), "verified_schema": SCHEMA, "rank_score": score}
    raise SystemExit(f"review did not cite the signed sample on {channel}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path("target/debug/lastdb"))
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    bin_path = args.bin.resolve(strict=True)
    issue = ROOT / "examples" / "schema-advisor" / "issue.json"
    summary = {"bin": str(bin_path), "catalog": "local signed DEV", "app_api": contract.APP_API_VERSION}
    with tempfile.TemporaryDirectory(prefix="ldb-advisor-") as folder:
        work = Path(folder).resolve()
        for key in list(os.environ):
            if key.startswith("LASTDB_"):
                del os.environ[key]
        os.environ.update(HOME=str(work), LASTDB_HOME=str(work / "home"), LASTDB_ENV="dev",
                          LASTDB_TELEMETRY="off", GIT_CONFIG_GLOBAL=str(work / "gitconfig"),
                          GIT_CONFIG_NOSYSTEM="1", GIT_TERMINAL_PROMPT="0")
        sha, draft = prepare_catalog(bin_path, work)
        for channel, score in CHANNELS.items():
            summary[channel] = check_catalog(bin_path, sha, draft, channel, score)

        review = run(bin_path, ["app", "review", str(issue), "--json", "--env", "dev", "--channel", "stable"])
        findings = json.loads(review.stdout)["items"]
        if not isinstance(findings, list) or not findings or not findings[0].get("findings"):
            raise SystemExit(f"review returned no findings: {review.stdout!r}")
        summary["review_findings"] = len(findings[0]["findings"])
        check_scaffold(bin_path, summary, work)
        check_layout_from_record_keys_and_catalog(bin_path, summary, work)

    text = json.dumps(summary, indent=2, sort_keys=True)
    print(text)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n")
    print("app advisor proof ok", flush=True)
    return 0


def check_scaffold(bin_path: Path, summary: dict[str, object], work: Path) -> None:
    new = run(bin_path, ["app", "new", "advisor-proof-app", "--dir", str(work / "app")])
    app_dir = work / "app"
    manifest = app_dir / "lastdb-app.json"
    package = app_dir / "package.json"
    starter = app_dir / "app.ts"
    launcher = app_dir / "bin" / "advisor-proof-app"
    gitignore = app_dir / ".gitignore"
    workflow = app_dir / ".github" / "workflows" / "ci-required.yml"
    for path in (manifest, package, starter, launcher, gitignore, workflow):
        if not path.is_file():
            raise SystemExit(f"scaffold missing {path}")
    if (app_dir / ".last-stack").exists():
        raise SystemExit("scaffold must not emit internal .last-stack directory")
    body = json.loads(manifest.read_text())
    app_doc = ROOT / "contracts" / "snapshots" / "lastdb-app-api.openapi.json"
    app_version = json.loads(app_doc.read_text())["x-lastdb-app-api-version"]
    if (body.get("app_id") != "advisor-proof-app" or body.get("app_api_version") != app_version
            or body.get("dependencies", {}) != {}):
        raise SystemExit(f"unexpected scaffold manifest: {body!r}")
    install = body.get("install") or {}
    if not (install.get("prepare") and install.get("links") and install.get("probe")):
        raise SystemExit(f"scaffold manifest missing complete install block: {install!r}")
    workflow_text = workflow.read_text()
    if "qualify:" not in workflow_text or "persist-credentials: false" not in workflow_text:
        raise SystemExit("scaffold workflow missing qualify job or persist-credentials: false")
    actions = re.findall(r"^\s*(?:-\s+)?uses:\s*(\S+)", workflow_text, re.M)
    if not actions or any(not re.fullmatch(r"(?:actions/checkout|oven-sh/setup-bun)@[0-9a-f]{40}", action)
                          for action in actions):
        raise SystemExit("scaffold workflow requires pinned public checkout and Bun actions")
    pkg = json.loads(package.read_text())
    # The scaffold pins a published SDK. The pin may be older than the SDK of this checkout;
    # `scripts/lints/sdk_interface.py` keeps it equal to the starter pin and not newer.
    starter_pin = re.search(
        r'^STARTER_SDK_VERSION = "([^"]+)"$', (ROOT / "scripts" / "dev" / "scaffold.py").read_text(), re.M
    )
    if starter_pin is None or pkg.get("dependencies", {}).get("@lastdb/app-sdk") != starter_pin.group(1):
        raise SystemExit(f"scaffold package.json SDK pin mismatch: {pkg!r} vs the starter pin")
    # The scaffold declares its schema with a `fields` map: each field names its type.
    note = body["schemas"][0]
    if not isinstance(note.get("fields"), dict) or not all(
            isinstance(field, dict) and "type" in field for field in note["fields"].values()):
        raise SystemExit(f"scaffold schema must map each field to its type: {note!r}")
    declared_types = {name: field["type"] for name, field in note["fields"].items()}
    if declared_types.get("note_id") != "string" or declared_types.get("note_text") != "string":
        raise SystemExit(f"scaffold schema lost its field types: {note!r}")
    summary["new_ok"] = True
    summary["new_stdout"] = new.stdout.strip()


def check_layout_from_record_keys_and_catalog(bin_path: Path, summary: dict[str, object], work: Path) -> None:
    manifest = work / "lastdb-app.json"
    manifest.write_text(
        json.dumps(
            {
                "app_id": "advisor-proof-app",
                "schemas": [
                    {
                        "name": "HashNote",
                        "purpose_statement": "Hash-keyed note; the layout follows its primary key.",
                        "record_keys": {"primary": {"kind": "hash"}},
                        "fields": {
                            "note_id": {"type": "string", "description": "Opaque note id."},
                            "note_body": {"type": "string"},
                        },
                    },
                    {
                        "name": "TimelineEvent",
                        "purpose_statement": "HashRange event; the layout follows its primary key.",
                        "record_keys": {
                            "primary": {"kind": "hash_range", "range_type": "date_time"},
                        },
                        "fields": {"stream_id": {"type": "string"}, "occurred_at": {"type": "date_time"}},
                    },
                ],
            }
        )
    )
    for channel in CHANNELS:
        rev = run(bin_path, ["app", "review", str(manifest), "--json", "--env", "dev", "--channel", channel])
        docs = json.loads(rev.stdout)["items"]
        if [d.get("schema") for d in docs] != ["HashNote", "TimelineEvent"]:
            raise SystemExit(f"unexpected review output for the layout from record_keys: {rev.stdout!r}")
    summary["layout_from_record_keys_ok"] = True


if __name__ == "__main__":
    raise SystemExit(main())
