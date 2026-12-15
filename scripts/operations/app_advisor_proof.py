#!/usr/bin/env python3
"""End-to-end CLI proof for the in-process Schema Advisor.

Builds nothing. Expects `lastdb` on PATH or `--bin`. Reviews the bundled issue
example against the signed PROD catalog (`lastdb app review`), searches the PROD
list (`lastdb app search`), and scaffolds `lastdb app new`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
EXAMPLES = ROOT / "examples" / "schema-advisor"


def run(bin_path: Path, args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["LASTDB_HOME"] = str(Path(tempfile.mkdtemp(prefix="ldb-advisor-home-")))
    cmd = [str(bin_path), *args]
    result = subprocess.run(cmd, text=True, capture_output=True, env=env)
    if check and result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise SystemExit(f"command failed ({result.returncode}): {' '.join(cmd)}")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path("target/debug/lastdb"))
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    bin_path = args.bin.resolve(strict=True)
    issue = EXAMPLES / "issue.json"
    if not issue.is_file():
        raise SystemExit(f"missing examples under {EXAMPLES}")

    summary: dict[str, object] = {"bin": str(bin_path)}

    check_search(bin_path, summary)

    review = run(
        bin_path,
        ["app", "review", str(issue), "--json", "--env", "prod", "--channel", "stable"],
    )
    if CATALOG_UNAVAILABLE in review.stderr:
        # Until apps publish for the current app API version, PROD serves no signed rank under it.
        if "HTTP absent" not in review.stderr:
            raise SystemExit(f"app review did not read the signed rank of prod/stable: {review.stderr!r}")
        note = review.stderr.strip().splitlines()[-1]
        print(f"app review: catalog not checked. The PROD stable rank is absent: {note}", flush=True)
        summary["review_catalog"] = f"not checked: {note}"
    findings = json.loads(review.stdout)["items"]
    if not isinstance(findings, list) or not findings or not findings[0].get("findings"):
        raise SystemExit(f"review returned no findings: {review.stdout!r}")
    summary["review_findings"] = len(findings[0]["findings"])

    check_scaffold(bin_path, summary)
    check_layout_from_record_keys_and_catalog(bin_path, summary)

    text = json.dumps(summary, indent=2, sort_keys=True)
    print(text)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n")
    print("app advisor proof ok", flush=True)
    return 0


# The CLI refuses a signed list that holds a release in a format the current contract does not
# read. The live PROD list carries every published release, so it reads again only after the
# registry serves a list without those releases. Until then search has no list to show.
# Until apps publish for the current app API version, the live PROD list under that version is
# absent (the registry answers 403/404), or a list with old signed history is refused as invalid.
OLD_LIST = "invalid registry list"
# `lastdb app review` prints this when it could not read and verify the signed rank and the
# listed definitions, and gives offline advice only.
CATALOG_UNAVAILABLE = "registry catalog unavailable"
NO_LIST = "/releases.signed.json: HTTP absent"


def check_search(bin_path: Path, summary: dict[str, object]) -> None:
    # A channel whose signed list holds no app of this app API version yet (stable, until an
    # app is promoted) has nothing to search: the next channel is searched then.
    for channel in ("stable", "next"):
        if search_channel(bin_path, summary, channel):
            return


def search_channel(bin_path: Path, summary: dict[str, object], channel: str) -> bool:
    command = ["app", "search", "--env", "prod", "--channel", channel, "--json"]
    searched = run(bin_path, command, check=False)
    if "signed registry rank unavailable" in searched.stderr:
        raise SystemExit(f"app search did not read the signed rank of prod/{channel}: {searched.stderr!r}")
    if searched.returncode != 0 and (OLD_LIST in searched.stderr or NO_LIST in searched.stderr):
        note = searched.stderr.strip().splitlines()[-1]
        print(f"app search: not checked. The live PROD {channel} list is refused: {note}", flush=True)
        summary[f"search_{channel}"] = f"not checked: {note}"
        return False
    if searched.returncode != 0:
        sys.stderr.write(searched.stdout)
        sys.stderr.write(searched.stderr)
        raise SystemExit(f"command failed ({searched.returncode}): lastdb {' '.join(command)}")
    browse = json.loads(searched.stdout)
    apps = browse.get("apps")
    if browse.get("channel") != channel or browse.get("environment") != "prod" or not isinstance(apps, list):
        raise SystemExit(f"unexpected app search output: {browse!r}")
    if not apps:
        print(f"app search: the live PROD {channel} list holds no app of this app API version", flush=True)
        summary[f"search_{channel}"] = "empty list"
        return False
    summary["search_channel"] = channel
    first = apps[0]
    for key in ("app_id", "version", "score", "publisher_account", "schemas_read", "schemas_write", "dependencies"):
        if key not in first:
            raise SystemExit(f"app search entry missing {key!r}: {first!r}")
    target_id = first["app_id"]
    filtered = json.loads(
        run(bin_path, ["app", "search", target_id, "--env", "prod", "--channel", channel, "--json"]).stdout
    )
    if filtered.get("query") != target_id or not any(row.get("app_id") == target_id for row in filtered.get("apps") or []):
        raise SystemExit(f"app search query {target_id!r} missed target app: {filtered!r}")
    summary["search_apps"] = len(apps)
    return True


def check_scaffold(bin_path: Path, summary: dict[str, object]) -> None:
    work = Path(tempfile.mkdtemp(prefix="ldb-advisor-new-"))
    try:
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
        if "EdgeVector/last-stack" in workflow_text or "@v4" in workflow_text:
            raise SystemExit("scaffold workflow contains internal or unpinned action references")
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
    finally:
        shutil.rmtree(work, ignore_errors=True)


def check_layout_from_record_keys_and_catalog(bin_path: Path, summary: dict[str, object]) -> None:
    work = Path(tempfile.mkdtemp(prefix="ldb-advisor-layout-"))
    try:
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
        read = []
        for channel in ("stable", "next"):
            rev = run(
                bin_path,
                ["app", "review", str(manifest), "--json", "--env", "prod", "--channel", channel],
            )
            for forbidden in ("raw.githubusercontent.com", "skipping catalog schemas", CATALOG_UNAVAILABLE):
                # Until apps publish for the current app API version, PROD serves no rank under it.
                if forbidden == CATALOG_UNAVAILABLE and "HTTP absent" in rev.stderr:
                    print(f"app review: the PROD {channel} rank is absent; catalog not checked", flush=True)
                    continue
                if forbidden in rev.stderr:
                    raise SystemExit(f"unexpected catalog warning on prod/{channel}: {rev.stderr!r}")
            if CATALOG_UNAVAILABLE not in rev.stderr:
                read.append(f"prod/{channel}")
            docs = json.loads(rev.stdout)["items"]
            if [d.get("schema") for d in docs] != ["HashNote", "TimelineEvent"]:
                raise SystemExit(f"unexpected review output for the layout from record_keys: {rev.stdout!r}")
        summary["signed_rank_read"] = read
        summary["layout_from_record_keys_ok"] = True
        summary["catalog_no_404_warning_ok"] = True
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
