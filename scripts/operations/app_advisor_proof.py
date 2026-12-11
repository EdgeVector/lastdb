#!/usr/bin/env python3
"""End-to-end CLI proof for the in-process Schema Advisor.

Builds nothing. Expects `lastdb` on PATH or `--bin`. Fetches the signed PROD
rank through the CLI, reviews/plans/recommends the bundled issue examples,
scaffolds `lastdb app new`, and refuses an unverifiable rank channel.
"""

from __future__ import annotations

import argparse
import json
import os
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
    queries = EXAMPLES / "issue-queries.json"
    if not issue.is_file() or not queries.is_file():
        raise SystemExit(f"missing examples under {EXAMPLES}")

    summary: dict[str, object] = {"bin": str(bin_path)}

    rank = run(bin_path, ["app", "rank", "--env", "prod", "--channel", "stable", "--json"])
    rank_doc = json.loads(rank.stdout)
    if rank_doc.get("rank_version") != 1 or rank_doc.get("channel") != "stable":
        raise SystemExit(f"unexpected rank document: {rank_doc!r}")
    summary["rank_apps"] = len(rank_doc.get("apps") or [])
    summary["rank_schemas"] = len(rank_doc.get("schemas") or [])

    check_next_rank(bin_path, summary)
    check_search(bin_path, summary)

    review = run(
        bin_path,
        ["app", "review", str(issue), "--json", "--env", "prod", "--channel", "stable"],
    )
    findings = json.loads(review.stdout)
    if not isinstance(findings, list) or not findings or not findings[0].get("findings"):
        raise SystemExit(f"review returned no findings: {review.stdout!r}")
    summary["review_findings"] = len(findings[0]["findings"])

    plan = run(
        bin_path,
        [
            "app",
            "plan",
            str(issue),
            "--id",
            "issue_id",
            "--ordered",
            "project_id",
            "issue_created_at",
            "--env",
            "prod",
        ],
    )
    plan_doc = json.loads(plan.stdout)
    order = (
        plan_doc.get("declaration", {})
        .get("field_keys", {})
        .get("project_id", {})
        .get("alternate_key", {})
        .get("order_by")
    )
    if order != ["issue_created_at"]:
        raise SystemExit(f"plan field_keys mismatch: {plan_doc!r}")
    summary["plan_ok"] = True

    recommend = run(
        bin_path,
        [
            "app",
            "recommend",
            str(issue),
            "--queries",
            str(queries),
            "--env",
            "prod",
        ],
    )
    rec = json.loads(recommend.stdout)
    if rec.get("recommended", {}).get("primary_query") != "by_issue":
        raise SystemExit(f"recommend primary mismatch: {rec!r}")
    summary["recommend_ok"] = True

    bad = run(
        bin_path,
        ["app", "rank", "--env", "prod", "--channel", "not-a-channel"],
        check=False,
    )
    if bad.returncode == 0:
        raise SystemExit("rank accepted an unsupported channel")
    summary["bad_channel_refused"] = True

    check_scaffold(bin_path, summary)
    check_omitted_schema_type_and_catalog(bin_path, summary)

    text = json.dumps(summary, indent=2, sort_keys=True)
    print(text)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n")
    print("app advisor proof ok", flush=True)
    return 0


# The CLI refuses a signed list that holds a release in a format the current contract does not
# read. The live PROD list carries every published release, so it reads again only after the
# registry serves a list without those releases. Until then search and info have no list to show.
# Until apps publish for the current app API version, the live PROD list under that version is
# absent (the registry answers 403/404), or a list with old signed history is refused as invalid.
OLD_LIST = "invalid registry list"
NO_LIST = "/api/2/releases.signed.json: HTTP absent"


def check_search(bin_path: Path, summary: dict[str, object]) -> None:
    searched = run(bin_path, ["app", "search", "--env", "prod", "--channel", "stable", "--json"], check=False)
    if searched.returncode != 0 and (OLD_LIST in searched.stderr or NO_LIST in searched.stderr):
        note = searched.stderr.strip().splitlines()[-1]
        print(f"app search and app info: not checked. The live PROD stable list is refused: {note}", flush=True)
        summary["search"] = f"not checked: {note}"
        return
    if searched.returncode != 0:
        sys.stderr.write(searched.stdout)
        sys.stderr.write(searched.stderr)
        raise SystemExit(f"command failed ({searched.returncode}): lastdb app search --env prod --channel stable --json")
    browse = json.loads(searched.stdout)
    apps = browse.get("apps")
    if browse.get("channel") != "stable" or browse.get("environment") != "prod" or not isinstance(apps, list) or not apps:
        raise SystemExit(f"unexpected app search output: {browse!r}")
    first = apps[0]
    for key in ("app_id", "version", "score", "publisher_account", "schemas_read", "schemas_write", "dependencies"):
        if key not in first:
            raise SystemExit(f"app search entry missing {key!r}: {first!r}")
    target_id = first["app_id"]
    filtered = json.loads(
        run(bin_path, ["app", "search", target_id, "--env", "prod", "--channel", "stable", "--json"]).stdout
    )
    if filtered.get("query") != target_id or not any(row.get("app_id") == target_id for row in filtered.get("apps") or []):
        raise SystemExit(f"app search query {target_id!r} missed target app: {filtered!r}")
    summary["search_apps"] = len(apps)
    check_info(bin_path, target_id, summary)


def check_info(bin_path: Path, target_id: str, summary: dict[str, object]) -> None:
    info_doc = json.loads(
        run(bin_path, ["app", "info", target_id, "--env", "prod", "--channel", "stable", "--json"]).stdout
    )
    if info_doc.get("app_id") != target_id or info_doc.get("environment") != "prod" or info_doc.get("channel") != "stable":
        raise SystemExit(f"unexpected app info JSON output: {info_doc!r}")
    for key in ("tarball", "key_rotations", "revocations"):
        if key not in info_doc:
            raise SystemExit(f"app info JSON missing {key!r}: {info_doc!r}")
    if info_doc["tarball"] is not None and not (
        isinstance(info_doc["tarball"], dict)
        and isinstance(info_doc["tarball"].get("sha256"), str)
        and isinstance(info_doc["tarball"].get("size"), int)
    ):
        raise SystemExit(f"app info tarball malformed: {info_doc['tarball']!r}")
    if not isinstance(info_doc["key_rotations"], list) or not isinstance(info_doc["revocations"], list):
        raise SystemExit(f"app info key_rotations/revocations must be lists: {info_doc!r}")
    releases = info_doc.get("releases")
    if not isinstance(releases, list) or any(type(row.get("has_tarball")) is not bool for row in releases):
        raise SystemExit(f"app info releases missing boolean 'has_tarball': {releases!r}")
    human = run(bin_path, ["app", "info", target_id, "--env", "prod", "--channel", "stable"]).stdout
    for header in ("App:", "Version:", "Publisher:", "Tarball:"):
        if header not in human:
            raise SystemExit(f"app info human output missing {header!r}: {human!r}")
    unlisted = run(
        bin_path,
        ["app", "info", "advisor-unlisted-nonexistent-app", "--env", "prod", "--channel", "stable"],
        check=False,
    )
    if unlisted.returncode == 0 or "is not listed" not in unlisted.stderr:
        raise SystemExit(f"app info accepted an unlisted app: {unlisted.stdout!r} {unlisted.stderr!r}")
    summary["info_ok"] = True


def check_next_rank(bin_path: Path, summary: dict[str, object]) -> None:
    # Exercise the deployed row grammar on PROD next too.
    next_rank = json.loads(run(bin_path, ["app", "rank", "--env", "prod", "--channel", "next", "--json"]).stdout)
    if next_rank.get("rank_version") != 1 or next_rank.get("channel") != "next":
        raise SystemExit("PROD next rank does not identify the requested interface")
    rows = [*next_rank.get("apps", []), *next_rank.get("schemas", [])]
    if not rows:
        raise SystemExit("PROD next has no signed rank rows for the native reader to consume")
    if any(type(row.get("links", {}).get("indexer")) is not int for row in rows):
        raise SystemExit("Native rank output omitted the indexer link counter")
    summary["next_rank_apps"] = len(next_rank.get("apps") or [])
    summary["next_rank_schemas"] = len(next_rank.get("schemas") or [])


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
        if (body.get("app_id") != "advisor-proof-app" or body.get("app_api_version") != 2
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
        sdk_version = json.loads((ROOT / "lastdb_app_sdk" / "package.json").read_text())["version"]
        if pkg.get("dependencies", {}).get("@lastdb/app-sdk") != sdk_version:
            raise SystemExit(f"scaffold package.json SDK pin mismatch: {pkg!r} vs {sdk_version}")
        # The scaffold declares its schema in the stored list form, and the plan keeps its types.
        note = body["schemas"][0]
        if not isinstance(note.get("fields"), list) or not isinstance(note.get("field_types"), dict):
            raise SystemExit(f"scaffold schema must list its fields and map their types: {note!r}")
        note_path = work / "note.json"
        note_path.write_text(json.dumps(note))
        note_plan = run(
            bin_path,
            ["app", "plan", str(note_path), "--id", "note_id", "--env", "prod"],
        )
        note_doc = json.loads(note_plan.stdout)
        declared_types = note_doc.get("declaration", {}).get("field_types") or {}
        if declared_types.get("note_id") != "String" or declared_types.get("note_text") != "String":
            raise SystemExit(f"scaffold schema plan lost types: {note_doc!r}")
        summary["scaffold_schema_plan_ok"] = True
        summary["new_ok"] = True
        summary["new_stdout"] = new.stdout.strip()
    finally:
        shutil.rmtree(work, ignore_errors=True)


def check_omitted_schema_type_and_catalog(bin_path: Path, summary: dict[str, object]) -> None:
    work = Path(tempfile.mkdtemp(prefix="ldb-advisor-schema-type-"))
    try:
        manifest = work / "lastdb-app.json"
        manifest.write_text(
            json.dumps(
                {
                    "app_id": "advisor-proof-app",
                    "schemas": [
                        {
                            "name": "HashNote",
                            "purpose_statement": "Hash-keyed note without explicit schema_type.",
                            "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
                            "fields": ["note_id", "note_body"],
                            "field_types": {"note_id": "String", "note_body": "String"},
                            "field_descriptions": {"note_id": "Opaque note id."},
                        },
                        {
                            "name": "TimelineEvent",
                            "purpose_statement": "HashRange event without explicit schema_type.",
                            "record_keys": {
                                "primary": {"kind": "hash_range", "range_type": "DateTime"},
                                "alternates": {},
                            },
                            "fields": ["stream_id", "occurred_at"],
                            "field_types": {"stream_id": "String", "occurred_at": "DateTime"},
                        },
                    ],
                }
            )
        )
        for channel in ("stable", "next"):
            rev = run(
                bin_path,
                ["app", "review", str(manifest), "--json", "--env", "prod", "--channel", channel],
            )
            for forbidden in ("raw.githubusercontent.com", "skipping catalog schemas", "registry catalog unavailable"):
                if forbidden in rev.stderr:
                    raise SystemExit(f"unexpected catalog warning on prod/{channel}: {rev.stderr!r}")
            docs = json.loads(rev.stdout)
            if [d.get("schema") for d in docs] != ["HashNote", "TimelineEvent"]:
                raise SystemExit(f"unexpected review output for omitted schema_type: {rev.stdout!r}")
        summary["omitted_schema_type_ok"] = True
        summary["catalog_no_404_warning_ok"] = True
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
