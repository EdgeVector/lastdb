"""Workflow hygiene lints: SHA-pinned Actions, notify-scheduled-failure registration, and log-sync scope."""
from __future__ import annotations

import ast
import re
import subprocess
import sys
from pathlib import Path

USES_RE = re.compile(r"^\s*(?:-\s*)?uses:\s*([^\s#]+)")
SHA_PIN_RE = re.compile(r"^[^@]+@[0-9a-f]{40}$")
NOTIFY_CALL = "./.github/workflows/notify-scheduled-failure.yml"
WORKFLOW_FILE_RE = re.compile(r"^\s*workflow_file:\s*([^\s#]+)")
PROOFS_RE = re.compile(r"^\s*proofs='([^']+)'\s*$", re.M)


def _registered_notify_workflows(repo: Path) -> set[str]:
    script = repo / "scripts/ci/notify_scheduled_failure.py"
    tree = ast.parse(script.read_text(encoding="utf-8"), filename=str(script))
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "WORKFLOWS":
                    value = ast.literal_eval(node.value)
                    if isinstance(value, dict):
                        return {str(k) for k in value}
    raise RuntimeError(f"WORKFLOWS dict not found in {script}")


def _check_log_sync_proofs_scope(repo: Path) -> list[str]:
    workflow = repo / ".github/workflows/log-sync-proofs.yml"
    if not workflow.is_file():
        return [".github/workflows/log-sync-proofs.yml is missing"]
    match = PROOFS_RE.search(workflow.read_text(encoding="utf-8"))
    if match is None:
        return [".github/workflows/log-sync-proofs.yml: missing `proofs='...'` scope regex"]
    try:
        scope_re = re.compile(match.group(1))
    except re.error as error:
        return [f".github/workflows/log-sync-proofs.yml: invalid proofs regex: {error}"]
    proc = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-z", "--", "fold_db/", "lastdb_node/"],
        capture_output=True, check=True,
    )
    tracked_rs = sorted(
        entry.decode("utf-8")
        for entry in proc.stdout.split(b"\0")
        if entry.endswith(b".rs")
    )
    return [
        f".github/workflows/log-sync-proofs.yml: scope `proofs` omits tracked Rust file {path}"
        for path in tracked_rs
        if not scope_re.search(path)
    ]


def check_workflows(repo: Path) -> bool:
    workflows_dir = repo / ".github/workflows"
    if not workflows_dir.is_dir():
        return True
    registered = _registered_notify_workflows(repo)
    unpinned: list[str] = []
    unregistered: list[str] = []
    files = sorted(workflows_dir.glob("*.yml"))
    for path in files:
        rel = path.relative_to(repo).as_posix()
        lines = path.read_text(encoding="utf-8").splitlines()
        in_notify = False
        for idx, line in enumerate(lines, 1):
            m = USES_RE.match(line)
            if m:
                ref = m.group(1).strip("'\"")
                in_notify = ref == NOTIFY_CALL
                if not ref.startswith("./") and not ref.startswith("docker://") and not SHA_PIN_RE.match(ref):
                    unpinned.append(f"{rel}:{idx}: unpinned action {ref}")
            elif in_notify:
                wm = WORKFLOW_FILE_RE.match(line)
                if wm:
                    wf = wm.group(1).strip("'\"")
                    if wf not in registered:
                        unregistered.append(
                            f"{rel}:{idx}: workflow_file '{wf}' is missing from scripts/ci/notify_scheduled_failure.py WORKFLOWS"
                        )
                    in_notify = False
    unscoped = _check_log_sync_proofs_scope(repo)
    if unpinned or unregistered or unscoped:
        print("FAIL: workflow lint violations:", file=sys.stderr)
        print("\n".join([*unpinned, *unregistered, *unscoped]), file=sys.stderr)
        return False
    print(f"OK: {len(files)} workflow(s) SHA-pinned, notify callers registered, and log-sync-proofs scope covers all fold_db/ & lastdb_node/ .rs files")
    return True
