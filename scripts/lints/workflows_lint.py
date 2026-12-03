"""Workflow hygiene lints: SHA-pinned Actions and notify-scheduled-failure registration."""
from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

USES_RE = re.compile(r"^\s*(?:-\s*)?uses:\s*([^\s#]+)")
SHA_PIN_RE = re.compile(r"^[^@]+@[0-9a-f]{40}$")
NOTIFY_CALL = "./.github/workflows/notify-scheduled-failure.yml"
WORKFLOW_FILE_RE = re.compile(r"^\s*workflow_file:\s*([^\s#]+)")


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
    if unpinned or unregistered:
        print("FAIL: workflow lint violations:", file=sys.stderr)
        print("\n".join([*unpinned, *unregistered]), file=sys.stderr)
        return False
    print(f"OK: {len(files)} workflow(s) SHA-pinned and all notify_scheduled_failure callers registered")
    return True
