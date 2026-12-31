"""Workflow hygiene lints: SHA-pinned Actions, notify registration, run-block expressions, rust-cache setup, log-sync scope, and stable receiver job names."""
from __future__ import annotations

import ast
import re
import subprocess
import sys
import tomllib
from pathlib import Path

USES_RE = re.compile(r"^\s*(?:-\s*)?uses:\s*([^\s#]+)")
SHA_PIN_RE = re.compile(r"^[^@]+@[0-9a-f]{40}$")
NOTIFY_CALL = "./.github/workflows/notify-scheduled-failure.yml"
SETUP_RUST_ACTION = "./.github/actions/setup-rust"
RUST_CACHE_PREFIX = "Swatinem/rust-cache@"
WORKFLOW_FILE_RE = re.compile(r"^\s*workflow_file:\s*([^\s#]+)")
PROOFS_RE = re.compile(r"^\s*proofs='([^']+)'\s*$", re.M)
STEPS_RE = re.compile(r"^(\s*)steps:\s*$")
RUN_KEY_RE = re.compile(r"^(\s*(?:-\s*)?)run:\s*(.*)$")
STABLE_RECEIVE = "scripts/release/stable_receive.py"
STABLE_RELEASE = ".github/workflows/stable-release.yml"
JOB_ID_RE = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")
JOB_NAME_RE = re.compile(r"^    name:\s*(.+?)\s*$")
JOB_STEPS_RE = re.compile(r"^    steps:\s*$")
MATRIX_TARGET_RE = re.compile(r"^            target:\s*['\"]?([^'\"#\s]+)['\"]?\s*$")
MATRIX_TARGET_EXPR = "${{ matrix.target }}"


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


def _workspace_member_dirs(repo: Path) -> list[str]:
    data = tomllib.loads((repo / "Cargo.toml").read_text(encoding="utf-8"))
    members = (data.get("workspace") or {}).get("members") or []
    dirs: list[str] = []
    for entry in members:
        if "*" in entry or "?" in entry:
            dirs.extend(
                p.relative_to(repo).as_posix() + "/"
                for p in sorted(repo.glob(entry))
                if (p / "Cargo.toml").is_file()
            )
        else:
            dirs.append(entry.rstrip("/") + "/")
    return dirs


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
    member_dirs = _workspace_member_dirs(repo)
    if not member_dirs:
        return ["Cargo.toml: no workspace members found for log-sync-proofs scope check"]
    proc = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-z", "--", *member_dirs],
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


def _required_native_jobs_base(repo: Path) -> set[str]:
    """Static prerequisite names from required_native_jobs (build jobs are plan-conditional)."""
    script = repo / STABLE_RECEIVE
    tree = ast.parse(script.read_text(encoding="utf-8"), filename=str(script))
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef) or node.name != "required_native_jobs":
            continue
        for child in node.body:
            if not isinstance(child, ast.Assign):
                continue
            for target in child.targets:
                if isinstance(target, ast.Name) and target.id == "required":
                    value = ast.literal_eval(child.value)
                    if isinstance(value, (set, frozenset)):
                        return {str(item) for item in value}
    raise RuntimeError(f"required_native_jobs base set not found in {script}")


def _flush_stable_job(
    names: set[str], job_id: str | None, job_name: str | None, targets: list[str]
) -> None:
    if job_id is None:
        return
    template = job_name if job_name is not None else job_id
    if MATRIX_TARGET_EXPR in template:
        for target in targets:
            names.add(template.replace(MATRIX_TARGET_EXPR, target))
        return
    names.add(template)


def _stable_release_job_names(repo: Path) -> set[str]:
    path = repo / STABLE_RELEASE
    names: set[str] = set()
    in_jobs = False
    job_id: str | None = None
    job_name: str | None = None
    targets: list[str] = []
    in_steps = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("jobs:"):
            in_jobs = True
            continue
        if not in_jobs:
            continue
        if line and not line[0].isspace() and not line.startswith("#"):
            break
        job = JOB_ID_RE.match(line)
        if job:
            _flush_stable_job(names, job_id, job_name, targets)
            job_id, job_name, targets, in_steps = job.group(1), None, [], False
            continue
        if job_id is None or in_steps:
            continue
        if JOB_STEPS_RE.match(line):
            in_steps = True
            continue
        named = JOB_NAME_RE.match(line)
        if named and job_name is None:
            job_name = named.group(1).strip().strip("'\"")
            continue
        target = MATRIX_TARGET_RE.match(line)
        if target:
            targets.append(target.group(1))
    _flush_stable_job(names, job_id, job_name, targets)
    return names


def _stable_release_matrix_targets(repo: Path) -> list[str]:
    path = repo / STABLE_RELEASE
    targets: list[str] = []
    in_jobs = False
    in_build = False
    in_steps = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("jobs:"):
            in_jobs = True
            continue
        if not in_jobs:
            continue
        if line and not line[0].isspace() and not line.startswith("#"):
            break
        job = JOB_ID_RE.match(line)
        if job:
            in_build = job.group(1) == "build"
            in_steps = False
            continue
        if not in_build or in_steps:
            continue
        if JOB_STEPS_RE.match(line):
            in_steps = True
            continue
        target = MATRIX_TARGET_RE.match(line)
        if target:
            targets.append(target.group(1))
    return targets


def _check_stable_receive_jobs(repo: Path) -> list[str]:
    if not (repo / STABLE_RECEIVE).is_file():
        return [f"{STABLE_RECEIVE} is missing"]
    if not (repo / STABLE_RELEASE).is_file():
        return [f"{STABLE_RELEASE} is missing"]
    errors: list[str] = []
    required = _required_native_jobs_base(repo)
    present = _stable_release_job_names(repo)
    missing = sorted(required - present)
    if missing:
        errors.extend(
            f"{STABLE_RECEIVE}: required_native_jobs requires job name {name!r} missing from {STABLE_RELEASE}"
            for name in missing
        )
    receive = (repo / STABLE_RECEIVE).read_text(encoding="utf-8")
    if "plan_build_targets" not in receive or 'f"build ({target})"' not in receive:
        errors.append(
            f"{STABLE_RECEIVE}: required_native_jobs must derive build jobs from plan_build_targets"
        )
    if "required_native_jobs(plan)" not in receive:
        errors.append(f"{STABLE_RECEIVE}: native_run must call required_native_jobs(plan)")
    for target in _stable_release_matrix_targets(repo):
        name = f"build ({target})"
        if name not in present:
            errors.append(f"{STABLE_RELEASE}: matrix target {target!r} has no build job name")
    return errors


def _scan_workflow_file(
    rel: str, lines: list[str], registered: set[str]
) -> tuple[list[str], list[str], list[str], list[str]]:
    unpinned: list[str] = []
    unregistered: list[str] = []
    run_exprs: list[str] = []
    cache_order: list[str] = []
    in_notify = False
    steps_indent: int | None = None
    saw_setup_rust = False
    in_run = False
    run_indent = 0

    for idx, line in enumerate(lines, 1):
        stripped = line.lstrip()
        indent = len(line) - len(stripped)

        if in_run:
            if stripped and indent <= run_indent:
                in_run = False
            else:
                if "${{" in line:
                    run_exprs.append(f"{rel}:{idx}: forbidden ${{{{ }}}} expression inside run: block (pass via env:)")
                continue

        if steps_indent is not None and stripped and not stripped.startswith("#") and indent <= steps_indent:
            steps_indent = None
            saw_setup_rust = False

        sm = STEPS_RE.match(line)
        if sm:
            steps_indent = len(sm.group(1))
            saw_setup_rust = False
            in_notify = False
            continue

        if steps_indent is not None:
            rm = RUN_KEY_RE.match(line)
            if rm:
                rest = rm.group(2).strip()
                if rest and rest[0] in ("|", ">"):
                    in_run = True
                    run_indent = len(rm.group(1))
                elif "${{" in rest:
                    run_exprs.append(f"{rel}:{idx}: forbidden ${{{{ }}}} expression inside run: command (pass via env:)")
                continue

        m = USES_RE.match(line)
        if m:
            ref = m.group(1).strip("'\"")
            in_notify = ref == NOTIFY_CALL
            if not ref.startswith("./") and not ref.startswith("docker://") and not SHA_PIN_RE.match(ref):
                unpinned.append(f"{rel}:{idx}: unpinned action {ref}")
            if steps_indent is not None:
                if ref == SETUP_RUST_ACTION or (ref.startswith("./") and ref.endswith("/.github/actions/setup-rust")):
                    saw_setup_rust = True
                elif ref.startswith(RUST_CACHE_PREFIX) and not saw_setup_rust:
                    cache_order.append(
                        f"{rel}:{idx}: {RUST_CACHE_PREFIX}... must be preceded by {SETUP_RUST_ACTION} in the same job"
                    )
        elif in_notify:
            wm = WORKFLOW_FILE_RE.match(line)
            if wm:
                wf = wm.group(1).strip("'\"")
                if wf not in registered:
                    unregistered.append(
                        f"{rel}:{idx}: workflow_file '{wf}' is missing from scripts/ci/notify_scheduled_failure.py WORKFLOWS"
                    )
                in_notify = False
    return unpinned, unregistered, run_exprs, cache_order


def check_workflows(repo: Path) -> bool:
    workflows_dir = repo / ".github/workflows"
    if not workflows_dir.is_dir():
        return True
    registered = _registered_notify_workflows(repo)
    unpinned: list[str] = []
    unregistered: list[str] = []
    run_exprs: list[str] = []
    cache_order: list[str] = []
    files = sorted(workflows_dir.glob("*.yml"))
    for path in files:
        rel = path.relative_to(repo).as_posix()
        u, n, r, c = _scan_workflow_file(rel, path.read_text(encoding="utf-8").splitlines(), registered)
        unpinned.extend(u)
        unregistered.extend(n)
        run_exprs.extend(r)
        cache_order.extend(c)
    for action_path in sorted((repo / ".github/actions").glob("*/action.yml")):
        rel = action_path.relative_to(repo).as_posix()
        u, n, r, c = _scan_workflow_file(rel, action_path.read_text(encoding="utf-8").splitlines(), registered)
        unpinned.extend(u)
        unregistered.extend(n)
        run_exprs.extend(r)
        cache_order.extend(c)
    unscoped = _check_log_sync_proofs_scope(repo)
    stable_jobs = _check_stable_receive_jobs(repo)
    if unpinned or unregistered or run_exprs or cache_order or unscoped or stable_jobs:
        print("FAIL: workflow lint violations:", file=sys.stderr)
        print(
            "\n".join([*unpinned, *unregistered, *run_exprs, *cache_order, *unscoped, *stable_jobs]),
            file=sys.stderr,
        )
        return False
    print(
        f"OK: {len(files)} workflow(s) SHA-pinned, no ${{{{ }}}} in run:, setup-rust before rust-cache, "
        "notify callers registered, log-sync-proofs scope covers all workspace crates, "
        "and stable_receive required jobs match stable-release.yml with plan-conditional builds"
    )
    return True


if __name__ == "__main__":
    sys.exit(0 if check_workflows(Path(__file__).resolve().parents[2]) else 1)
