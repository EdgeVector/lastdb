#!/usr/bin/env python3
"""Run source lints across workspace crates in a single pass.

Replaces the legacy shell suite (tracing-egress, redaction, byte-slice,
spawn-instrument, no-hardcoded-urls, workspace-edition-inheritance,
schema-core-statics, and model-purity) while discovering workspace crates
dynamically from Cargo.toml `[workspace].members`.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from python_guard import require_python_311

require_python_311(__file__)
import tomllib  # noqa: E402
from pathlib import Path

EGRESS_RE = re.compile(r"reqwest::(?:(?:blocking::)?(?:Client|ClientBuilder)::(?:new|default|builder)\(\)|(?:blocking::)?get\s*\()")
SENSITIVE = "password|token|api_key|secret|auth_token|email|phone|ssn|user_hash|user_id"
TRACING_CALL_RE = re.compile(r"\btracing::(?:info|warn|debug|error|trace)!\s*\(")
REDACT_RHS_RE = re.compile(rf"\b(?:{SENSITIVE})\s*=(?!=)[^,)]*")
REDACT_CALL_RE = re.compile(r"redact(?:_id)?!\(")
ISOLATED_RE = re.compile(
    r"\b(?:filter|range_filter|hash_range_filter|record_key|key_value|payload)\b\s*=\s*(?:\{:\?\}|\?[A-Za-z_&])"
)
BYTE_SLICE_RE = re.compile(r"\[\.\.[^\]]*\.len\(\)\.min\([0-9]+\)\]")
SPAWN_CALL_RE = re.compile(r"\btokio::(?:task::)?spawn\s*\(")
SPAWN_OK_RE = re.compile(r"\.instrument\(|\.in_current_span\(\)|// lint:spawn-bare-ok")
CHAR_LIT_RE = re.compile(r"^'(?:\\.|[^'\\])'")
STR_LIT_RE = re.compile(r'"(?:\\.|[^"\\])*"')
STATICS_RAW_RE = re.compile(r"static\s+mut|lazy_static")
STATICS_CODE_RE = re.compile(r"\b(?:OnceLock|LazyLock)\b")
MODEL_ALLOWED_DEPS = ("base64", "disk_format", "hmac", "schema_types", "serde", "serde_json", "sha2", "zeroize")
MODEL_PURITY_RE = re.compile(
    r"\btokio\b|\bfutures\b|std::(?:fs|net|env|process|thread)\b|\benv::var"
    r"|(?:SystemTime|Instant|Utc|Local)::now|\bunix_nanos\b"
    r"|new_v4|\brand::|thread_rng|OsRng|getrandom"
    r"|OnceLock|LazyLock|OnceCell|lazy_static|static mut|task_local|thread_local"
    r"|^\s*(?:pub(?:\([^)]*\))?\s+)?static\s+[A-Za-z_]"
    r"|\btracing::|\blog::|\bprintln!|\beprintln!|\bdbg!"
)
REFERENCE_RELAY_ALLOWED_DEPS = (
    "app_identity_crypto", "axum", "base64", "clap", "futures", "hmac",
    "mutation_log", "relay_protocol", "serde", "serde_json", "sha2", "tokio",
)
REFERENCE_RELAY_CLOUD_RE = re.compile(
    r"\baws_sdk\b|\baws_config\b|\bs3::|\br2::|\bdynamodb\b|\bkms\b|\brusoto|\bobject_store\b", re.IGNORECASE
)
ALLOW_URL_PREFIXES = (
    "lastdb_node/environments.json", "target/", "scripts/lints/source_lints.py", ".git/", ".claude/worktrees/",
)
HARDCODED_AWS_URL_RE = re.compile(
    rb"(?:[a-z0-9]+\.execute-api\.[a-z0-9-]+\.amazonaws\.com"
    rb"|lastdb-app-registry-[a-z0-9-]+\.s3\.[a-z0-9-]+\.amazonaws\.com)"
)


def _strip_toml_comments(text: str) -> str:
    out: list[str] = []
    for line in text.splitlines():
        quote, escaped, cut = "", False, len(line)
        for idx, ch in enumerate(line):
            if escaped:
                escaped = False
            elif quote:
                escaped = ch == "\\" and quote == '"'
                if ch == quote and not escaped:
                    quote = ""
            elif ch in ('"', "'"):
                quote = ch
            elif ch == "#":
                cut = idx
                break
        out.append(line[:cut])
    return "\n".join(out)


def _workspace_members(manifest: Path) -> list[Path]:
    cleaned = _strip_toml_comments(manifest.read_text(encoding="utf-8"))
    ws = re.search(r"(?m)^\s*\[workspace\]\s*$", cleaned)
    if not ws:
        return []
    rest = cleaned[ws.end() :]
    nxt = re.search(r"(?m)^\s*\[", rest)
    mem = re.search(r"(?ms)^\s*members\s*=\s*\[(.*?)\]", rest[: nxt.start()] if nxt else rest)
    if not mem:
        return []
    base = manifest.parent
    members: list[Path] = []
    for q1, q2 in re.findall(r'"([^"]+)"|\'([^\']+)\'', mem.group(1)):
        entry = q1 or q2
        if "*" in entry or "?" in entry:
            members.extend(p for p in sorted(base.glob(entry)) if (p / "Cargo.toml").is_file())
        else:
            members.append(base / entry)
    return members


def _resolve_src_dirs(repo: Path) -> list[Path]:
    members = _workspace_members(repo / "Cargo.toml")
    if not members:
        raise SystemExit("ERROR: no workspace members found in Cargo.toml")
    for m in members:
        if not (m / "src").is_dir():
            raise SystemExit(f"ERROR: workspace crate src missing: {m.relative_to(repo)}/src")
    return [m / "src" for m in members]


def _iter_src_files(src_dirs: list[Path], repo: Path) -> list[tuple[str, list[str]]]:
    collected: list[tuple[str, list[str]]] = []
    for src_dir in src_dirs:
        for root, dirnames, filenames in os.walk(src_dir):
            dirnames[:] = sorted(d for d in dirnames if d not in ("target", "binaries"))
            for fname in sorted(filenames):
                fpath = Path(root) / fname
                collected.append((fpath.relative_to(repo).as_posix(), fpath.read_text("utf-8", "replace").splitlines()))
    return collected


def _spawn_call_text(lines: list[str], start: int, limit: int = 200) -> str:
    depth, opened, in_block, out = 0, False, False, []
    for line in lines[start : start + limit]:
        out.append(line)
        in_str, j, n = False, 0, len(line)
        while j < n:
            ch, nxt = line[j], (line[j + 1] if j + 1 < n else "")
            if in_block:
                if ch == "*" and nxt == "/":
                    in_block, j = False, j + 2
                else:
                    j += 1
            elif in_str:
                if ch == "\\":
                    j += 2
                else:
                    in_str = ch != '"'
                    j += 1
            elif ch == "/" and nxt == "/":
                break
            elif ch == "/" and nxt == "*":
                in_block, j = True, j + 2
            elif ch == '"':
                in_str, j = True, j + 1
            elif ch == "'" and CHAR_LIT_RE.match(line[j:]):
                j += CHAR_LIT_RE.match(line[j:]).end()  # type: ignore[union-attr]
            else:
                if ch == "(":
                    depth, opened = depth + 1, True
                elif ch == ")":
                    depth -= 1
                    if opened and depth == 0:
                        return "\n".join(out)
                j += 1
    return "\n".join(out)


def _has_override(lines: list[str], idx: int, marker: str) -> bool:
    return marker in lines[idx] or (idx > 0 and marker in lines[idx - 1])


def _scan_line(rel: str, lines: list[str], i: int, counts: list[int], errs: dict[str, list[str]]) -> None:
    line, lineno = lines[i], i + 1
    is_comment = line.lstrip().startswith(("//", "*", "/*"))
    if not is_comment and EGRESS_RE.search(line):
        counts[0] += 1
        if not any("// trace-egress:" in p for p in lines[max(0, i - 3) : i]):
            errs["egress"].append(f"ERROR: {rel}:{lineno} — reqwest egress call without // trace-egress: classifier in preceding 3 lines")
    if not is_comment and TRACING_CALL_RE.search(line) and not _has_override(lines, i, "lint:redaction-ok"):
        call_text = _spawn_call_text(lines, i)
        if "lint:redaction-ok" not in call_text:
            code_only = STR_LIT_RE.sub('""', "\n".join(l.split("//", 1)[0] for l in call_text.splitlines()))
            for match in REDACT_RHS_RE.finditer(code_only):
                if not REDACT_CALL_RE.search(match.group(0)):
                    errs["redact"].append(f"ERROR: {rel}:{lineno} — sensitive field emitted without redact!() / redact_id!()\n    {match.group(0).strip()}")
                    break
    if ISOLATED_RE.search(line) and not _has_override(lines, i, "lint:redaction-ok"):
        errs["redact"].append(f"ERROR: {rel}:{lineno} — query-filter, key, or payload value Debug-emitted without redaction\n    {line}\n    Omit raw filter/key/payload Debug values from tracing, or wrap sensitive identifiers in redact!() / redact_id!()")
    if BYTE_SLICE_RE.search(line) and not _has_override(lines, i, "lint:byte-slice-ok"):
        errs["slice"].append(f"ERROR: {rel}:{lineno} — UTF-8-unsafe byte-index slice on a string\n    {line}")
    if not is_comment and SPAWN_CALL_RE.search(line):
        counts[1] += 1
        prev_ok = i > 0 and "// lint:spawn-bare-ok" in lines[i - 1]
        if not (prev_ok or SPAWN_OK_RE.search(_spawn_call_text(lines, i))):
            errs["spawn"].append(f"ERROR: {rel}:{lineno} — tokio::spawn without .instrument() / .in_current_span() / override inside the spawn call")


def _check_src_trees(files: list[tuple[str, list[str]]], num_trees: int) -> bool:
    counts = [0, 0]
    errs: dict[str, list[str]] = {"egress": [], "redact": [], "slice": [], "spawn": []}
    for rel, lines in files:
        for i in range(len(lines)):
            _scan_line(rel, lines, i, counts, errs)
    summaries = (
        ("egress", f"lint-tracing-egress: ok — all {counts[0]} reqwest egress sites in {num_trees} src tree(s) are classified."),
        ("redact", f"lint-redaction: ok — no unredacted sensitive-field or query-filter tracing call sites in {num_trees} src tree(s)."),
        ("slice", f"lint-byte-slice: ok — no UTF-8-unsafe byte-index slice sites in {num_trees} src tree(s)."),
        ("spawn", f"lint-spawn-instrument: ok — all {counts[1]} tokio::spawn sites in {num_trees} src tree(s) are instrumented or explicitly marked."),
    )
    ok = True
    for key, summary in summaries:
        if errs[key]:
            ok = False
            for msg in errs[key]:
                print(msg, file=sys.stderr)
        else:
            print(summary)
    return ok


def _tracked_files(repo: Path) -> list[str]:
    proc = subprocess.run(["git", "-C", str(repo), "ls-files", "-z"], capture_output=True, check=False)
    if proc.returncode == 0:
        return [p.decode("utf-8", "replace") for p in proc.stdout.split(b"\0") if p]
    found: list[str] = []
    for root, dirnames, filenames in os.walk(repo):
        dirnames[:] = sorted(d for d in dirnames if d not in (".git", "target"))
        found.extend((Path(root) / f).relative_to(repo).as_posix() for f in sorted(filenames))
    return found


def _check_no_hardcoded_urls(repo: Path, tracked: list[str]) -> bool:
    env_data = json.loads((repo / "lastdb_node/environments.json").read_text(encoding="utf-8"))
    hosts = sorted({
        re.sub(r"^https?://", "", val).split("/", 1)[0]
        for env_map in env_data.get("environments", {}).values()
        for val in env_map.values()
        if isinstance(val, str) and val.startswith("http")
    })
    encoded = [(h, h.encode("utf-8")) for h in hosts]
    errors = 0
    for rel in tracked:
        if rel.startswith(ALLOW_URL_PREFIXES) or not (repo / rel).is_file():
            continue
        raw = (repo / rel).read_bytes()
        found = [h for h, hb in encoded if hb in raw]
        found.extend(sorted({m.group(0).decode("utf-8") for m in HARDCODED_AWS_URL_RE.finditer(raw)} - set(found)))
        for host in found:
            errors += 1
            print(f"lint-no-hardcoded-urls: FAIL\n  ./{rel} contains hardcoded gateway hostname '{host}'.", file=sys.stderr)
            for idx, line in enumerate(raw.decode("utf-8", "replace").splitlines(), 1):
                if host in line:
                    print(f"    {idx}:{line}", file=sys.stderr)
    if errors:
        return False
    print("lint-no-hardcoded-urls: ok")
    return True


def _check_edition_inheritance(repo: Path, tracked: list[str]) -> bool:
    ws_manifests = [
        repo / rel for rel in tracked
        if (rel == "Cargo.toml" or rel.endswith("/Cargo.toml"))
        and (repo / rel).is_file()
        and re.search(r"(?m)^\s*\[workspace\]", (repo / rel).read_text(encoding="utf-8"))
    ]
    if not ws_manifests:
        raise SystemExit("lint-workspace-edition-inheritance: no workspace manifests found")
    errors = checked = 0
    for ws_manifest in ws_manifests:
        for member_dir in _workspace_members(ws_manifest):
            manifest = member_dir / "Cargo.toml"
            rel = manifest.relative_to(repo).as_posix()
            text = _strip_toml_comments(manifest.read_text(encoding="utf-8"))
            checked += 1
            if re.search(r"(?m)^\s*edition\s*=", text):
                print(f"lint-workspace-edition-inheritance: FAIL\n  {rel} pins a literal Rust edition.", file=sys.stderr)
                errors += 1
            if not re.search(r"(?m)^\s*edition\.workspace\s*=\s*true\s*$", text):
                print(f"lint-workspace-edition-inheritance: FAIL\n  {rel} must declare edition.workspace = true.", file=sys.stderr)
                errors += 1
    if errors:
        return False
    print(f"lint-workspace-edition-inheritance: ok - {checked} workspace member manifest(s) inherit edition")
    return True


def _check_schema_core_statics(repo: Path) -> bool:
    hits: list[str] = []
    for path in sorted((repo / "schema_service/crates/core").rglob("*.rs")):
        rel = path.relative_to(repo).as_posix()
        for idx, line in enumerate(path.read_text("utf-8", "replace").splitlines(), 1):
            is_comment = line.lstrip().startswith(("//", "*", "/*"))
            if STATICS_RAW_RE.search(line) or (not is_comment and STATICS_CODE_RE.search(line)):
                hits.append(f"{rel}:{idx}:{line}")
    if hits:
        print("\n".join(hits), file=sys.stderr)
        print("FAIL: schema_service/crates/core must not use static mut, lazy_static, OnceLock, or LazyLock", file=sys.stderr)
        return False
    print("OK: schema_service/crates/core has no static mut, lazy_static, OnceLock, or LazyLock")
    return True


def _scan_rs_pattern(repo: Path, src: Path, pattern: re.Pattern[str]) -> list[str]:
    return [
        f"{path.relative_to(repo).as_posix()}:{idx}:{line}"
        for path in sorted(src.rglob("*.rs"))
        for idx, line in enumerate(path.read_text("utf-8", "replace").splitlines(), 1)
        if not line.lstrip().startswith("//") and pattern.search(line)
    ]


def _manifest_dep_errors(
    manifest: Path, label: str, allowed: tuple[str, ...], allowlist_desc: str
) -> list[str]:
    data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    tables = [data, *(t for t in data.get("target", {}).values() if isinstance(t, dict))]
    errors: list[str] = []
    for tbl in tables:
        for section, kind in (
            ("dependencies", "normal"), ("dev-dependencies", "dev"), ("dev_dependencies", "dev"),
            ("build-dependencies", "build"), ("build_dependencies", "build"),
        ):
            for key, spec in (tbl.get(section) or {}).items():
                pkg = spec.get("package", key) if isinstance(spec, dict) else key
                if kind != "normal":
                    errors.append(f"FAIL: {label} manifest lists a {kind} dependency '{key}'; {label} has no tests or build scripts")
                elif key not in allowed or pkg not in allowed:
                    dep = key if pkg == key else f"{key} (package '{pkg}')"
                    errors.append(f"FAIL: {label} dependency '{dep}' is outside the {allowlist_desc} ({' '.join(allowed)})")
    return errors


def _check_model_purity(repo: Path) -> bool:
    src, manifest = repo / "fold_db/crates/model/src", repo / "fold_db/crates/model/Cargo.toml"
    if not src.is_dir() or not manifest.is_file():
        print(f"FAIL: model crate not found under {repo}/fold_db/crates/model", file=sys.stderr)
        return False
    hits = _scan_rs_pattern(repo, src, MODEL_PURITY_RE)
    dep_errs = _manifest_dep_errors(manifest, "model", MODEL_ALLOWED_DEPS, "pure allowlist")
    if hits:
        print("FAIL: behavior markers in the model crate source:", file=sys.stderr)
        print("\n".join(hits), file=sys.stderr)
        print("Move the behavior to fold_db (core): pass the time, id or signer value as an argument.", file=sys.stderr)
    for err in dep_errs:
        print(err, file=sys.stderr)
    if hits or dep_errs:
        return False
    print(f"OK: lastdb_model has no behavior markers and only pure dependencies ({' '.join(MODEL_ALLOWED_DEPS)})")
    return True


def _check_reference_relay_ceiling(repo: Path) -> bool:
    src, manifest = repo / "reference_relay/src", repo / "reference_relay/Cargo.toml"
    if not src.is_dir() or not manifest.is_file():
        print(f"FAIL: reference_relay crate not found under {repo}/reference_relay", file=sys.stderr)
        return False
    hits = _scan_rs_pattern(repo, src, REFERENCE_RELAY_CLOUD_RE)
    dep_errs = _manifest_dep_errors(manifest, "reference_relay", REFERENCE_RELAY_ALLOWED_DEPS, "local ceiling allowlist")
    if hits:
        print("FAIL: cloud object-store / AWS markers in reference_relay source:", file=sys.stderr)
        print("\n".join(hits), file=sys.stderr)
    for err in dep_errs:
        print(err, file=sys.stderr)
    if hits or dep_errs:
        print(
            "reference_relay is capped to single-process local dev/CI proofs; "
            "cloud, storage, and multi-tenant backends belong in the private cloud repository.",
            file=sys.stderr,
        )
        return False
    print(f"OK: reference_relay stays within local ceiling (no cloud/AWS markers; allowlisted deps: {' '.join(REFERENCE_RELAY_ALLOWED_DEPS)})")
    return True


def main() -> int:
    argparse.ArgumentParser(description=__doc__).parse_args()
    repo = Path(__file__).resolve().parents[2]
    src_dirs = _resolve_src_dirs(repo)
    ok = _check_src_trees(_iter_src_files(src_dirs, repo), len(src_dirs))
    tracked = _tracked_files(repo)
    ok = _check_no_hardcoded_urls(repo, tracked) and ok
    ok = _check_edition_inheritance(repo, tracked) and ok
    ok = _check_schema_core_statics(repo) and ok
    ok = _check_model_purity(repo) and ok
    ok = _check_reference_relay_ceiling(repo) and ok
    from contracts_purity import check_contracts_purity
    ok = check_contracts_purity(repo) and ok
    from workflows_lint import check_workflows
    ok = check_workflows(repo) and ok
    from private_notes import check_private_notes
    ok = check_private_notes(repo, tracked) and ok
    if not ok:
        print("ERROR: one or more source lints failed", file=sys.stderr)
        return 1
    print("source lints: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
