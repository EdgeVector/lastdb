#!/usr/bin/env python3
"""Strict purity linter for canonical contract crates under `contracts/*`.

Enforces:
- No I/O, network, process, thread, clock, env, randomness, stdout/stderr, or global statics
  in library sources (only top-level `src/bin/` generator binaries are exempt from print/args).
- No `build.rs`, `[dev-dependencies]`, or `[build-dependencies]`.
- Per-crate normal dependency allowlist across `[dependencies]` and `[target.*.dependencies]`,
  checking both Cargo dep keys and renamed `package = "..."` targets.
- When `schemars` is present, it MUST be `optional = true` and MUST NOT be enabled by `[features].default`.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

CONTRACTS_PURITY_RE = re.compile(
    r"\btokio\b|\bfutures\b|\breqwest\b"
    r"|std::(?:fs|net|env|process|thread)\b"
    r"|std::\{[^}]*\b(?:fs|net|env|process|thread)\b"
    r"|std::os::unix::net\b|std::io::(?:stdin|stdout|stderr)\b"
    r"|\benv::var(?:_os)?\b|\benv::vars(?:_os)?\b"
    r"|(?:SystemTime|Instant|Utc|Local)::now|\bunix_nanos\b"
    r"|new_v4|\brand::|thread_rng|OsRng|getrandom"
    r"|OnceLock|LazyLock|OnceCell|lazy_static|static mut|task_local|thread_local"
    r"|^\s*(?:pub(?:\([^)]*\))?\s+)?static\s+[A-Za-z_]"
    r"|\btracing::|\blog::(?:trace|debug|info|warn|error|log)!|\bprintln!|\beprintln!|\bdbg!"
)

# Per-crate allowlist of pure dependencies (normal deps + optional schema deps).
CRATE_ALLOWED_DEPS: dict[str, frozenset[str]] = {
    "disk_format": frozenset({"schemars", "serde", "serde_json"}),
    "exemem_cloud_api": frozenset({"schemars", "serde", "serde_json"}),
    "lastdb_api": frozenset({"schemars", "serde", "serde_json"}),
    "mutation_log": frozenset({"app_identity_crypto", "base64", "schemars", "serde", "sha2", "thiserror"}),
    "relay_protocol": frozenset({"app_identity_crypto", "base64", "mutation_log", "schemars", "serde", "serde_json", "sha2", "url"}),
}
DEFAULT_ALLOWED_DEPS = frozenset({"base64", "schemars", "serde", "serde_json", "sha2", "thiserror"})


def _is_top_level_bin(path: Path, src_dir: Path) -> bool:
    rel_parts = path.relative_to(src_dir).parts
    return len(rel_parts) >= 2 and rel_parts[0] == "bin"


def _check_manifest_deps(repo: Path, crate: Path) -> list[str]:
    errors: list[str] = []
    manifest_path = crate / "Cargo.toml"
    rel = manifest_path.relative_to(repo).as_posix()
    data = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    allowed = CRATE_ALLOWED_DEPS.get(crate.name, DEFAULT_ALLOWED_DEPS)

    if (crate / "build.rs").exists():
        errors.append(f"{rel}: pure contract crate must not have build.rs")

    tables = [data, *(t for t in data.get("target", {}).values() if isinstance(t, dict))]
    for tbl in tables:
        for section, kind in (
            ("dependencies", "normal"),
            ("dev-dependencies", "dev"),
            ("dev_dependencies", "dev"),
            ("build-dependencies", "build"),
            ("build_dependencies", "build"),
        ):
            for key, spec in (tbl.get(section) or {}).items():
                pkg = spec.get("package", key) if isinstance(spec, dict) else key
                if kind != "normal":
                    errors.append(f"{rel}: forbids {kind} dependency '{key}' (package '{pkg}')")
                elif key not in allowed or pkg not in allowed:
                    errors.append(
                        f"{rel}: dependency '{key}' (package '{pkg}') is outside pure allowlist "
                        f"({', '.join(sorted(allowed))})"
                    )
                if pkg in ("schemars", "url") and kind == "normal":
                    if not (isinstance(spec, dict) and spec.get("optional") is True):
                        errors.append(
                            f"{rel}: {pkg} must be optional = true (gated behind an explicit feature)"
                        )

    default_features = (data.get("features") or {}).get("default") or []
    forbidden_defaults = ("schema", "schemars", "dep:schemars", "presigned", "url", "dep:url")
    if any(f in forbidden_defaults for f in default_features):
        errors.append(
            f"{rel}: default features must not enable optional schema/url deps ({default_features!r})"
        )
    return errors


def check_contracts_purity(repo: Path) -> bool:
    contracts = repo / "contracts"
    if not contracts.is_dir():
        return True
    crates = sorted(p for p in contracts.iterdir() if (p / "Cargo.toml").is_file() and (p / "src").is_dir())
    hits: list[str] = []
    dep_errors: list[str] = []
    for crate in crates:
        src = crate / "src"
        for path in sorted(src.rglob("*.rs")):
            if _is_top_level_bin(path, src):
                continue
            for idx, line in enumerate(path.read_text("utf-8", "replace").splitlines(), 1):
                if not line.lstrip().startswith("//") and CONTRACTS_PURITY_RE.search(line):
                    hits.append(f"{path.relative_to(repo).as_posix()}:{idx}:{line}")
        dep_errors.extend(_check_manifest_deps(repo, crate))

    if hits or dep_errors:
        print("FAIL: impurity in contracts/ crate(s):", file=sys.stderr)
        print("\n".join([*hits, *dep_errors]), file=sys.stderr)
        return False
    print(f"OK: contracts/ ({len(crates)} crate(s)) is pure (allowlisted deps, optional schemars, no I/O/clock/statics)")
    return True
