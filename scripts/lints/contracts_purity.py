#!/usr/bin/env python3
"""Strict purity linter for canonical contract crates under `contracts/*` and `app_identity_crypto`.

Enforces:
- No I/O, network, process, thread, clock, env, randomness, stdout/stderr, or global statics
  in library sources (including multiline `use std::{ ... }` blocks and `#[path = "..."]`
  escapes into `src/bin/`). Only top-level `src/bin/` generator binaries are exempt.
- No `build.rs`, `[package] build = "..."`, `[dev-dependencies]`, or `[build-dependencies]`.
- Per-crate normal dependency allowlist across `[dependencies]` and `[target.*.dependencies]`,
  checking both Cargo dep keys and renamed `package = "..."` targets.
- `schemars` and `url` MUST be `optional = true` and MUST NOT be enabled directly or transitively
  by `[features].default`.
- Keep registry and JSON dependencies optional and out of lower-level signing consumers.
- Every canonical contract crate (plus `app_identity_crypto`) MUST have a `clippy.toml` and be
  enforced with `-F clippy::disallowed_methods` in `.github/workflows/ci-required.yml`.
"""

from __future__ import annotations

import re
import sys
from python_guard import require_python_311

require_python_311(__file__)
import tomllib  # noqa: E402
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
    r"|(?:^|\])\s*(?:pub(?:\([^)]*\))?\s+)?static\s+[A-Za-z_]"
    r"|\btracing::|\blog::(?:trace|debug|info|warn|error|log)!|\bprintln!|\beprintln!|\bdbg!"
)
MULTILINE_STD_USE_RE = re.compile(r"\bstd::\{[^}]*\}", re.S)
PATH_ATTR_RE = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')

CRATE_ALLOWED_DEPS: dict[str, frozenset[str]] = {
    "disk_format": frozenset({"schemars", "serde", "serde_json"}),
    "encrypted_mailbox": frozenset({"app_identity_crypto", "base64", "mailbox_limits", "mutation_log", "serde", "serde_json", "sha2", "subtle", "thiserror", "zeroize"}),
    "lastdb_cloud_api": frozenset({"mailbox_limits", "openapi_emit", "schemars", "serde", "serde_json", "usage_events"}),
    "mailbox_limits": frozenset(),
    "lastdb_api": frozenset({"schemars", "serde", "serde_json"}),
    "lastdb_api_openapi": frozenset({"lastdb_api", "lastdb_cloud_api", "openapi_emit", "portable_formats", "schemars", "serde_json"}),
    "mutation_log": frozenset({"app_identity_crypto", "base64", "schemars", "serde", "serde_json", "sha2", "thiserror"}),
    "openapi_emit": frozenset({"serde_json"}),
    "portable_formats": frozenset({"app_identity_crypto", "base64", "bip39", "schemars", "serde", "serde_json", "sha2", "thiserror", "unified_crypto", "zeroize"}),
    "relay_protocol": frozenset({"app_identity_crypto", "base64", "mutation_log", "openapi_emit", "schemars", "serde", "serde_json", "sha2", "unified_crypto", "url"}),
    "app_identity_crypto": frozenset({"base64", "ed25519-dalek", "lastdb_api", "lastdb_cloud_api", "json-canon", "node-semver", "serde", "serde_json", "sha2", "thiserror"}),
    "usage_events": frozenset({"schemars", "serde", "serde_json"}),
    "unified_crypto": frozenset({"aes-gcm", "app_identity_crypto", "hkdf", "serde_json", "sha2", "thiserror", "x25519-dalek", "zeroize"}),
}
DEFAULT_ALLOWED_DEPS = frozenset({"base64", "schemars", "serde", "serde_json", "sha2", "thiserror"})
FORBIDDEN_DEFAULT_TOKENS = ("schema", "schemars", "dep:schemars", "presigned", "url", "dep:url")


def _is_top_level_bin(path: Path, src_dir: Path) -> bool:
    rel_parts = path.relative_to(src_dir).parts
    return len(rel_parts) >= 2 and rel_parts[0] == "bin"


def _strip_line_comments(text: str) -> str:
    return "\n".join(line.split("//", 1)[0] for line in text.splitlines())


def _transitive_default_features(features: dict) -> set[str]:
    seen: set[str] = set()
    queue = list(features.get("default") or [])
    while queue:
        item = queue.pop()
        if not isinstance(item, str) or item in seen:
            continue
        seen.add(item)
        nested = features.get(item)
        if isinstance(nested, list):
            queue.extend(nested)
    return seen


def _check_source_file(repo: Path, path: Path) -> list[str]:
    hits: list[str] = []
    rel = path.relative_to(repo).as_posix()
    raw = path.read_text("utf-8", "replace")
    stripped = _strip_line_comments(raw)
    for idx, line in enumerate(stripped.splitlines(), 1):
        if CONTRACTS_PURITY_RE.search(line):
            hits.append(f"{rel}:{idx}:{line.strip()}")
    for match in MULTILINE_STD_USE_RE.finditer(stripped):
        block = " ".join(match.group(0).split())
        if CONTRACTS_PURITY_RE.search(block):
            line_no = stripped.count("\n", 0, match.start()) + 1
            hits.append(f"{rel}:{line_no}: multiline impure std import: {block}")
    for match in PATH_ATTR_RE.finditer(stripped):
        target = match.group(1)
        if "bin/" in target or target.startswith(("..", "/")) or Path(target).is_absolute():
            line_no = stripped.count("\n", 0, match.start()) + 1
            hits.append(f"{rel}:{line_no}: forbidden #[path = {target!r}] in pure contract lib")
    return hits


# Cargo unifies dependency features across packages in one invocation. Check
# the declaring manifests too, including defaults inherited from the workspace.
CRYPTO_JSON = {"json-canon", "serde_json"}
CRYPTO_REGISTRY = {"lastdb_api", "lastdb_cloud_api", "node-semver", "serde"}


def _crypto_features(rel: str, data: dict) -> list[str]:
    features = data.get("features", {})
    errors = []
    if features.get("default") or set(features.get("jcs", [])) != {"dep:" + dep for dep in CRYPTO_JSON}:
        errors.append(f"{rel}: keep signing independent and restrict jcs to canonical JSON")
    registry = {"jcs"} | {"dep:" + dep for dep in CRYPTO_REGISTRY}
    if set(features.get("registry", [])) != registry:
        errors.append(f"{rel}: registry must opt into jcs and the registry dependencies")
    return errors


def _crypto_consumer(repo: Path, manifest: Path, data: dict) -> list[str]:
    rel = manifest.relative_to(repo).as_posix()
    allowed = {"jcs"} if manifest.parent.name in ("encrypted_mailbox", "portable_formats") else set()
    errors = []
    for table in [data, *data.get("target", {}).values()]:
        for key, spec in table.get("dependencies", {}).items():
            if not isinstance(spec, dict) or spec.get("package", key) != "app_identity_crypto":
                continue
            if set(spec.get("features", [])) - allowed:
                errors.append(f"{rel}: unexpected app_identity_crypto features on {key}")
            for values in data.get("features", {}).values():
                for value in values:
                    dep, sep, feature = value.partition("/")
                    if sep and dep.rstrip("?") == key and feature not in allowed:
                        errors.append(f"{rel}: cannot forward {value}")
    return errors


def _check_crypto_consumers(repo: Path) -> list[str]:
    root = tomllib.loads((repo / "Cargo.toml").read_text(encoding="utf-8"))
    errors = _crypto_consumer(repo, repo / "Cargo.toml", root["workspace"])
    for name in ("reference_relay", "relay_probe"):
        path = repo / name / "Cargo.toml"
        errors.extend(_crypto_consumer(repo, path, tomllib.loads(path.read_text(encoding="utf-8"))))
    return errors


def _check_manifest_deps(repo: Path, crate: Path) -> list[str]:
    errors: list[str] = []
    manifest_path = crate / "Cargo.toml"
    rel = manifest_path.relative_to(repo).as_posix()
    data = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    allowed = CRATE_ALLOWED_DEPS.get(crate.name, DEFAULT_ALLOWED_DEPS)
    optional = {"schemars", "url"}
    if crate.name == "app_identity_crypto":
        errors.extend(_crypto_features(rel, data))
        optional |= CRYPTO_JSON | CRYPTO_REGISTRY
    else:
        errors.extend(_crypto_consumer(repo, manifest_path, data))

    pkg_build = (data.get("package") or {}).get("build")
    if (crate / "build.rs").exists() or (pkg_build is not None and pkg_build is not False):
        errors.append(f"{rel}: pure contract crate must not have build.rs or package.build")
    if not (crate / "clippy.toml").is_file():
        errors.append(f"{rel}: pure contract crate must have a crate-local clippy.toml")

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
                if pkg in optional and kind == "normal":
                    if not (isinstance(spec, dict) and spec.get("optional") is True):
                        errors.append(
                            f"{rel}: {pkg} must be optional = true (gated behind an explicit feature)"
                        )

    default_closure = _transitive_default_features(data.get("features") or {})
    bad_defaults = sorted(
        f for f in default_closure
        if f in FORBIDDEN_DEFAULT_TOKENS or f.endswith("/schema") or f.endswith("/presigned")
    )
    if bad_defaults:
        errors.append(f"{rel}: default features must not enable optional schema/url deps ({bad_defaults!r})")
    return errors


def _check_ci_clippy_coverage(repo: Path, crates: list[Path]) -> list[str]:
    ci_file = repo / ".github/workflows/ci-required.yml"
    if not ci_file.is_file():
        return []
    text = ci_file.read_text(encoding="utf-8")
    errors: list[str] = []
    if "-F clippy::disallowed_methods" not in text or "-F clippy::disallowed_types" not in text:
        errors.append(".github/workflows/ci-required.yml: contract Clippy must use -F clippy::disallowed_{methods,types}")
    for crate in crates:
        if f"-p {crate.name}" not in text:
            errors.append(f".github/workflows/ci-required.yml: pure crate {crate.name!r} missing from Clippy check")
    return errors


def check_contracts_purity(repo: Path) -> bool:
    contracts = repo / "contracts"
    if not contracts.is_dir():
        return True
    crates = sorted(p for p in contracts.iterdir() if (p / "Cargo.toml").is_file() and (p / "src").is_dir())
    for extra in ("app_identity_crypto",):
        crate = repo / extra
        if (crate / "Cargo.toml").is_file() and (crate / "src").is_dir():
            crates.append(crate)

    hits: list[str] = []
    dep_errors = _check_crypto_consumers(repo)
    for crate in crates:
        src = crate / "src"
        for path in sorted(src.rglob("*.rs")):
            if _is_top_level_bin(path, src):
                continue
            hits.extend(_check_source_file(repo, path))
        dep_errors.extend(_check_manifest_deps(repo, crate))
    dep_errors.extend(_check_ci_clippy_coverage(repo, crates))

    if hits or dep_errors:
        print("FAIL: impurity in pure contract crate(s):", file=sys.stderr)
        print("\n".join([*hits, *dep_errors]), file=sys.stderr)
        return False
    print(f"OK: {len(crates)} pure crate(s) verified (contracts/* + app_identity_crypto: clippy.toml, allowlisted deps, optional schema/url, no I/O/clock/statics)")
    return True


if __name__ == "__main__":
    sys.exit(0 if check_contracts_purity(Path(__file__).resolve().parents[2]) else 1)
