"""Failure reporting for the live DEV Direct Sync proof (redacted, basename-only)."""
from __future__ import annotations

from pathlib import Path
import re

# Basenames that belong to this proof or its harness. Prefer these for failure_location.
_PROJECT = frozenset({
    "direct_sync_dev_proof.py", "direct_sync_dev_journeys.py", "direct_sync_dev_nodes.py",
    "direct_sync_dev_report.py", "shared_proof_relay.py", "harness.py", "node.py",
    "v1_records.py", "record_runs.py",
})
_SAFE_NAME = re.compile(r"[A-Za-z0-9_.-]+")
_SAFE_FUNC = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_LAMBDA = re.compile(r"<([A-Za-z0-9_]+)>")
_LOG_TAIL = 24
_LINE_CAP = 300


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


def _sanitize_frame(filename, func, line):
    name = Path(filename or "").name
    if not _SAFE_NAME.fullmatch(name or ""):
        name = "unknown"
    if _SAFE_FUNC.fullmatch(func or ""):
        pass
    elif match := _LAMBDA.fullmatch(func or ""):
        func = match.group(1)
    else:
        func = "unknown"
    if not isinstance(line, int) or line < 1 or line > 1_000_000:
        return None
    return f"{name}:{line} in {func}"


def failure_report(error):
    """Basename-only stack and the innermost project frame (else the leaf)."""
    tb = getattr(error, "__traceback__", None)
    if tb is None:
        return None, None
    stack, project = [], None
    while tb is not None:
        code = tb.tb_frame.f_code
        label = _sanitize_frame(code.co_filename, code.co_name or "", tb.tb_lineno)
        if label is not None:
            stack.append(label)
            if Path(code.co_filename).name in _PROJECT:
                project = label
        tb = tb.tb_next
    if not stack:
        return None, None
    return project or stack[-1], stack


def _log_tail(node):
    handle = node.node.log
    if handle is not None:
        try:
            handle.flush()
        except OSError:
            pass
    path = node.out / "node.log"
    if not path.is_file():
        return []
    try:
        lines = path.read_text(errors="replace").splitlines()
    except OSError:
        return []
    return lines[-_LOG_TAIL:]


def daemon_snapshot(node, proof):
    """Returncode if the daemon already exited, failure reasons, and a redacted log tail."""
    process = node.node.process
    code = process.poll() if process is not None else None
    # Flush before both readers so a still-open node.log handle is up to date.
    try:
        tail = _log_tail(node)
    except Exception as error:  # noqa: BLE001 still report what we can
        tail = [f"log unreadable ({type(error).__name__})"]
    try:
        messages = list(node.failures())
    except Exception as error:  # noqa: BLE001 still report what we can
        messages = [f"unreadable ({type(error).__name__})"]
    return {
        "returncode": code,
        "failures": [redact(line, proof)[:_LINE_CAP] for line in messages],
        "log_tail": [redact(line, proof)[:_LINE_CAP] for line in tail],
    }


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
