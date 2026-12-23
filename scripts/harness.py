"""Shared stdlib harness helpers for LastDB CI operations, benchmarks, and release probes."""

from __future__ import annotations

import argparse
import ast
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
FORMAT = "contracts/disk_format/src/versions.rs"
LAYOUT = "contracts/disk_format/src/layout.rs"
CHUNK_BYTES = 1024 * 1024


def source_constant(path, name):
    source = (ROOT / path).read_text(encoding="utf-8")
    pattern = r'\bconst\s+' + re.escape(name) + r'\s*:[^=]+?=\s*(b?"(?:\\.|[^"\\])*"|[0-9]+)\s*;'
    matches = re.findall(pattern, source)
    if len(matches) != 1:
        raise ValueError(f"expected one authoritative {name} in {path}")
    return ast.literal_eval(matches[0])


HOME_FORMAT = source_constant(FORMAT, "HOME_FORMAT")
HOME_MIN_READER = source_constant(FORMAT, "HOME_MIN_READER")
HOME_FORMAT_BYTES = source_constant(FORMAT, "HOME_FORMAT_BYTES")
ACCEPTED_HOME_FORMAT_BYTES = source_constant(FORMAT, "ACCEPTED_HOME_FORMAT_BYTES")
HOME_FORMAT_FILE = source_constant(LAYOUT, "HOME_FORMAT_FILE")
CREDENTIALS_FILE = source_constant(LAYOUT, "CLOUD_CREDENTIALS_FILE")


def read_home_marker(data):
    """`(writer, min_reader)` of a home marker (`disk_format::versions::read_home_marker`), or None.

    The marker is `writer=<n>` and `min_reader=<n>`, one line each, then `name=value` lines that a
    reader ignores. A build of home format F opens the home when F >= min_reader.
    """
    match = re.fullmatch(rb"writer=(0|[1-9][0-9]*)\nmin_reader=(0|[1-9][0-9]*)\n((?:[^\n=]+=[^\n]*\n)*)", data)
    if match is None:
        return None
    writer, min_reader = int(match.group(1)), int(match.group(2))
    if min_reader > writer or writer > 0xFFFFFFFF:
        return None
    return writer, min_reader


def parse_accepted_home(stdout: bytes):
    """`(format, min_reader)` from `lastdbd --accepted-home-format` stdout, or None.

    Current builds print `format=<n>` then `min_reader=<n>`. Builds that print only the
    format line treat `min_reader` as `format`. Pre-33 builds print `format=<n>` plus
    `home=` / `cas=` lines; those are format-only (`min_reader` equals `format`).
    """
    try:
        text = stdout.decode("ascii").rstrip("\n")
    except UnicodeDecodeError:
        return None
    lines = text.split("\n")
    if not lines:
        return None

    def keyed(line: str, key: str):
        if not line.startswith(f"{key}="):
            return None
        digits = line[len(key) + 1 :]
        if not digits or digits.startswith("0") or not digits.isdigit():
            return None
        return int(digits)

    fmt = keyed(lines[0], "format")
    if fmt is None:
        return None
    rest = lines[1:]
    if not rest:
        return fmt, fmt
    if rest[0].startswith("min_reader="):
        min_reader = keyed(rest[0], "min_reader")
        if min_reader is None or min_reader == 0 or min_reader > fmt or len(rest) != 1:
            return None
        return fmt, min_reader
    # Legacy multi-line marker (format 16 and earlier): name=value lines after format=.
    if all("=" in line and not line.startswith("min_reader=") for line in rest):
        return fmt, fmt
    return None


if read_home_marker(HOME_FORMAT_BYTES) != (HOME_FORMAT, HOME_MIN_READER):
    raise ValueError("the authoritative home format and the home marker disagree")
if ACCEPTED_HOME_FORMAT_BYTES != f"format={HOME_FORMAT}\n".encode():
    raise ValueError("the authoritative home format and --accepted-home-format disagree")
if parse_accepted_home(ACCEPTED_HOME_FORMAT_BYTES + f"min_reader={HOME_MIN_READER}\n".encode()) != (
    HOME_FORMAT,
    HOME_MIN_READER,
):
    raise ValueError("the authoritative home format and published min_reader disagree")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Refuse HTTP redirects via HTTPError (default) or a caller-provided exception."""

    def __init__(self, error=None):
        self.error = error

    def redirect_request(self, *_args, **_kwargs):
        if self.error is None:
            return None
        raise self.error() if callable(self.error) else self.error


class UnixConnection(http.client.HTTPConnection):
    """HTTP/1.1 client connection over an AF_UNIX stream socket."""

    def __init__(self, path, timeout=30):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.path))


class JoinedRequest(UnixConnection):
    """Collect the HTTP library's small fixed-size request and send it in one socket call."""

    def request(self, *args, **kwargs):
        parts = []
        self._parts = parts
        try:
            super().request(*args, **kwargs)
        finally:
            self._parts = None
        super().send(b"".join(parts))

    def send(self, data):
        if self._parts is None:
            return super().send(data)
        self._parts.append(data)


def send_unix_request(socket_path, method, path, body=None, headers=None, *, timeout=30, max_bytes=None,
                      contract_check=True, unchecked=False, clock=None, joined=False):
    """One HTTP exchange over a node socket: (status, raw, headers, elapsed_ms, request_bytes).

    Every exchange is checked against scripts/lib/lastdb_contract.py: the
    request and the reply. unchecked=True is the one path for a request that
    breaks the contract on purpose (a proof that the node refuses it): the
    request is not checked, and the reply must be an error status with a
    contract ErrorEnvelope. A caller that checks the exchange itself passes
    contract_check=False.
    """
    payload = body
    if payload is not None and not isinstance(payload, (bytes, bytearray)):
        payload = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    checked = None
    if contract_check and not unchecked:
        checked = _contract().check_outgoing(method, path, payload, headers)
    client = JoinedRequest if joined and payload and len(payload) <= 16384 else UnixConnection
    connection = client(socket_path, timeout=timeout)
    if clock is not None:
        clock.update(cpu_before=time.thread_time_ns(), start_us=time.time_ns() // 1000)
    started = time.perf_counter_ns()
    try:
        connection.request(method, path, payload, headers or {})
        if clock is not None:
            clock["sent_us"] = time.time_ns() // 1000
        response = connection.getresponse()
        raw = response.read() if max_bytes is None else response.read(max_bytes + 1)
        elapsed_ms = (time.perf_counter_ns() - started) / 1e6
        if clock is not None:
            clock.update(end_us=time.time_ns() // 1000, cpu_ns=time.thread_time_ns() - clock.pop("cpu_before"))
        reply_headers = {k.lower(): v for k, v in response.getheaders()}
    finally:
        connection.close()
    if unchecked:
        _contract().check_refusal(method, path, response.status, raw)
    elif checked is not None:
        if max_bytes is not None and len(raw) > max_bytes:
            raise _contract().ContractError(f"{method} {path}: reply exceeds {max_bytes} bytes")
        operation_id, decoded = checked
        _contract().decode_reply(operation_id, decoded, response.status, raw)
    return response.status, raw, reply_headers, elapsed_ms, len(payload or b"")


def node_key(owner_socket):
    """This node's public key: `signer` of the mailbox identity, read on the owner socket."""
    status, raw, *_ = send_unix_request(owner_socket, "POST", "/app/x/mailbox", {"action": "identity"},
                                        {"Content-Type": "application/json"})
    key = (json.loads(raw) if raw else {}).get("signer")
    if status != 200 or not isinstance(key, str) or len(key) != 64 or set(key) - set("0123456789abcdef"):
        raise RuntimeError(f"mailbox identity gave no node key: HTTP {status} {raw[:200]!r}")
    return key


def _contract():
    lib = str(ROOT / "scripts" / "lib")
    if lib not in sys.path:
        sys.path.insert(0, lib)
    import lastdb_contract

    return lastdb_contract


def app_api_version():
    """`APP_API_VERSION` of this checkout, from its contract snapshot."""
    value = _contract().APP_API_VERSION
    if type(value) is not int or value <= 0:
        raise ValueError("The contract snapshot names no app API version")
    return value


def marker_format(marker):
    """The writer format of a home marker read as text, or None."""
    if marker is None:
        return None
    read = read_home_marker(marker.encode())
    return None if read is None else read[0]


def read_shutdown_receipt(home):
    receipt_path = home / ".shutdown_flush_ready"
    return json.loads(receipt_path.read_text(encoding="utf-8")) if receipt_path.is_file() else None


def verify_shutdown_receipt(receipt, pid, start_ts=None):
    if not isinstance(receipt, dict) or receipt.get("pid") != pid or receipt.get("flush_ok") is not True:
        return False
    if "version" in receipt and receipt.get("version") != 1:
        return False
    return start_ts is None or receipt.get("start_ts") == start_ts


def stop_process(process, *, timeout=45, kill_timeout=10, crash=False):
    forced = False
    if process.poll() is None:
        process.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            forced = True
            process.kill()
            process.wait(timeout=kill_timeout)
    return forced


def poll_until(timeout_seconds, step, *, interval=0.05, timeout_error="timed out"):
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        result = step()
        if result:
            return result
        time.sleep(interval)
    if callable(timeout_error):
        raise timeout_error()
    raise timeout_error if isinstance(timeout_error, BaseException) else RuntimeError(timeout_error)


def append_step_summary(text):
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as stream:
            stream.write(text)


def summary_line(line, *, echo=True):
    if echo:
        print(line, flush=True)
    append_step_summary(line + "\n")


def file_sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


def save_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def write_private(path, payload):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())


def clean_local_cargo_packages(
    target,
    *,
    profile,
    source=None,
    environment=None,
    exact_target=None,
    verify_binaries=(),
):
    """Remove local workspace and vendored path-package outputs from a CI Cargo target."""
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise ValueError("CI Cargo dependency preparation runs only in CI")
    target = Path(target)
    runner_temp = Path(os.environ["RUNNER_TEMP"]).resolve()
    if exact_target is not None:
        if target.is_symlink() or target.resolve() != Path(exact_target).resolve():
            raise ValueError("CodeQL Cargo output must use its isolated runner directory")
    elif target.is_symlink() or target.resolve().parent != runner_temp:
        raise ValueError("The dependency target must stay in this runner's temporary directory")
    if not target.exists():
        return {"target_preexisted": False, "cleaned_path_packages": [], "clean_seconds": 0}
    started = time.monotonic()
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--locked", "--format-version", "1"],
            cwd=source,
            env=environment,
            text=True,
            timeout=120,
        )
    )
    packages = [pkg for pkg in metadata["packages"] if pkg["source"] is None]
    if not any(pkg["name"] == "lastdb_node" for pkg in packages):
        raise ValueError("The dependency target has no identified LastDB package to rebuild")
    # Include vendored path dependencies, even when they are not workspace members.
    # cargo clean ignores a package-id url and version. The package name is the clean key.
    command = ["cargo", "clean", "--profile", profile, "--locked"]
    seen = set()
    for pkg in packages:
        name = pkg["name"]
        if name not in seen:
            seen.add(name)
            command.extend(("--package", name))
    subprocess.run(command, cwd=source, env=environment, check=True, timeout=120)
    for name in verify_binaries:
        binary = target / profile / name
        if binary.exists() or binary.is_symlink():
            raise ValueError("A previous workspace executable survived dependency preparation")
    return {
        "target_preexisted": True,
        "cleaned_path_packages": sorted(pkg["name"] for pkg in packages),
        "clean_seconds": round(time.monotonic() - started, 3),
    }


def _main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("clean-local-packages", help="Clean local Cargo package outputs for CodeQL")
    parser.parse_args()
    target = Path(os.environ["CARGO_TARGET_DIR"])
    exact = Path(os.environ["RUNNER_TEMP"]).resolve() / "codeql-rust-target"
    result = clean_local_cargo_packages(target, profile="dev", exact_target=exact)
    if not result["target_preexisted"]:
        print("No previous CodeQL Cargo target; extraction prepares fresh dependencies")
    else:
        print(f"Removed outputs for {len(set(result['cleaned_path_packages']))} local packages; external dependencies remain")


__all__ = [
    "ACCEPTED_HOME_FORMAT_BYTES", "CREDENTIALS_FILE", "FORMAT", "HOME_FORMAT", "HOME_FORMAT_BYTES", "HOME_FORMAT_FILE",
    "HOME_MIN_READER", "parse_accepted_home", "read_home_marker", "LAYOUT", "NoRedirect",
    "UnixConnection", "append_step_summary",
    "clean_local_cargo_packages", "file_sha256",
    "marker_format", "poll_until", "read_shutdown_receipt",
    "save_json", "send_unix_request", "source_constant",
    "stop_process", "summary_line", "verify_shutdown_receipt", "write_private",
]

if __name__ == "__main__":
    _main()
