"""Process and socket primitives shared by developer sessions and product workflows.

This module is also embedded into `lastdb dev` (`python3 -I -c`), so it must stay
stdlib-only: no `__file__`, no imports of `harness` or the generated contract.

Why there is no generated stdlib contract check here: `lastdb_contract` is built
from the OpenAPI snapshots at import time (`scripts/lib/lastdb_contract.py`) and
pulls in `scripts/ci/python_contract.py` plus the generated validator. That path
needs the repo on disk and cannot run inside `python3 -I -c` with no `__file__`.
Embedding the full generated module in the CLI binary would also couple every
`lastdb` release to a large regenerated Python blob. Ready checks only need
`GET /api/version` (and `dev check` uses `POST /api/apps/bind`); proof and ops
scripts that require a checked exchange call `harness.send_unix_request` /
`node.call` themselves. The `contract_use` lint allowlists this file for that
reason.
"""

import ctypes
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import time


_PROC_PIDTBSDINFO = 3
_PROC_BSDINFO_SIZE = 136
_PROC_START_OFFSET = 120
_MAX_PATH_SIZE = 4096


def owner_socket(home):
    """The owner socket inside the selected node home."""
    candidate = home / "owner.sock"
    if candidate.is_socket():
        return candidate
    raise FileNotFoundError(f"no owner socket in {home}")


def launch_process(argv, env, output, *, detached=False, stderr=None):
    return subprocess.Popen(argv, env=env, stdin=subprocess.DEVNULL, stdout=output,
                            stderr=output if stderr is None else stderr, start_new_session=detached)


def socket_request(path, route, body=None, *, headers=None, timeout=4):
    """One HTTP exchange on a node socket (stdlib only; not contract-checked — see module doc)."""
    # contract-raw: embedded lastdb dev cannot import harness/lastdb_contract
    connection = http.client.HTTPConnection("localhost", timeout=timeout)
    try:
        stream = socket.socket(socket.AF_UNIX)
        connection.sock = stream
        stream.settimeout(timeout)
        stream.connect(str(path))
        payload = None if body is None else json.dumps(body).encode()
        sent = {"Content-Type": "application/json"}
        if headers:
            sent.update(headers)
        connection.request("GET" if body is None else "POST", route, body=payload, headers=sent)
        response = connection.getresponse()
        data = response.read()
        if response.status >= 300:
            raise RuntimeError(f"{route} returned HTTP {response.status}")
        return json.loads(data) if data else {}
    finally:
        connection.close()


def socket_status(path, route, *, timeout=10):
    """The HTTP status of one exchange (stdlib only; not contract-checked — see module doc)."""
    # contract-raw: embedded lastdb dev cannot import harness/lastdb_contract
    connection = http.client.HTTPConnection("localhost", timeout=timeout)
    try:
        stream = socket.socket(socket.AF_UNIX)
        connection.sock = stream
        stream.settimeout(timeout)
        stream.connect(str(path))
        connection.request("GET", route)
        return connection.getresponse().status
    finally:
        connection.close()


def write_state(path, data):
    temporary = path.with_suffix(".new")
    with temporary.open("w", encoding="utf-8") as out:
        json.dump(data, out)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temporary, path)


def _darwin_process_identity(pid):
    try:
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        lib.proc_pidinfo.argtypes = [
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_uint64,
            ctypes.c_void_p,
            ctypes.c_int,
        ]
        lib.proc_pidinfo.restype = ctypes.c_int
        lib.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
        lib.proc_pidpath.restype = ctypes.c_int
    except OSError:
        return ""
    bsdinfo = ctypes.create_string_buffer(_PROC_BSDINFO_SIZE)
    if lib.proc_pidinfo(pid, _PROC_PIDTBSDINFO, 0, ctypes.byref(bsdinfo), ctypes.sizeof(bsdinfo)) < _PROC_BSDINFO_SIZE:
        return ""
    path_buf = ctypes.create_string_buffer(_MAX_PATH_SIZE)
    if lib.proc_pidpath(pid, path_buf, _MAX_PATH_SIZE) <= 0:
        return ""
    start_tvsec, start_tvusec = struct.unpack_from("<QQ", bsdinfo.raw, _PROC_START_OFFSET)
    exe_path = path_buf.value.decode("utf-8", "replace")
    return f"darwin:{start_tvsec}.{start_tvusec}:{exe_path}"


def _linux_process_identity(pid):
    try:
        stat_text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        rparen = stat_text.rfind(")")
        if rparen == -1:
            return ""
        fields = stat_text[rparen + 2 :].split()
        if len(fields) <= 19 or fields[0] == "Z":
            return ""
        starttime = fields[19]
        cmdline_raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return ""
    cmdline = cmdline_raw.replace(b"\x00", b" ").decode("utf-8", "replace").strip()
    return f"linux:{starttime}:{cmdline}"


def _native_process_identity(pid):
    if pid <= 0:
        return ""
    if sys.platform == "darwin":
        return _darwin_process_identity(pid)
    if Path(f"/proc/{pid}/stat").exists():
        return _linux_process_identity(pid)
    return ""


def process_identity(pid):
    """A reused PID must never select another program when stopping a session."""
    if pid <= 0:
        return ""
    try:
        result = subprocess.run(
            ["/bin/ps", "-ww", "-p", str(pid), "-o", "lstart=", "-o", "command="],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=False,
            env={"LC_ALL": "C"},
        )
        if result.returncode == 0:
            identity = result.stdout.strip()
            if identity:
                return identity
    except OSError:
        pass
    return _native_process_identity(pid)


def owned_process(directory):
    path = directory / "process.json"
    if not path.exists():
        return None
    info = json.loads(path.read_text())
    if process_identity(info["pid"]) == info["identity"]:
        return info["pid"]
    return None


def _tail_log_lines(log_path, max_lines=10, max_chars=1000):
    try:
        with log_path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - 65536))
            raw = fh.read()
    except OSError:
        return ""
    lines = [line.rstrip() for line in raw.decode("utf-8", errors="replace").splitlines() if line.strip()]
    if not lines:
        return ""
    tail = "\n".join(lines[-max_lines:])
    if len(tail) > max_chars:
        tail = "...\n" + tail[-(max_chars - 4):]
    return tail


def _startup_error(directory, reason):
    log_path = directory / "process.log"
    message = f"{directory.name} {reason}; see {log_path}"
    tail = _tail_log_lines(log_path)
    return RuntimeError(f"{message}\n{tail}" if tail else message)


def start_process(directory, argv, env, ready):
    pid = owned_process(directory)
    if pid is not None and ready():
        return
    if pid is None:
        with (directory / "process.log").open("ab") as output:
            child = launch_process(argv, env, output, detached=True)
        identity = process_identity(child.pid)
        if not identity or child.poll() is not None:
            raise _startup_error(directory, "exited")
        write_state(directory / "process.json", {"pid": child.pid, "identity": identity})
        pid = child.pid
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline and owned_process(directory) == pid:
        if ready():
            return
        time.sleep(0.15)
    raise _startup_error(directory, "did not become ready")


def stop_process(directory):
    pid = owned_process(directory)
    if pid is None:
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 60
    while owned_process(directory) == pid:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{directory.name} is still stopping (PID {pid})")
        time.sleep(0.15)


def emit_usage(cli, event, **props):
    """Report one anonymous usage event through the CLI, which owns the on/off rules and the install id.
    The CLI sends nothing when usage counts are off. This never waits and never fails the command."""
    command = [str(cli), "telemetry", "emit", event]
    for key, value in props.items():
        command += ["--prop", f"{key}={str(value).lower() if isinstance(value, bool) else value}"]
    try:
        subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL, start_new_session=True)
    except OSError:
        pass
