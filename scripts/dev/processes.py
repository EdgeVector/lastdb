"""Process and socket primitives shared by developer sessions and product workflows."""

import http.client
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time


def owner_socket(home):
    """Resolve only inside the selected node home, including older disk layouts."""
    for candidate in (home / "folddb.sock", home / "data/folddb.sock"):
        if candidate.is_socket():
            return candidate
    raise FileNotFoundError(f"no owner socket in {home}")


def launch_process(argv, env, output, *, detached=False, stderr=None):
    return subprocess.Popen(argv, env=env, stdin=subprocess.DEVNULL, stdout=output,
                            stderr=output if stderr is None else stderr, start_new_session=detached)


def socket_request(path, route, body=None):
    connection = http.client.HTTPConnection("localhost", timeout=4)
    try:
        stream = socket.socket(socket.AF_UNIX)
        connection.sock = stream
        stream.settimeout(4)
        stream.connect(str(path))
        payload = None if body is None else json.dumps(body).encode()
        connection.request("GET" if body is None else "POST", route, body=payload,
                           headers={"Content-Type": "application/json"})
        response = connection.getresponse()
        data = response.read()
        if response.status >= 300:
            raise RuntimeError(f"{route} returned HTTP {response.status}")
        return json.loads(data) if data else {}
    finally:
        connection.close()


def write_state(path, data):
    temporary = path.with_suffix(".new")
    with temporary.open("w", encoding="utf-8") as out:
        json.dump(data, out)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temporary, path)


def process_identity(pid):
    """A reused PID must never select another program when stopping a session."""
    result = subprocess.run(["/bin/ps", "-ww", "-p", str(pid), "-o", "lstart=", "-o", "command="],
                            stdout=subprocess.PIPE, text=True, check=False, env={"LC_ALL": "C"})
    return result.stdout.strip() if result.returncode == 0 else ""


def owned_process(directory):
    path = directory / "process.json"
    if not path.exists():
        return None
    info = json.loads(path.read_text())
    if process_identity(info["pid"]) == info["identity"]:
        return info["pid"]
    return None


def start_process(directory, argv, env, ready):
    pid = owned_process(directory)
    if pid is not None and ready():
        return
    if pid is None:
        with (directory / "process.log").open("ab") as output:
            child = launch_process(argv, env, output, detached=True)
        identity = process_identity(child.pid)
        if not identity or child.poll() is not None:
            raise RuntimeError(f"{directory.name} exited; see {directory / 'process.log'}")
        write_state(directory / "process.json", {"pid": child.pid, "identity": identity})
        pid = child.pid
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline and owned_process(directory) == pid:
        if ready():
            return
        time.sleep(0.15)
    raise RuntimeError(f"{directory.name} did not become ready; see {directory / 'process.log'}")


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
