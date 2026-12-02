"""What app CI relies on from `lastdb dev`, run against the shipped CLI on a macOS runner."""

import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from dev.processes import socket_request  # noqa: E402

NODE_FIELDS = {"name", "role", "home", "socket", "app_socket", "database", "default_database",
               "running", "ready", "build"}


def http_status(path, route):
    """The status line of a raw request: a refusal still proves the socket is served."""
    connection = http.client.HTTPConnection("localhost", timeout=10)
    connection.sock = socket.socket(socket.AF_UNIX)
    connection.sock.settimeout(10)
    connection.sock.connect(str(path))
    try:
        connection.request("GET", route)
        return connection.getresponse().status
    finally:
        connection.close()


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def facts(dev, *args):
    return json.loads(dev(*args, "--json", stdout=subprocess.PIPE).stdout)


def status_proof(dev):
    first = facts(dev, "up")
    check(first["action"] == "created", "a first up did not report created")
    check(facts(dev, "up")["action"] == "resumed", "a second up did not report resumed")
    status = facts(dev, "status")
    check(status["relay"]["kind"] == "local" and status["relay"]["url"].startswith("http://127.0.0.1:"),
          f"unexpected relay {status['relay']}")
    check(status["relay"]["running"], "the relay is not running")
    node = status["nodes"][0]
    check(set(node) == NODE_FIELDS, f"unexpected node fields {sorted(node)}")
    check(node["name"] == "owner" and node["role"] == "owner" and node["ready"] and node["running"], str(node))
    check(node["build"] and node["database"] and node["database"] == node["default_database"], str(node))
    home = Path(node["home"])
    check(home.is_dir() and home.parent == Path(status["directory"]), "the home is not inside the session")
    check(Path(node["socket"]).is_socket() and Path(node["app_socket"]).is_socket(), "a socket is missing")
    check(Path(node["socket"]) != Path(node["app_socket"]), "both sockets are the same path")
    check(socket_request(node["socket"], "/api/version"), "the owner socket does not answer")
    # The app socket serves only a named, registered app: an anonymous request is refused, not ignored.
    check(http_status(node["app_socket"], "/api/version") in range(400, 500), "the app socket did not refuse")
    return status


def main(cli):
    root = tempfile.mkdtemp(prefix="dev-session-proof-")
    os.chdir(root)

    def dev(*args, **options):
        return subprocess.run([cli, "dev", *args], text=True, check=True, **options)

    try:
        status = status_proof(dev)
        directory = Path(status["directory"])
        dev("down")
        stopped = facts(dev, "status")
        check(not stopped["nodes"][0]["running"] and not stopped["relay"]["running"], "down left a process")
        check(stopped["nodes"][0]["socket"] == status["nodes"][0]["socket"], "a stopped node lost its socket path")
        check(directory.is_dir(), "down removed the data")
        dev("up")
        dev("down", "--delete")
        check(not directory.exists(), "down --delete left the session directory")
        dev("down", "--delete")  # nothing to do is not an error
        print("status --json, resume, down and down --delete behave as documented")
    finally:
        subprocess.run([cli, "dev", "down", "--delete"], check=False)
        subprocess.run(["rmdir", root], check=False)


if __name__ == "__main__":
    main(sys.argv[1])
