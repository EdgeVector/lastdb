"""Exercise database-bound app sockets and the app_bind extension on the fresh record-home node."""

import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from v1_records import contract  # noqa: E402
import record_sandbox_databases
from harness import send_unix_request
from record_runs import require

APP = "bindingproof"
WRAPPER = "launcherproof"
WRAPPER_RUN = "wrapperrun"
TARGET_RUN = "targetrun"

WRAPPER_SCRIPT = """#!/usr/bin/env python3
import os, re, socket, subprocess, sys
from pathlib import Path
home, cli, db_name = sys.argv[1:4]
assert os.environ.get("LASTDB_HOME") == home, "wrapper lost selected node home"
sock = os.environ.get("LASTDB_LAUNCHER_SOCKET_PATH", "")
ldir = os.environ.get("LASTDB_LAUNCHER_DIR", "")
assert sock and Path(sock).is_socket(), f"missing launcher socket: {sock!r}"
assert re.fullmatch(r"lastdb-launched-[0-9a-f]{32}", ldir), f"bad launcher dir: {ldir!r}"
if sys.platform == "darwin":
    try:
        (Path(home) / "identity.key").read_bytes()
        raise SystemExit("sandbox allowed reading identity.key")
    except PermissionError:
        pass
    # contract-raw: deliberate bad request — sandbox must refuse owner.sock
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        s.connect(str(Path(home) / "owner.sock"))
        raise SystemExit("sandbox allowed connecting to owner.sock")
    except PermissionError:
        pass
    finally:
        s.close()
if sys.platform != "darwin":
    (Path(home) / "owner.sock").unlink(missing_ok=True)
subprocess.run(
    [cli, "--data-dir", home, "--db", db_name, "app", "run", "targetrun", "targetrun", home, ldir],
    check=True,
)
print(ldir)
"""

# The launched target app under test speaks the socket API itself (no harness on its path).
TARGET_SCRIPT = """#!/usr/bin/env python3
import http.client, json, os, socket, sys
from pathlib import Path

class UnixConn(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost")
        self._path = path
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self._path)

def post(sock_path, route, payload):
    conn = UnixConn(sock_path)
    conn.request("POST", route, json.dumps(payload), {
        "Content-Type": "application/json",
        "X-LastDB-App": os.environ["LASTDB_APP"],
    })
    resp = conn.getresponse()
    return resp.status, json.loads(resp.read())

home, expected_ldir = sys.argv[1:3]
assert os.environ.get("LASTDB_HOME") == home, "target lost selected node home"
assert "LASTDB_LAUNCHER_SOCKET_PATH" not in os.environ, "target inherited LASTDB_LAUNCHER_SOCKET_PATH"
assert "LASTDB_LAUNCHER_DIR" not in os.environ, "target inherited LASTDB_LAUNCHER_DIR"
assert os.environ.get("LASTDB_APP") == "targetrun"
sock_path = os.environ["LASTDB_SOCKET_PATH"]
assert Path(sock_path).parent == Path("/tmp") / expected_ldir, f"bad target socket: {sock_path!r}"
if sys.platform == "darwin":
    try:
        (Path(home) / "identity.key").read_bytes()
        raise SystemExit("target sandbox allowed reading identity.key")
    except PermissionError:
        pass
    # contract-raw: deliberate bad request — sandbox must refuse owner.sock
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        s.connect(str(Path(home) / "owner.sock"))
        raise SystemExit("target sandbox allowed connecting to owner.sock")
    except PermissionError:
        pass
    finally:
        s.close()
st, wr = post(sock_path, "/app/write", {"mutations": [{
    "schema": "RecordById", "key": {"hash": "app-bind-e2e"}, "op": "create",
    "record": {"id": "app-bind-e2e", "bucket": "binding", "value": "from-launched-target"},
}]})
assert st == 200 and wr.get("written") == 1, f"target write failed: {st} {wr}"
st, rd = post(sock_path, "/app/read", {"reads": [{"kind": "key", "schema": "RecordById", "key": {"hash": "app-bind-e2e"}}]})
assert st == 200 and rd["results"][0]["records"][0]["record"]["value"] == "from-launched-target"
st, denied = post(sock_path, "/app/x/app_bind", {"app": "targetrun"})
assert st == 403 and denied["error"]["code"] == "permission_denied", f"target called app_bind: {st} {denied}"
"""


def call(socket, path, body, app=APP):
    headers = {"Content-Type": "application/json"}
    if app is not None:
        headers["X-LastDB-App"] = app
    status, raw, *_ = send_unix_request(socket, "POST", path, body, headers)
    return status, json.loads(raw)


def create(socket, value):
    item = {
        "schema": "RecordById", "key": {"hash": "app-binding"}, "op": "create",
        "record": {"id": "app-binding", "bucket": "binding", "value": value},
    }
    status, result = call(socket, "/app/write", {"mutations": [item]})
    require(status == 200 and result.get("written") == 1, f"app write failed: {result}")


def read(socket, app=APP, **extra):
    item = {"kind": "key", "schema": "RecordById", "key": {"hash": "app-binding"}, **extra}
    status, reply = call(socket, "/app/read", {"reads": [item]}, app=app)
    require(status == 200, f"app read failed: {reply}")
    return reply["results"][0]


def install_local_app(apps_root, app_id, extensions, script_text, access=None, schemas=None):
    app_dir = (apps_root / app_id).resolve()
    data_dir = app_dir / "data"
    data_dir.mkdir(parents=True, mode=0o700)
    version_dir = app_dir / "versions" / ("a" * 40)
    source_dir = version_dir / "source"
    bin_dir = source_dir / "bin"
    bin_dir.mkdir(parents=True, mode=0o700)
    script = bin_dir / app_id
    script.write_text(script_text)
    script.chmod(0o755)
    manifest = {
        "app_id": app_id, "version": "1.0.0", "app_api_version": contract.APP_API_VERSION,
        "source": f"https://github.com/example/{app_id}.git",
        "metadata": {"display_name": app_id, "description": "App of the record home binding proof."},
        "access": {"read": [], "write": [], "extensions": []},
        "install": {
            "links": [{"source": f"bin/{app_id}", "command": app_id}],
            "probe": [{"argv": ["true"]}],
        },
    }
    if schemas is not None:
        manifest["schemas"] = schemas
    (source_dir / "lastdb-app.json").write_text(json.dumps(manifest))
    receipt = {
        "version": 1, "app_id": app_id, "sha": "a" * 40, "app_version": "1.0.0", "channel": "next",
        "index": "local", "trust": "unknown", "publisher": "local",
        "consent_hash": "", "inactive": False, "installed_at_ms": 1,
        "listing": {
            "app_id": app_id, "channel": "next", "app_version": "1.0.0", "sha": "a" * 40,
            "source": manifest["source"], "api_version": contract.APP_API_VERSION, "lastdb_build": "local",
            "publisher_account": "local", "publisher_key": "", "publisher_sig": "",
            "status": "listed", "published_at": "1970-01-01T00:00:00Z",
            "access": access if access is not None else {"read": {}, "write": {}, "extensions": extensions},
            "dependencies": {},
        },
    }
    (version_dir / "lastdb-app-install.json").write_text(json.dumps(receipt))
    (app_dir / "current").symlink_to(Path("versions") / ("a" * 40), target_is_directory=True)
    return data_dir


def _exercise_app_bind_extension(node, normal, bound, base, work_id, cli):
    status, denied = call(bound, "/app/x/app_bind", {"app": APP})
    require(status == 403 and denied["error"]["code"] == "permission_denied",
            f"app_bind without extension was not refused: {status} {denied}")
    status, denied_normal = call(normal, "/app/x/app_bind", {"app": APP})
    require(status == 403 and denied_normal["error"]["code"] == "permission_denied",
            f"app_bind on apps.sock without extension was not refused: {status} {denied_normal}")

    wrapper_base = (node.root / WRAPPER / "data").resolve()
    wrapper_base.mkdir(parents=True)
    node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
        "app": WRAPPER, "data": str(wrapper_base),
        "access": {"read": [], "write": [], "extensions": ["app_bind"]},
    })
    wrapper_bound = Path(node.call("/api/apps/bind", {"app": WRAPPER})[0]["socket"])
    for hdr_app in (WRAPPER, None):
        status, err = call(wrapper_bound, "/app/x/app_bind", {"app": "no-such-app"}, app=hdr_app)
        require(status == 403 and err["error"]["code"] == "permission_denied",
                f"unregistered target app was not refused: {status} {err}")
    status, bad_dir = call(wrapper_bound, "/app/x/app_bind",
                           {"app": APP, "launcher_dir": "../escape"}, app=WRAPPER)
    require(status == 400 and bad_dir["error"]["code"] == "invalid_request",
            f"bad launcher_dir was not refused: {status} {bad_dir}")

    missing_name = f"lastdb-launched-{uuid.uuid4().hex}"
    status, missing_dir = call(wrapper_bound, "/app/x/app_bind",
                               {"app": APP, "database": "work", "launcher_dir": missing_name},
                               app=WRAPPER)
    require(status == 400 and missing_dir["error"]["code"] == "invalid_request"
            and not (Path("/tmp") / missing_name).exists(),
            f"nonexistent launcher_dir was not refused without creation: {status} {missing_dir}")

    launcher_name = f"lastdb-launched-{uuid.uuid4().hex}"
    launcher_path = Path("/tmp") / launcher_name
    launcher_path.mkdir(mode=0o700)
    status, reply = call(wrapper_bound, "/app/x/app_bind",
                         {"app": APP, "database": "work", "launcher_dir": launcher_name},
                         app=None)
    if status != 200:
        launcher_path.rmdir()
    require(status == 200, f"valid app_bind failed: {status} {reply}")
    launched_sock = Path(reply["socket"])
    require(launched_sock.parent == launcher_path and launched_sock.is_socket(),
            f"app_bind socket not inside launcher dir: {reply}")
    require(reply["data_dir"] == str(base / "databases" / work_id),
            f"app_bind data_dir mismatch: {reply}")
    require(read(launched_sock)["records"][0]["record"]["value"] == "work",
            "app_bind bound socket did not read work database")
    require(read(launched_sock, database="notes")["error"]["code"] == "permission_denied",
            "app_bind socket reached another database")

    tracked_dirs = [launched_sock.parent]
    if cli is not None:
        apps_root = (node.root / "app-bind-apps").resolve()
        apps_root.mkdir(mode=0o700)
        w_data = install_local_app(apps_root, WRAPPER_RUN, ["app_bind"], WRAPPER_SCRIPT)
        t_data = install_local_app(apps_root, TARGET_RUN, [], TARGET_SCRIPT)
        node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": WRAPPER_RUN, "data": str(w_data),
            "access": {"read": [], "write": [], "extensions": ["app_bind"]},
        })
        node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": TARGET_RUN, "data": str(t_data),
            "access": {"read": ["RecordById"], "write": ["RecordById"], "extensions": []},
        })
        env = {**os.environ, "LASTDB_APPS_ROOT": str(apps_root), "LASTDB_HOME": str(node.home)}
        owner_link = node.home / "owner.sock"
        owner_link.unlink(missing_ok=True)
        owner_link.symlink_to(node.socket)
        try:
            res = subprocess.run(
                [str(cli), "--data-dir", str(node.home), "app", "run", WRAPPER_RUN, WRAPPER_RUN,
                 str(node.home), str(cli), "work"],
                env=env, capture_output=True, text=True, timeout=60, check=False,
            )
        finally:
            owner_link.unlink(missing_ok=True)
        require(res.returncode == 0, f"app run wrapper failed: {res.stdout}\n{res.stderr}")
        tracked_dirs.append(Path("/tmp") / res.stdout.strip().splitlines()[-1])
        st, rd = call(launched_sock, "/app/read",
                      {"reads": [{"kind": "key", "schema": "RecordById", "key": {"hash": "app-bind-e2e"}}]})
        require(st == 200 and rd["results"][0]["records"][0]["record"]["value"] == "from-launched-target",
                f"target record missing in work db: {rd}")
        st, p_rd = call(normal, "/app/read",
                        {"reads": [{"kind": "key", "schema": "RecordById", "key": {"hash": "app-bind-e2e"}}]})
        require(st == 200 and p_rd["results"][0]["records"] == [],
                f"target record leaked into personal db: {p_rd}")
    node.call("/api/apps/unregister", {"app": WRAPPER})
    return tracked_dirs


def check_stopped(launcher_dirs):
    for directory in launcher_dirs or ():
        require(not Path(directory).exists(), f"launcher socket dir survived daemon stop: {directory}")


def exercise(node, cli=None):
    base = (node.root / APP / "data").resolve()
    base.mkdir(parents=True)
    access = {"read": ["RecordById"], "write": ["RecordById"], "extensions": ["changes", "databases"]}
    node.call("/api/apps/register", {"app_api_version": contract.APP_API_VERSION, "app": APP, "data": str(base), "access": access})
    normal = Path(node.socket).with_name("apps.sock")
    binding = node.call("/api/apps/bind", {"app": APP, "database": "work"})[0]
    bound = Path(binding["socket"])
    require(bound != normal and bound.is_socket(), "binding did not return a separate live socket")
    rows = node.call("/api/databases")[0]["databases"]
    work_id = next(row["id"] for row in rows if row["name"] == "work")
    require(binding["data_dir"] == str(base / "databases" / work_id), "the app data directory is not bound to the database")
    rebound = node.call("/api/apps/bind", {"app": APP, "database": work_id})[0]
    require(rebound == binding, "the database alias and ID did not reuse a binding")

    create(normal, "personal")
    create(bound, "work")
    require(read(normal)["records"][0]["record"]["value"] == "personal", "a bound write changed personal")
    require(read(bound)["records"][0]["record"]["value"] == "work", "bound read did not reach its database")
    require(read(bound, database="work")["records"][0]["record"]["value"] == "work", "matching selector was refused")
    require(read(bound, database="notes")["error"]["code"] == "permission_denied", "another database was reachable")

    status, reply = call(bound, "/app/x/databases", {"action": "list"})
    require(status == 200 and [(row["id"], row["default"]) for row in reply["databases"]] == [(work_id, True)],
            "the bound database list must name only the selected database as default")
    status, reply = call(bound, "/app/read", {"reads": [{"kind": "key", "schema": "RecordByBucket", "key": {"hash": "app-binding"}}]})
    require(status == 200 and reply["results"][0]["error"]["code"] == "permission_denied",
            "bound socket widened the app grant")

    tracked_dirs = _exercise_app_bind_extension(node, normal, bound, base, work_id, cli)
    if cli is not None:
        record_sandbox_databases.exercise(node, cli, work_id, install_local_app)

    node.call("/api/apps/unregister", {"app": APP})
    status, _ = call(bound, "/app/read", {"reads": [{"kind": "key", "schema": "RecordById", "key": {"hash": "app-binding"}}]})
    require(status == 403, "bound app socket kept a revoked grant")
    print("App database binding & app_bind extension: independent records, scoped listing, launcher isolation, and preserved grants passed", flush=True)
    return tracked_dirs
