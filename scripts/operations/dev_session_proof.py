"""What app CI relies on from `lastdb dev`, run against the shipped CLI on a macOS runner."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from harness import send_unix_request  # noqa: E402
from v1_records import contract  # noqa: E402

NODE_FIELDS = set(contract.SCHEMAS["DevSessionNodeJson"]["properties"])


def socket_request(path, route, body=None):
    """One contract-checked exchange on a node socket."""
    method = "GET" if body is None else "POST"
    status, raw, _, _, _ = send_unix_request(path, method, route, body, timeout=10)
    if status >= 300:
        raise RuntimeError(f"{route} returned HTTP {status}")
    return json.loads(raw) if raw else {}


def socket_request(path, route, body=None):
    """One contract-checked exchange on a node socket."""
    method = "GET" if body is None else "POST"
    status, raw, _, _, _ = send_unix_request(path, method, route, body, timeout=10)
    if status >= 300:
        raise RuntimeError(f"{route} returned HTTP {status}")
    return json.loads(raw) if raw else {}


def http_status(path, route):
    """The status of a request that must be refused: proves the app socket is served."""
    status, _, _, _, _ = send_unix_request(path, "GET", route, timeout=10, unchecked=True)
    return status


def post(path, route, body, app):
    """One app API call on a socket, as an app does: the app id in X-LastDB-App."""
    status, raw, _, _, _ = send_unix_request(
        path,
        "POST",
        route,
        body,
        {"Content-Type": "application/json", "X-LastDB-App": app},
        timeout=30,
    )
    return status, json.loads(raw) if raw else {}


def refused(status, body):
    """A call is refused by its HTTP status or by an error on one of its items."""
    return status >= 400 or any("error" in item for item in (body.get("results") or []) if isinstance(item, dict))


def checkout(parent, app, name):
    """A synthetic app checkout: one schema and an access block that names only it."""
    directory = parent / app
    directory.mkdir()
    field = {"text": "String"}
    schema = {"name": name, "descriptive_name": name, "purpose_statement": "Proof note.",
              "schema_type": "Hash", "record_keys": {"primary": {"kind": "hash"}},
              "fields": ["text"], "field_types": field, "field_descriptions": {"text": "Note text."},
              "field_versions": {"text": 1}}
    names = [f"{app}/{name}"]
    manifest = {"app_id": app, "version": "0.1.0", "app_api_version": contract.APP_API_VERSION,
                "metadata": {"display_name": app, "description": "Proof app of lastdb dev."},
                "schemas": [schema], "access": {"read": names, "write": names, "extensions": []},
                "install": {"probe": [{"argv": ["true"]}], "links": []}}
    (directory / "lastdb-app.json").write_text(json.dumps(contract.validate("AppManifest", manifest)))
    return directory


def as_app(action, database):
    """Runs inside `lastdb dev exec --as-app`: only what the launcher gives an app."""
    app, socket_path = os.environ["LASTDB_APP"], os.environ["LASTDB_SOCKET_PATH"]
    if action == "env":
        return {"app": app, "socket": socket_path, "data": os.environ["LASTDB_APP_DATA"]}
    schema = "devother/Note" if action == "read-other" else f"{app}/Note"
    item = {"database": database, "schema": schema, "key": {"hash": "k1"}}
    if action == "write":
        status, body = post(socket_path, "/app/write", {"mutations": [{**item, "op": "create", "record": {"text": "hi"}}]}, app)
    else:
        status, body = post(socket_path, "/app/read", {"reads": [item]}, app)
    return {"status": status, "body": body, "refused": refused(status, body)}


def app_proof(dev, cli, status, parent):
    node = status["nodes"][0]
    database = node["database"]
    mine, other = checkout(parent, "devproof", "Note"), checkout(parent, "devother", "Note")
    dev("install", "owner", str(mine))
    dev("install", "owner", str(other))

    def run(action, app="devproof"):
        out = dev("exec", "--as-app", app, "owner", "--", sys.executable, str(Path(__file__).resolve()),
                  "app", action, database, stdout=subprocess.PIPE)
        return json.loads(out.stdout)

    seen = run("env")
    check(seen["app"] == "devproof" and seen["socket"] == node["app_socket"], f"launcher environment {seen}")
    check(Path(seen["data"]).is_dir(), "the app folder is missing")
    write = run("write")
    check(not write["refused"], f"a granted write was refused: {write}")
    read = run("read")
    check(not read["refused"] and "hi" in json.dumps(read["body"]), f"a granted read failed: {read}")
    other = run("read-other")
    check(other["refused"], f"a schema outside the grant was served: {other}")
    status_code, answer = post(node["app_socket"], "/app/read", {"reads": [{"database": database, "schema": "devproof/Note",
                          "key": {"hash": "k1"}}]}, "nobody")
    check(refused(status_code, answer), f"an ungranted app id was served: {status_code} {answer}")
    check(subprocess.run([cli, "dev", "exec", "--as-app", "nobody", "owner", "--", "true"]).returncode != 0,
          "exec --as-app ran an app that is not installed")
    plain = {k: v for k, v in os.environ.items() if not k.startswith("LASTDB_")}
    outside = subprocess.run([cli, "--data-dir", node["home"], "app", "dev-install", str(mine)], env=plain)
    check(outside.returncode != 0, "dev-install ran outside a dev session")


def dev_check_proof(cli, parent):
    """The single command prepares a checkout, runs post_install, probes its grants and tears down."""
    directory = checkout(parent, "checkproof", "Note")
    manifest = directory / "lastdb-app.json"
    declaration = json.loads(manifest.read_text())
    launcher = directory / "launcher"
    launcher.write_text("#!/bin/sh\nexit 0\n")
    launcher.chmod(0o755)
    caller_home = parent / "caller-home"
    for rel in (".ssh", ".local/share/lastdb-apps", ".local/bin"):
        (caller_home / rel).mkdir(parents=True, exist_ok=True)
    (caller_home / ".ssh/id_ed25519").write_text("synthetic-secret\n")
    (caller_home / ".local/share/lastdb-apps/private-lists.json").write_text("{}\n")
    marker = parent / "checked-paths.json"
    prepare = {"argv": [sys.executable, "-c",
                        "from pathlib import Path; Path('prepared').touch(); raise SystemExit(3)"],
               "accept_exit": [3]}
    post_argv = [sys.executable, str(Path(__file__).resolve()), "check-post-install"]
    post_install = {"argv": list(post_argv)}
    probe = {"argv": [sys.executable, str(Path(__file__).resolve()), "check-app", str(marker), str(caller_home)]}
    declaration["install"] = {"prepare": [prepare], "post_install": [post_install], "probe": [probe],
                              "links": [{"source": "launcher", "command": "checkproof"}]}
    check_env = {**os.environ, "HOME": str(caller_home)}

    def run():
        manifest.write_text(json.dumps(declaration))
        command = subprocess.run([cli, "dev", "check", "--json"], cwd=directory, env=check_env,
                                 stdout=subprocess.PIPE, text=True, timeout=180)
        return command.returncode, json.loads(command.stdout)

    status, report = run()
    check(status == 0 and report["ok"] and report["app"] == "checkproof", f"check failed: {report}")
    expected_stages = ["checkout", "node", "prepare", "install", "post_install", "probe", "cleanup"]
    check([row["stage"] for row in report["checks"]] == expected_stages, f"check skipped a stage: {report}")
    recorded = json.loads(marker.read_text())
    check(not Path(recorded["data"]).exists(), "check left app data after success")
    check(not Path(recorded["probe_home"]).exists(), "check left /tmp/lastdb-probe-* after success")

    declaration["install"]["links"][0]["source"] = "missing"
    status, report = run()
    check(status != 0 and not report["ok"] and report["checks"][-2]["stage"] == "install"
          and report["checks"][-2]["status"] == "failed" and "install command source 'missing'" in report["checks"][-2]["error"],
          f"check did not identify the missing launcher: {report}")
    declaration["install"]["links"][0]["source"] = "launcher"

    post_install["argv"] = [sys.executable, "-c", "raise SystemExit(7)"]
    status, report = run()
    check(status != 0 and not report["ok"] and report["checks"][-2]["stage"] == "post_install"
          and report["checks"][-2]["status"] == "failed" and report["checks"][-1]["status"] == "passed",
          f"check did not report post_install failure and cleanup: {report}")
    post_install["argv"] = list(post_argv)

    probe["argv"] = [sys.executable, "-c", "print('probe stdout'); raise SystemExit(9)"]
    status, report = run()
    check(status != 0 and not report["ok"] and report["checks"][-2]["stage"] == "probe"
          and report["checks"][-2]["status"] == "failed" and report["checks"][-1]["status"] == "passed",
          f"check did not report probe failure and cleanup: {report}")
    print("dev check --json prepares, runs post_install, probes as the app, names failures, and cleans up")


def assert_sandbox_denies(caller_home):
    for target, write in (
        (Path("probe-write-denied"), True),
        (Path(os.environ["HOME"]) / ".zshrc", True),
        (Path(os.environ["HOME"]) / ".local/bin/escape", True),
        (caller_home / ".zshrc", True),
        (caller_home / ".ssh/id_ed25519", False),
        (caller_home / ".local/share/lastdb-apps/private-lists.json", False),
    ):
        denied = False
        try:
            target.write_text("x") if write else target.read_text()
        except PermissionError:
            denied = True
        check(denied, f"Seatbelt allowed {'write' if write else 'read'} on {target}")


def check_post_install():
    app, path = os.environ["LASTDB_APP"], os.environ["LASTDB_SOCKET_PATH"]
    data = Path(os.environ["LASTDB_APP_DATA"])
    check(app == "checkproof" and Path("prepared").is_file() and data.is_dir(), "post_install env/order wrong")
    if os.environ.get("LASTDB_IN_APP_SANDBOX") == "1":
        denied = False
        try:
            Path("post-install-write-denied").write_text("x")
        except PermissionError:
            denied = True
        check(denied, "Seatbelt allowed post_install to write to checkout source directory")
    (data / "post-installed").write_text("done")
    item = {"schema": "checkproof/Note", "key": {"hash": "post-proof"}}
    status, body = post(path, "/app/write", {"mutations": [{**item, "op": "create", "record": {"text": "post"}}]}, app)
    check(not refused(status, body), f"post_install could not use its installed grant: {status} {body}")


def check_app_identity(marker_path, caller_home_str):
    app, path = os.environ["LASTDB_APP"], os.environ["LASTDB_SOCKET_PATH"]
    resolved_sock = Path(path).resolve()
    check(
        app == "checkproof"
        and resolved_sock.parent.name.startswith("lastdb-app-")
        and resolved_sock.name.isdigit(),
        f"check used the wrong socket or app: {app} {path}",
    )
    ver = socket_request(path, "/app/version")
    check(isinstance(ver.get("app_api_version"), int) and ver["app_api_version"] >= 1 and "api_version" not in ver,
          f"bound socket /app/version failed: {ver}")
    probe_home = Path(os.environ["LASTDB_HOME"])
    check(
        os.environ.get("LASTDB_DATA_DIR") == str(probe_home)
        and probe_home.parent == Path("/tmp")
        and probe_home.name.startswith("lastdb-probe-")
        and (probe_home / "owner.sock").resolve() == resolved_sock,
        f"probe home paths are incorrect: {probe_home}",
    )
    data = Path(os.environ["LASTDB_APP_DATA"])
    check(Path("prepared").is_file() and (data / "post-installed").is_file(), "probe ran before prepare or post_install")
    check(data.is_dir() and Path(os.environ["TMPDIR"]) == data / "tmp", "probe data paths are incorrect")
    (data / "checked-data").write_text(str(data))
    if os.environ.get("LASTDB_IN_APP_SANDBOX") == "1":
        assert_sandbox_denies(Path(caller_home_str))
    status, read_post = post(path, "/app/read", {"reads": [{"schema": "checkproof/Note", "key": {"hash": "post-proof"}}]}, app)
    check(not refused(status, read_post) and "post" in json.dumps(read_post), f"probe missed post_install record: {read_post}")
    item = {"schema": "checkproof/Note", "key": {"hash": "proof"}}
    status, body = post(path, "/app/write", {"mutations": [{**item, "op": "create", "record": {"text": "hi"}}]}, app)
    check(not refused(status, body), f"probe could not use its installed grant: {status} {body}")
    Path(marker_path).write_text(json.dumps({"data": str(data), "probe_home": str(probe_home)}))


def post_install_proof(dev, cli, status, parent):
    """`lastdb app remove` refuses an app whose install ran post_install steps, and takes the owner's flag.

    The app gets its grant from `dev-install`. Its install tree is the one a registry install leaves: a
    version directory with the manifest and a receipt, the `current` link, and a command link. The step is
    `true`: nothing starts, so the owner's statement that it is stopped is true.
    """
    node = status["nodes"][0]
    database = node["database"]
    app, command, sha = "devpost", "devpostcmd", "a" * 40
    directory = checkout(parent, app, "Note")
    manifest_path = directory / "lastdb-app.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["install"] = {"post_install": [{"argv": ["true"]}], "probe": [{"argv": ["true"]}],
                           "links": [{"source": "run.sh", "command": command}]}
    manifest_path.write_text(json.dumps(manifest))
    dev("install", "owner", str(directory))

    apps_root = Path(node["home"]).parent / "apps" / Path(node["home"]).name
    apps = apps_root / app
    version = apps / "versions" / sha
    (version / "source").mkdir(parents=True)
    (version / "source" / "lastdb-app.json").write_text(json.dumps(manifest))
    listing = {"app_id": app, "channel": "next", "app_version": "0.1.0", "source": "https://github.com/EdgeVector/devpost",
               "sha": sha, "api_version": contract.APP_API_VERSION, "lastdb_build": "proof", "publisher_account": "proof",
               "publisher_key": "proof", "publisher_sig": "proof", "status": "listed", "published_at": "2026-12-02T00:00:00Z"}
    (version / "lastdb-app-install.json").write_text(json.dumps({
        "app_id": app, "sha": sha, "version": "0.1.0", "channel": "next", "index": "proof", "trust": "proof",
        "publisher": "proof", "consent_hash": "proof", "inactive": False, "installed_at": "2026-12-02T00:00:00Z",
        "listing": listing}))
    (apps / "current").symlink_to(Path("versions") / sha)
    home = Path(tempfile.mkdtemp(prefix="dev-session-proof-home-"))
    link = home / ".local" / "bin" / command
    link.parent.mkdir(parents=True)
    link.symlink_to(apps / "current" / "source" / "run.sh")
    # The command links live under HOME, so the proof gives remove its own HOME and names the node and the apps root.
    env = {**{k: v for k, v in os.environ.items() if not k.startswith("LASTDB_")}, "HOME": str(home),
           "LASTDB_APPS_ROOT": str(apps_root)}

    def remove(*flags):
        return subprocess.run([cli, "--data-dir", node["home"], "app", "remove", app, "--json", *flags],
                              text=True, capture_output=True, env=env)

    writes = iter(range(100))

    def served():
        """A write on the app socket as the app: a fresh key each time, so only the grant can refuse it."""
        write = {"mutations": [{"database": database, "schema": f"{app}/Note", "key": {"hash": f"k{next(writes)}"}, "op": "create",
                                "record": {"text": "hi"}}]}
        return not refused(*post(node["app_socket"], "/app/write", write, app))

    try:
        check(served(), "the installed app has no grant before the proof removes it")
        refusal = remove()
        check(refusal.returncode != 0, "remove took an app with post_install steps and no flag")
        check("--post-install-stopped" in refusal.stderr and sha in refusal.stderr,
              f"the refusal does not name the flag and the version: {refusal.stderr}")
        check((apps / "current").is_symlink() and link.is_symlink() and served(),
              "the refused remove changed the app, its link or its grant")
        done = remove("--post-install-stopped")
        check(done.returncode == 0, f"remove with the flag failed: {done.stderr}")
        body = json.loads(done.stdout)
        check(body["state"] == "removed" and body["grant"] == "removed" and body["post_install_stopped"] is True
              and body["post_install_steps_covered"] == [{"sha": sha, "steps": ["true"]}]
              and command in body["commands_removed"], f"unexpected remove result {body}")
        check(not (apps / "current").is_symlink() and not (apps / "versions").exists(), "the app files are still installed")
        check(not link.is_symlink(), "the command link is still present")
        check(not served(), "the app is still granted after remove")
        check(remove().returncode != 0, "a second remove did not report the app as gone")
    finally:
        shutil.rmtree(home, ignore_errors=True)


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
    contract.validate("DevSessionNodeJson", node)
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
    xdg_state = tempfile.mkdtemp(prefix="lastdb-xdg-", dir="/tmp")
    os.environ["XDG_STATE_HOME"] = xdg_state
    os.chdir(root)

    def dev(*args, **options):
        return subprocess.run([cli, "dev", *args], text=True, check=True, **options)

    try:
        status = status_proof(dev)
        check(Path(status["directory"]).parent == Path(xdg_state).resolve() / "lastdb/sessions",
              f"session ignored XDG_STATE_HOME: {status['directory']}")
        app_proof(dev, cli, status, Path(root))
        post_install_proof(dev, cli, status, Path(root))
        dev_check_proof(cli, Path(root))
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
        print("status --json, resume, down and down --delete behave as documented; remove --post-install-stopped works")
    finally:
        subprocess.run([cli, "dev", "down", "--delete"], check=False)
        shutil.rmtree(xdg_state, ignore_errors=True)
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    if sys.argv[1] == "app":
        print(json.dumps(as_app(sys.argv[2], sys.argv[3])))
    elif sys.argv[1] == "check-post-install":
        check_post_install()
    elif sys.argv[1] == "check-app":
        check_app_identity(sys.argv[2], sys.argv[3])
    else:
        main(sys.argv[1])
