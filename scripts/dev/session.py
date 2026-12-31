"""A project-local roster backed by isolated node homes and a loopback relay."""

import argparse
import fcntl
import hashlib
import re
import shutil
import tempfile
import sys


def private_dir(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.is_symlink() or path.resolve() != path or path.stat().st_uid != os.getuid():
        raise ValueError(f"unsafe developer directory {path}")
    if path.stat().st_mode & 0o077:
        raise ValueError(f"developer directory must be private: {path}")
    return path


def node_environment(home, relay):
    keep_lastdb = ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE")
    env = {key: value for key, value in os.environ.items()
           if key in keep_lastdb or not key.startswith(("LASTDB_", "LAST_STACK_", "BRAIN_", "FKANBAN_"))}
    env.update(LASTDB_HOME=str(home), LASTDB_DEV_ACTIVE="1",
               LASTDB_APPS_ROOT=str(home.parent / "apps" / home.name))
    # With no relay address the node uses the LastDB Cloud API its saved credentials name.
    if relay:
        env["LASTDB_RELAY_URL"] = relay
        # Every member is enrolled with the local relay, as with an account of its own.
        env["LASTDB_DEV_LOCAL_RELAY"] = "1"
    return env


MAX_SOCKET_PATH_LEN = 103


def check_socket_path_limit(home):
    """Match lastdbd's sockaddr_un preflight (socket + 4-byte '.tmp' atomic bind sibling)."""
    for sock_name in ("owner.sock", "apps.sock"):
        tmp_path = home / f"{sock_name}.tmp"
        path_bytes = len(os.fsencode(os.fspath(tmp_path)))
        if path_bytes > MAX_SOCKET_PATH_LEN:
            sock_path = home / sock_name
            sock_bytes = len(os.fsencode(os.fspath(sock_path)))
            max_dir = MAX_SOCKET_PATH_LEN - len(os.fsencode(f"/{sock_name}.tmp"))
            raise RuntimeError(
                f"node home {home} exceeds the {MAX_SOCKET_PATH_LEN}-byte Unix sockaddr_un sun_path limit: "
                f"{tmp_path} is {path_bytes} bytes ({sock_path} is {sock_bytes} bytes + 4-byte '.tmp' sibling). "
                f"Use a shorter session directory or XDG_STATE_HOME (home <= {max_dir} bytes)."
            )


def ready_node(cli, home):
    """Check the owner version with the CLI that started the session."""
    try:
        owner_socket(home)
        result = subprocess.run([str(cli), "--data-dir", str(home), "dev", "__ready"],
                                env=node_environment(home, ""), stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=6, check=False)
        return result.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def listed_people(cli, channel):
    """People's registry entry for this build's app API on `channel`, read with `lastdb app list`."""
    with tempfile.TemporaryDirectory() as home:
        result = subprocess.run([str(cli), "--data-dir", home, "app", "list", "people", "--json", "--channel", channel],
                                env={**os.environ, "LASTDB_TELEMETRY": "off"},
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, timeout=120, check=False)
    if result.returncode != 0:
        raise ValueError(f"People is not listed on the {channel} channel for this build's app API "
                         f"({result.stderr.strip() or 'lastdb app list failed'}); pass --channel or --people-source PATH")
    entry = json.loads(result.stdout)
    source, sha = entry.get("source"), entry.get("sha")
    if entry.get("app_id") != "people" or not isinstance(source, str) or not source.startswith("https://") \
            or not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("the registry entry for People names no https source and commit")
    return source, sha, entry.get("api_version")


def people_source(directory, explicit, cli, channel):
    """Prefer the developer's checkout or install, else the People release the registry lists."""
    installed = Path(os.environ.get("LASTDB_APPS_ROOT", Path.home() / ".local/share/lastdb-apps")) / "people/current/source"
    source = (explicit or installed).resolve()
    if explicit or all((source / "client" / name).is_file() for name in ("dev-org.json", "dev_org.py")):
        return source
    url, sha, api_version = listed_people(cli, channel)
    cached = directory / ("people-" + sha)
    if cached.exists():
        return cached
    with tempfile.TemporaryDirectory(dir=directory) as staging:
        checkout = Path(staging) / "source"
        subprocess.run(["git", "init", "-q", str(checkout)], check=True)
        git = ["git", "-C", str(checkout)]
        subprocess.run([*git, "fetch", "-q", "--depth=1", url, sha], check=True, timeout=120)
        subprocess.run([*git, "checkout", "-q", "--detach", sha], check=True)
        manifest = json.loads((checkout / "lastdb-app.json").read_text())
        if manifest.get("app_id") != "people" or manifest.get("app_api_version") != api_version:
            raise ValueError(f"the listed People source at {sha} is not People at app API {api_version}")
        checkout.rename(cached)
    return cached


def sessions_root():
    candidate = Path(os.environ.get("XDG_STATE_HOME") or (Path.home() / ".local/state")).resolve() / "lastdb/sessions"
    worst_case = candidate / ("0" * 16) / "contributor" / "owner.sock.tmp"
    if len(os.fsencode(os.fspath(worst_case))) > MAX_SOCKET_PATH_LEN:
        fallback_base = private_dir(Path("/tmp").resolve() / f"ldb-dev-{os.getuid()}")
        return private_dir(fallback_base / "sessions")
    return candidate


class Session:
    def __init__(self, cli, name):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", name):
            raise ValueError("session names use 1–32 letters, digits, hyphens or underscores")
        self.cli = cli
        self.daemon = cli.with_name("lastdbd")
        project = str(Path.cwd().resolve())
        key = hashlib.sha256((project + "\0" + name).encode()).hexdigest()[:16]
        self.root = private_dir(sessions_root() / key)
        self.file = self.root / "session.json"
        self.state = json.loads(self.file.read_text()) if self.file.exists() else {}
        if self.state and (self.state["project"], self.state["name"]) != (project, name):
            raise ValueError("session directory belongs to a different project")
        self.project, self.name = project, name

    def persist(self):
        write_state(self.file, self.state)

    def relay_url(self):
        """The loopback relay of a local session. None for LastDB Cloud DEV: the saved credentials name it."""
        return None if self.state.get("env") else f"http://127.0.0.1:{self.state['port']}"

    def configure(self, preset, people, env=None):
        if self.state:
            if preset and preset != self.state["preset"]:
                raise ValueError("select a fresh --session for a different preset")
            if env and env != self.state.get("env"):
                raise ValueError("select a fresh --session for a different relay")
            return
        preset = preset or "single"
        nodes = {"owner": "owner"}
        if preset == "org":
            descriptor = people / "client/dev-org.json"
            if not descriptor.is_file():
                raise ValueError("install People with the developer preset or pass --people-source PATH")
            nodes.update(json.loads(descriptor.read_text())["members"])
            if nodes.get("owner") != "owner" or any(not re.fullmatch(r"[a-z][a-z0-9_-]{0,23}", n) or n == "relay" for n in nodes):
                raise ValueError("invalid member name in People preset")
        self.state = dict(project=self.project, name=self.name, preset=preset, nodes=nodes,
                          people=str(people), database=None, env=env, connected={})
        self.persist()

    def home(self, name):
        if name not in self.state["nodes"]:
            raise ValueError(f"unknown node {name}")
        return private_dir(self.root / name)

    def start_relay(self):
        if self.state.get("env"):
            return
        directory = private_dir(self.root / "relay")
        address = directory / "address"
        # The program announces the address only after binding. Keep the chosen port across restarts.
        port = self.state.get("port", 0)
        if owned_process(directory) is None:
            address.unlink(missing_ok=True)
        def ready():
            if not address.exists():
                return False
            new_port = int(address.read_text())
            with socket.create_connection(("127.0.0.1", new_port), timeout=2):
                self.state["port"] = new_port
                self.persist()
            return True
        def probe():
            try:
                return ready()
            except (OSError, ValueError):
                return False
        start_process(directory, [str(self.cli), "dev-relay", "--store", str(directory),
                                  "--port", str(port)], node_environment(directory, ""), probe)

    def env(self, name):
        home = self.home(name)
        env = node_environment(home, self.relay_url())
        env["LASTDB_SOCKET_PATH"] = str(owner_socket(home))
        if self.state.get("database"):
            env["LASTDB_DEV_DATABASE_ID"] = self.state["database"]
        return env

    def start_node(self, name):
        home = self.home(name)
        check_socket_path_limit(home)
        env = node_environment(home, self.relay_url())
        start_process(home, [str(self.daemon), "--data-dir", str(home), *self.sync_mode(home)], env,
                      lambda: ready_node(self.cli, home))
        if self.state.get("env"):
            self.connect_node(name, env)

    def sync_mode(self, home):
        """Direct Sync on the local relay. A home of an older session keeps the sync it began with."""
        fresh = not (home / "databases").exists()
        return ("--sync-mode", "r2") if self.relay_url() and (fresh or (home / "direct-r2-home.json").exists()) else ()

    def connect_node(self, name, env):
        """Enroll the node's own fresh identity on the LastDB Cloud DEV relay, once: `lastdb cloud connect --dev`."""
        if name in self.state["connected"]:
            return
        home = self.home(name)
        # repo-layer-check-ok: Developer opt-in only. CI starts the local reference relay.
        result = subprocess.run([str(self.cli), "--data-dir", str(home), "cloud", "connect", "--dev", "--json"],
                                env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True, check=True, timeout=120)
        report = json.loads(result.stdout)
        self.state["connected"][name] = report["account_id"]
        self.persist()
        if report.get("restart_required"):
            stop_process(home)
            start_process(home, [str(self.daemon), "--data-dir", str(home)], env, lambda: ready_node(self.cli, home))

    def org(self):
        source = Path(self.state["people"])
        helper = source / "client/dev_org.py"
        if not helper.is_file():
            raise ValueError(f"People developer preset missing at {source}")
        payload = {**self.state, "root": str(self.root), "cli": str(self.cli),
                   "sockets": {n: str(owner_socket(self.home(n))) for n in self.state["nodes"]}}
        result = subprocess.run([sys.executable, "-I", str(helper)], input=json.dumps(payload),
                                stdout=subprocess.PIPE, text=True, check=True)
        database = result.stdout.strip()
        if not re.fullmatch(r"[0-9a-f]{64}", database):
            raise ValueError("People returned an invalid org database ID")
        self.state["database"] = database
        self.persist()

    def node_report(self, name, role):
        """Paths and build come from the running build's own `lastdb status --json`."""
        home = self.home(name)
        env = node_environment(home, "")
        result = subprocess.run([str(self.cli), "--data-dir", str(home), "status", "--json", "--timeout", "10"],
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=env,
                                timeout=60, check=False)
        try:
            report = json.loads(result.stdout)
        except ValueError:
            raise RuntimeError(f"lastdb status gave no report for {name}") from None
        # A stopped node exits 1 but still prints its paths.
        running = owned_process(home) is not None
        default = next((row["id"] for row in (report.get("databases") or {}).get("all", []) if row.get("default")), None)
        return {"name": name, "role": role, "home": report["home"], "socket": report["socket"],
                "app_socket": report["app_socket"], "account": self.state.get("connected", {}).get(name), "database": self.state["database"] or default,
                "default_database": default, "running": running,
                "ready": running and bool(report.get("running")), "build": report.get("daemon_build"),
                "relay_url": report.get("relay_url")}

    def install_app(self, name, directory):
        """The installer's steps for a checkout: place its schemas, register its grant."""
        directory = directory.resolve(strict=True)
        if not (directory / "lastdb-app.json").is_file():
            raise ValueError(f"{directory} holds no lastdb-app.json")
        subprocess.run([str(self.cli), "--data-dir", str(self.home(name)), "app", "dev-install", str(directory)],
                       env=self.env(name), stdin=subprocess.DEVNULL, check=True)

    def app_env(self, name, app):
        """What the app launcher gives an installed app: the app socket, its id and its own folder."""
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", app):
            raise ValueError(f"invalid app id {app}")
        env = self.env(name)
        data = Path(env["LASTDB_APPS_ROOT"]) / app / "data"
        if not (data / "tmp").is_dir():
            raise ValueError(f"{app} is not installed on {name}; run lastdb dev install {name} <checkout>")
        env.update(LASTDB_SOCKET_PATH=self.node_report(name, self.state["nodes"][name])["app_socket"],
                   LASTDB_APP=app, LASTDB_APP_DATA=str(data), TMPDIR=str(data / "tmp"))
        return env

    def relay_report(self, rows=()):
        if self.state.get("env"):
            urls = [row["relay_url"] for row in rows if row["relay_url"]]
            return {"kind": "cloud-dev", "url": urls[0] if urls else None,
                    "running": bool(rows) and all(row["account"] for row in rows)}
        port = self.state.get("port")
        return {"kind": "local", "url": f"http://127.0.0.1:{port}" if port else None,
                "running": owned_process(self.root / "relay") is not None}

    def status(self):
        rows = [self.node_report(name, role) for name, role in self.state["nodes"].items()]
        database = self.state["database"] or (rows[0]["database"] if len(rows) == 1 else None)
        return {"session": self.name, "directory": str(self.root), "preset": self.state["preset"],
                "database": database, "relay": self.relay_report(rows), "nodes": rows}

    def stop_all(self):
        for name in reversed(list(self.state.get("nodes", {}))):
            stop_process(self.home(name))
        stop_process(self.root / "relay")

    def delete(self):
        """Remove the session directory this command created, and nothing else."""
        sessions = sessions_root()
        root = self.root
        if root.parent != sessions or not re.fullmatch(r"[0-9a-f]{16}", root.name) or root.is_symlink():
            raise ValueError(f"refusing to delete {root}: not a session directory")
        if not self.state and any(entry.name != "lock" for entry in root.iterdir()):
            raise ValueError(f"refusing to delete {root}: it holds files that no session recorded")
        self.stop_all()
        shutil.rmtree(root)
