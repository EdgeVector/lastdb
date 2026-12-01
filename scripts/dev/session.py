"""A project-local roster backed by isolated node homes and a loopback relay."""

import argparse
import fcntl
import hashlib
import re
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
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("LASTDB_", "FOLDDB_", "EXEMEM_", "LAST_STACK_", "BRAIN_", "FKANBAN_"))}
    env.update(LASTDB_HOME=str(home), LASTDB_DEV_ACTIVE="1",
               LASTDB_APPS_ROOT=str(home.parent / "apps" / home.name), LASTDB_RELAY_URL=relay)
    # Only the publisher is enrolled for local sharing. Ordinary recipients
    # sync over the explicit relay as they would with no hosted account.
    if home.name == "owner":
        env["LASTDB_DEV_LOCAL_RELAY"] = "1"
    return env


def ready_node(home):
    try:
        return bool(socket_request(owner_socket(home), "/api/version"))
    except (OSError, ValueError, RuntimeError, http.client.HTTPException):
        return False


PEOPLE_PRESET_REVISION = "cda8f30bf5b39db1fe038c4dd75c5d82183871ff"


def people_source(directory, explicit):
    """Prefer the developer's checkout or install. Fetch the SDK's pinned preset once."""
    installed = Path(os.environ.get("LASTDB_APPS_ROOT", Path.home() / ".local/share/lastdb-apps")) / "people/current/source"
    source = (explicit or installed).resolve()
    if explicit or all((source / "client" / name).is_file() for name in ("dev-org.json", "dev_org.py")):
        return source
    cached = directory / ("people-" + PEOPLE_PRESET_REVISION)
    if cached.exists():
        return cached
    with tempfile.TemporaryDirectory(dir=directory) as staging:
        checkout = Path(staging) / "source"
        subprocess.run(["git", "init", "-q", str(checkout)], check=True)
        git = ["git", "-C", str(checkout)]
        subprocess.run([*git, "fetch", "-q", "--depth=1", "https://github.com/EdgeVector/people.git",
                        PEOPLE_PRESET_REVISION], check=True, timeout=120)
        subprocess.run([*git, "checkout", "-q", "--detach", PEOPLE_PRESET_REVISION], check=True)
        checkout.rename(cached)
    return cached


class Session:
    def __init__(self, cli, name):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", name):
            raise ValueError("session names use 1–32 letters, digits, hyphens or underscores")
        self.cli = cli
        self.daemon = cli.with_name("lastdbd")
        project = str(Path.cwd().resolve())
        key = hashlib.sha256((project + "\0" + name).encode()).hexdigest()[:16]
        self.root = private_dir(Path.home().resolve() / ".local/state/lastdb/sessions" / key)
        self.file = self.root / "session.json"
        self.state = json.loads(self.file.read_text()) if self.file.exists() else {}
        if self.state and (self.state["project"], self.state["name"]) != (project, name):
            raise ValueError("session directory belongs to a different project")
        self.project, self.name = project, name

    def persist(self):
        write_state(self.file, self.state)

    def configure(self, preset, people):
        if self.state:
            if preset and preset != self.state["preset"]:
                raise ValueError("select a fresh --session for a different preset")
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
                          people=str(people), database=None)
        self.persist()

    def home(self, name):
        if name not in self.state["nodes"]:
            raise ValueError(f"unknown node {name}")
        return private_dir(self.root / name)

    def start_relay(self):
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
        env = node_environment(home, f"http://127.0.0.1:{self.state['port']}")
        env["LASTDB_SOCKET_PATH"] = str(owner_socket(home))
        if self.state.get("database"):
            env["LASTDB_DEV_DATABASE_ID"] = self.state["database"]
        return env

    def start_node(self, name):
        home = self.home(name)
        env = node_environment(home, f"http://127.0.0.1:{self.state['port']}")
        start_process(home, [str(self.daemon), "--data-dir", str(home)], env, lambda: ready_node(home))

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

    def status(self):
        rows = []
        for name, role in self.state["nodes"].items():
            home = self.home(name)
            rows.append({"name": name, "role": role,
                         "running": owned_process(home) is not None and ready_node(home)})
        return {"session": self.name, "directory": str(self.root), "database": self.state["database"],
                "relay": owned_process(self.root / "relay") is not None, "nodes": rows}
