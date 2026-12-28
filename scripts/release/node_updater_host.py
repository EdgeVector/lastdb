"""The node side of the updater proof: a fresh synthetic home, the launchd service, the owner
socket, and the broken candidate. Used by node_updater_proof.py. macOS only: Apple silicon is
the one release target."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

from node_updater_cleanup import OwnedCleanup

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import app_namespace  # noqa: E402
from harness import _contract, send_unix_request  # noqa: E402

LABEL = "com.edgevector.lastdbd"
SCHEMA = "updaterproof"
KEY = "known-record"


class Fail(Exception):
    pass


def require(ok, message):
    if not ok:
        raise Fail(message)


def say(text):
    print(f"proof: {text}", flush=True)

# Preflight flags a real lastdbd answers before the upgrade stops the current daemon.
# Keep in sync with lastdb_node/src/bin/lastdbd_main.rs and upgrade/checks.rs.
BROKEN_SUPPORT_FLAGS = ("--supports-direct-sync", "--supports-direct-r2-dev")

BROKEN_C = r"""
#include <stdio.h>
#include <string.h>
int main(int argc, char **argv) {
  if (argc > 1 && strcmp(argv[1], "--version") == 0) { printf("%s %s\n", NAME, VERSION); return 0; }
  if (argc > 1 && strcmp(argv[1], "--accepted-home-format") == 0) { fputs(ACCEPTED, stdout); return 0; }
  /* Direct Sync homes call these before download; a refuse here skips the switch/rollback. */
  if (argc == 2 && (strcmp(argv[1], "--supports-direct-sync") == 0
      || strcmp(argv[1], "--supports-direct-r2-dev") == 0)) {
    return 0;
  }
  /* `lastdb upgrade step probe`: the candidate speaks the handoff, so the upgrade starts it. */
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "probe") == 0) {
      printf("{\"handoff_version\":%d,\"build\":\"%s\"}\n", HANDOFF, VERSION); return 0;
    }
  }
  fprintf(stderr, "deliberately broken candidate: the daemon exits at once\n");
  return 1;
}
"""


# ---------------------------------------------------------------- the node

def _unique(paths):
    seen = set()
    return [path for path in paths if path not in seen and not seen.add(path)]


def _owner_path_candidates(path):
    """Owner paths to try, newest first: versioned current, alias, then pre-rename forms."""
    current = _contract().current_path(path)
    alias = app_namespace.alias_form(current)
    previous = app_namespace.previous_owner_path(path)
    paths = [current, alias]
    if previous != alias:
        paths.extend([_contract().current_path(previous), previous])
    return _unique(paths)


def _app_path_candidates(path, app_api_version):
    """App paths to try, newest first: versioned current, `/app/...`, then pre-`/app` legacy."""
    current = _contract().current_path(path)
    return _unique([current, app_namespace.alias_form(current),
                    app_namespace.wire_path(path, app_api_version)])


def _exchange(sock, method, candidates, body):
    """Send along `candidates` until one is not a 404.

    Older builds answer a missing path as plain `Not Found`; current builds use the JSON
    unknown-route envelope. Either way the path is absent, so try the next form.
    """
    status, raw, wire_path = None, None, None
    for wire_path in candidates:
        status, raw, _, _, _ = send_unix_request(
            sock, method, wire_path, body,
            {"Content-Type": "application/json", "X-LastDB-Client": "node-updater-proof"},
            timeout=60, contract_check=False,
        )
        if status != 404:
            return wire_path, status, raw
    return wire_path, status, raw


def call(sock, path, body=None):
    """One owner-socket call; the request and the reply are checked against the contract. A
    released build below app API 6 gets its own forms, unchecked: its version decides, never a
    refusal. Paths try the versioned contract route first, then the forms older builds serve."""
    method = "GET" if body is None else "POST"
    app_api_version, _ = _version(sock)
    released = app_api_version < app_namespace.BATCH_APP_API
    operation = None
    if path.startswith(app_namespace.CURRENT):
        if released:
            body = app_namespace.previous_form(path, body, app_api_version)
        else:
            operation = _contract().operation_for(method, path)
            _contract().check_request(operation, body)
        candidates = _app_path_candidates(path, app_api_version)
    else:
        if not released:
            operation = _contract().operation_for(method, path)
            _contract().check_request(operation, body)
        candidates = _owner_path_candidates(path)
    wire_path, status, raw = _exchange(sock, method, candidates, body)
    require(status == 200, f"{wire_path}: HTTP {status}: {raw[:300]!r}")
    reply = json.loads(raw) if raw else {}
    if operation is not None and wire_path == candidates[0]:
        _contract().check_reply(operation, status, reply, body)
    return reply


def _version(sock):
    # An upgrade or rollback replaces the daemon behind the same socket.
    # The pinned pre-strict writer has an older VersionReply (including a
    # capabilities map). Read its discriminator before selecting the contract.
    path, status, raw = _exchange(
        sock, "GET",
        _unique([_contract().current_path("/api/version"), "/api/version"]),
        None)
    require(status == 200, f"{path}: HTTP {status}: {raw[:300]!r}")
    reply = json.loads(raw)
    version = reply.get("app_api_version")
    require(type(version) is int and version > 0, "missing or invalid app API version")
    if version >= app_namespace.FIRST_CURRENT and path == _contract().current_path("/api/version"):
        _contract().check_exchange("GET", "/api/version", None, status, raw)
    return version, reply.get("build")


def _seed_old_list(sock, fields):
    """Seed with the pre-map list form (unchecked). Uses owner path candidates so a versioned
    previous nightly still receives the request."""
    old_form = {
        "name": SCHEMA, "descriptive_name": SCHEMA, "schema_type": "Hash",
        "record_keys": {"primary": {"kind": "hash"}},
        "fields": fields, "field_types": {f: "String" for f in fields},
        "field_descriptions": {f: "Updater proof " + f for f in fields}, "field_versions": {f: 1 for f in fields},
    }
    wire_path, status, raw = _exchange(
        sock, "POST", _owner_path_candidates("/api/schemas/seed-system"),
        {"isolated_copy": True, "schema": old_form},
    )
    require(
        status == 200,
        f"{wire_path} refused the old list form: HTTP {status}: {raw[:300]!r}",
    )


def _seed_schema(sock):
    """Select the declaration from the signed build before sending any seed."""
    fields = ["id", "note"]
    form = app_namespace.schema_form(*_version(sock))
    if form == "list":
        _seed_old_list(sock, fields)
        return
    schema = {
        "name": SCHEMA, "descriptive_name": SCHEMA, "record_keys": {"primary": {"kind": "hash"}},
        "fields": {f: {"type": "string", "description": "Updater proof " + f, "version": 1} for f in fields},
    }
    body = {"isolated_copy": True, "schema": schema}
    if form == "pascal_map":
        for field in schema["fields"].values():
            field["type"] = "String"
        path, status, raw = _exchange(sock, "POST", _owner_path_candidates("/api/schemas/seed-system"), body)
        require(status == 200, f"{path} refused the previous declaration: HTTP {status}: {raw[:300]!r}")
        return
    call(sock, "/api/schemas/seed-system", body)


def seed_and_write(sock, value):
    _seed_schema(sock)
    reply = call(sock, "/app/write", {"mutations": [
        {"schema": SCHEMA, "op": "create", "key": {"hash": KEY}, "record": {"id": KEY, "note": value}}]})
    require(reply.get("written") == 1, f"the known record was not written: {reply!r}")


def read_record(sock):
    reply = call(sock, "/app/read", {"reads": [{"kind": "key", "schema": SCHEMA, "key": {"hash": KEY}}]})
    records = reply["results"][0]["records"]
    require(len(records) == 1, f"the known record reads as {records!r}")
    return records[0]["record"]


def running_build(sock, *, legacy=False):
    # A previously listed daemon may use the older BootReply within app API 6.
    # VersionReply identifies that daemon using the same build string. Keep
    # boot validation for the build under test.
    path = "/api/version" if legacy else "/api/system/boot"
    return call(sock, path)["build"].split()[0]


class Host:
    def __init__(self, *, default_home=False):
        require(os.environ.get("GITHUB_ACTIONS") == "true", "the updater operation runs only in CI")
        require(sys.platform == "darwin", "the updater proof runs on macOS, the one release target")
        self.root = Path(tempfile.mkdtemp(prefix="lu-", dir="/tmp")).resolve()
        try:
            self.owned_cleanup = OwnedCleanup(self.root if default_home else None)
        except BaseException:
            self.root.rmdir()
            raise
        self.home = self.root / (".lastdb" if default_home else "home")
        self.owned_cleanup.bind(self.root, self.home)
        try:
            self.home.mkdir()
            keep_lastdb = ("LASTDB_DEV_ENVIRONMENTS_JSON", "LASTDB_DEV_ENVIRONMENTS_FILE")
            self.env = {k: v for k, v in os.environ.items()
                        if k in keep_lastdb or not k.startswith(("LASTDB", "FOLD"))}
            if default_home:
                self.env["HOME"] = str(self.root)
            # Registry reads also write a signed-list cache. Keep that real
            # client state inside the owned root, separate from the optional
            # poll job's HOME-based state directory.
            self.env.update(LASTDB_HOME=str(self.home), LASTDB_ENV="dev", RUST_LOG="off",
                            XDG_STATE_HOME=str(self.root / "state"))
            self.sock = self.home / "owner.sock"  # `locate_socket` asks the build for its layout.
        except BaseException:
            self.cleanup()
            raise

    def locate_socket(self, folder):
        """The owner socket of the build in `folder`, as that build reports it in `lastdb status --json`.

        The path depends on the home layout of the build, so it is never built by hand.
        """
        done = subprocess.run([str(folder / "lastdb"), "status", "--json"], env=self.env, capture_output=True,
                              text=True, timeout=120, check=False)
        try:
            socket_path = json.loads(done.stdout).get("socket")
        except ValueError:
            socket_path = None
        require(socket_path, f"{folder}/lastdb status --json (exit {done.returncode}) names no socket: {done.stdout[:200]!r}")
        self.sock = Path(socket_path)
        return self.sock

    def manager(self, *args):
        return subprocess.run(args, capture_output=True, text=True, timeout=120, check=False)

    def prepare(self):
        """The daemon of the service needs these to accept a seeded schema and stay quiet."""
        self.owned_cleanup.prepare()

    def reserve_links(self, names):
        self.owned_cleanup.reserve_links(names)

    def make_launcher(self, target):
        self.owned_cleanup.make_launcher(target)

    def track_process(self, process):
        self.owned_cleanup.processes.append(process)
        return process

    def lastdb(self, folder, *args, timeout=1500):
        # Exit 5 is "busy": another upgrade holds the lock, e.g. the update check that
        # `service install` enables. It changes nothing, so the proof waits and asks again.
        for attempt in range(19):
            done = subprocess.run([str(folder / "lastdb"), *args], env=self.env, capture_output=True, text=True,
                                  timeout=timeout, check=False)
            say(f"lastdb {' '.join(args)} -> exit {done.returncode}: {done.stdout.strip()[:300]}")
            for line in done.stderr.strip().splitlines()[-12:]:
                print(f"    {line}")
            self.owned_cleanup.observe()
            if not (args and args[0] == "upgrade" and done.returncode == 5) or attempt == 18:
                return done
            time.sleep(10)

    def link(self, name):
        path = self.home / name
        return os.readlink(path) if path.is_symlink() else None

    def history(self):
        path = self.home / "upgrade" / "history.jsonl"
        lines = path.read_text().splitlines() if path.exists() else []
        return [json.loads(line) for line in lines]

    def rejected(self):
        path = self.home / "upgrade" / "rejected"
        return path.read_text().split() if path.exists() else []

    def set_soak(self, seconds):
        config = self.home / "upgrade" / "config.toml"
        text = config.read_text()
        text, changed = re.subn(r"^soak_secs = \d+$", f"soak_secs = {seconds}", text, flags=re.M)
        require(changed == 1, "config.toml has no soak_secs line")
        config.write_text(text)

    def set_channel(self, channel):
        """`service install` writes the default channel (stable); the proof follows the list under test."""
        config = self.home / "upgrade" / "config.toml"
        text = config.read_text()
        text, changed = re.subn(r'^channel = "[a-z]+"', f'channel = "{channel}"', text, flags=re.M)
        require(changed == 1, "config.toml has no channel line")
        config.write_text(text)

    def diagnostics(self):
        try:
            print("---- diagnostics ----")
            names = ["upgrade/history.jsonl"]
            logs = self.home / "logs"
            names += sorted(f"logs/{p.name}" for p in logs.iterdir()) if logs.is_dir() else []
            for name in names:
                path = self.home / name
                if path.is_file():
                    print(f"== {name}")
                    print("\n".join(path.read_text(errors="replace").splitlines()[-40:]))
            print("== home top level:", sorted(p.name for p in self.home.iterdir()) if self.home.is_dir() else "missing")
            label = self.owned_cleanup.labels[LABEL][-1]
            done = self.manager("/bin/launchctl", "print", f"gui/{os.getuid()}/{label}")
            print(f"== launchctl print: exit {done.returncode}; raw environment output omitted")
        except Exception as error:
            print(f"diagnostics unavailable: {type(error).__name__}; original failure retained")

    def cleanup(self):
        """Stop and remove what this proof installed. The runner is a throwaway machine, but a rerun is not."""
        original = sys.exception()
        try:
            created = self.owned_cleanup.cleanup()
        except Exception as error:
            failure = Fail(f"updater cleanup failed: {error}")
            if original is not None:
                raise BaseExceptionGroup("Updater operation and cleanup failed", [original, failure]) from None
            raise failure from None
        restored = ", ".join(f"{name}:" + ("unset" if self.owned_cleanup.baselines[name] is None else
                                         "present-empty" if self.owned_cleanup.baselines[name] == "" else "present")
                             for name in sorted(self.owned_cleanup.attempted))
        say(f"cleanup verified: jobs absent, owned processes exited, launchctl environment restored "
            f"({len(self.owned_cleanup.attempted)} owned keys; {restored or 'none changed'}), "
            f"owned plists/links/poll state/root absent; created jobs: {', '.join(created) or 'none'}")


def upgrade_handoff_version():
    """`UPGRADE_HANDOFF_VERSION` of this checkout (contracts/disk_format/src/versions.rs)."""
    versions = Path(__file__).resolve().parents[2] / "contracts/disk_format/src/versions.rs"
    found = re.search(r"pub const UPGRADE_HANDOFF_VERSION: u32 = (\d+);", versions.read_text())
    require(found is not None, "versions.rs has no UPGRADE_HANDOFF_VERSION")
    return int(found[1])


def broken_source_answers_support_flags(source=BROKEN_C):
    """True when the synthetic broken candidate answers every Direct Sync support flag."""
    return all(flag in source for flag in BROKEN_SUPPORT_FLAGS)


def compile_broken_binary(folder, *, name, version, home_format, handoff, source_text=BROKEN_C):
    """Compile one synthetic broken binary. Used by the updater proof and its unit check."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    source = folder / "broken.c"
    source.write_text(source_text)
    binary = folder / name
    flags = [f'-DNAME="{name}"', f'-DVERSION="{version}"',
             f'-DACCEPTED="format={int(home_format)}\\n"', f"-DHANDOFF={int(handoff)}"]
    done = subprocess.run(["cc", "-O1", *flags, "-o", str(binary), str(source)],
                          capture_output=True, text=True, timeout=120, check=False)
    require(done.returncode == 0, f"cc failed: {done.stderr[-500:]}")
    source.unlink(missing_ok=True)
    return binary


def broken_pair(host, folder, version):
    folder.mkdir()
    # The broken candidate says it opens the home and supports Direct Sync: its home format is
    # the writer format of a store marker (`writer=<n>` and `min_reader=<n>`), and it answers
    # --supports-direct-sync so a Direct Sync home proceeds to the switch and rollback.
    marker = next((host.home / "databases").glob("*/data/home-format"), None)
    require(marker is not None, "the home has no home marker")
    found = re.match(rb"writer=([1-9][0-9]*)\n", marker.read_bytes())
    require(found is not None, f"{marker} is not a home marker")
    for name in ("lastdb", "lastdbd"):
        binary = compile_broken_binary(
            folder, name=name, version=version, home_format=int(found[1]),
            handoff=upgrade_handoff_version())
        subprocess.run(["codesign", "--force", "--sign", "-", str(binary)], check=True, timeout=60)
    return folder
