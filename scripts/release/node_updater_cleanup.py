"""Ownership and observed cleanup for the real macOS CI updater operation."""
import os
from pathlib import Path
import plistlib
import re
import shutil
import stat
import subprocess
import time

from launchd_labels import label_for

LABELS = ("com.edgevector.lastdb-app-registry", "com.edgevector.lastdbd")
DAEMON_ENV = {"LASTDB_ISOLATED_COPY": "1", "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1",
              "LASTDB_ENV": "dev", "RUST_MIN_STACK": "16777216"}


class CleanupFailure(RuntimeError):
    pass


def safe_error(error):
    return str(error) if isinstance(error, CleanupFailure) else type(error).__name__


def need(ok, message):
    if not ok:
        raise CleanupFailure(message)


def ctl(*args):
    try:
        return subprocess.run(["/bin/launchctl", *args], capture_output=True, timeout=120)
    except Exception as error:
        # In particular, TimeoutExpired.cmd for setenv can hold a prior value.
        raise CleanupFailure(f"launchctl {args[0]}: {type(error).__name__}") from None


def environment_value(name):
    result = ctl("getenv", name)
    need(result.returncode == 0 and not result.stderr, f"launchctl getenv {name} did not prove its baseline")
    if not result.stdout:
        return None
    need(result.stdout.endswith(b"\n"), f"launchctl getenv {name} has an unsupported result")
    return os.fsdecode(result.stdout[:-1])  # Distinguish absent from a present empty value.


def job(label):
    target = f"gui/{os.getuid()}/{label}"
    result = ctl("print", target)
    if result.returncode:
        need(re.search(rb"Could not find (?:specified )?service", result.stderr),
             f"loaded state is unknown for {label}")
        return None
    need(len(result.stdout) <= 65536, f"loaded state is oversized for {label}")
    text = os.fsdecode(result.stdout)
    need(text.splitlines()[0] == target + " = {", f"loaded state has another target for {label}")
    fields = {}
    for name in ("path", "program"):
        values = re.findall(r"^\t" + name + r" = ([^\r\n]+)$", text, re.MULTILINE)
        need(len(values) == 1, f"loaded {name} is unknown for {label}")
        fields[name] = values[0]
    blocks = re.findall(r"^\targuments = \{\n((?:\t\t[^\r\n]*\n)*)\t\}$", text, re.MULTILINE)
    need(len(blocks) == 1, f"loaded arguments are unknown for {label}")
    fields["arguments"] = [line[2:] for line in blocks[0].splitlines()]
    pids = re.findall(r"^\tpid = ([0-9]+)$", text, re.MULTILINE)
    need(len(pids) <= 1, f"loaded process is ambiguous for {label}")
    fields["pid"] = int(pids[0]) if pids else None
    return fields


def identity(path):
    info = path.lstat()
    need(info.st_uid == os.getuid(), "an owned cleanup path changed owner")
    return info.st_dev, info.st_ino


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


class OwnedCleanup:
    def __init__(self, os_home=None):
        self.os_home = Path(os_home or os.environ["HOME"]).resolve(strict=True)
        self.plists = {label: self.os_home / "Library/LaunchAgents" / (label + ".plist") for label in LABELS}
        self.launcher = self.os_home / ".local/bin/lastdb"
        self.poll_state = self.os_home / ".local/state/lastdb-app-registry"
        for label, path in self.plists.items():
            need(job(label) is None and not os.path.lexists(path), f"pre-existing {label} is not owned by this proof")
        need(not os.path.lexists(self.launcher), "pre-existing lastdb launcher is not owned by this proof")
        need(not os.path.lexists(self.poll_state), "pre-existing registry poll state is not owned by this proof")
        self.links, self.baselines, self.attempted, self.processes = {}, {}, set(), []
        self.files, self.link_tokens, self.job_pids, self.created_jobs = {}, {}, set(), set()
        self.poll_identity = None

    def bind(self, root, home):
        self.root, self.home = root, home
        # A home other than ~/.lastdb gets suffixed job names (launchd_labels.py).
        # A build from before the suffix (a pinned older nightly) still installs the plain label.
        self.labels = {base: (base,) if home == self.os_home / ".lastdb" else (base, label_for(base, home))
                       for base in LABELS}
        self.plists = {label: self.os_home / "Library/LaunchAgents" / (label + ".plist")
                       for pair in self.labels.values() for label in dict.fromkeys(pair)}
        self.root_identity = identity(root)
        self.links[self.launcher] = str(home / "current/lastdb")

    def prepare(self):
        need(not self.baselines, "launchctl environment was already prepared")
        self.baselines = {name: environment_value(name) for name in DAEMON_ENV}
        for name, value in DAEMON_ENV.items():
            self.attempted.add(name)  # Also undo a setenv that changed state before failing.
            need(ctl("setenv", name, value).returncode == 0, f"launchctl setenv {name} failed")
            need(environment_value(name) == value, f"launchctl setenv {name} did not take effect")

    def reserve_links(self, names):
        for name in names:
            need(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", name), "app command name is invalid")
            path = self.launcher.parent / name
            need(path not in self.links and not os.path.lexists(path), f"pre-existing command {name} is not owned")
            self.links[path] = str(self.launcher)

    def make_launcher(self, target):
        target = Path(target).resolve(strict=True)
        need(target.is_file(), "the owned launcher target is not a file")
        need(not os.path.lexists(self.launcher), "lastdb launcher appeared before creation")
        self.launcher.parent.mkdir(parents=True, exist_ok=True)
        self.links[self.launcher] = str(target)
        self.launcher.symlink_to(target)
        self.link_tokens[self.launcher] = identity(self.launcher)

    def owned_plist(self, label, path):
        need(stat.S_ISREG(path.lstat().st_mode), f"{label} plist is not an owned regular file")
        token, data = identity(path), path.read_bytes()
        doc = plistlib.loads(data)
        need(doc.get("Label") == label, f"{label} plist changed label")
        argv, env = doc.get("ProgramArguments"), doc.get("EnvironmentVariables", {})
        if label.startswith("com.edgevector.lastdbd"):
            need(argv == [str(self.home / "current/lastdbd")] and env.get("LASTDB_HOME") == str(self.home),
                 "daemon plist does not belong to this generated home")
        else:
            need(isinstance(argv, list) and len(argv) == 4 and argv[:2] == ["/bin/sh", "-c"]
                 and argv[-1] == str(self.launcher) and env.get("HOME") == str(self.os_home)
                 and env.get("LASTDB_APP_REGISTRY_POLL") == "1", "registry poll plist is not owned")
        return token, data, argv

    def observe_poll_state(self, updating=True):
        if os.path.lexists(self.poll_state):
            need(any(label in self.created_jobs for label in self.labels["com.edgevector.lastdb-app-registry"]),
                 "poll state has no observed owned producer; preserving it")
            need(self.poll_state.is_dir() and not self.poll_state.is_symlink(), "poll state is not an owned directory")
            token = identity(self.poll_state)
            need(updating or self.poll_identity is None or token == self.poll_identity,
                 "poll state directory was replaced")
            self.poll_identity = token

    def observe(self, updating=True, include_poll_state=True):
        """Record resources after this Host's real product command, not by a directory sweep."""
        self.job_pids = {pid for pid in self.job_pids if alive(pid)}
        for label, path in self.plists.items():
            if os.path.lexists(path):
                record = self.owned_plist(label, path)
                need(updating or path not in self.files or record == self.files[path], f"{label} plist was replaced")
                self.files[path] = record
            observed = job(label)
            if observed is not None:
                record = self.files.get(path)
                need(record and observed["path"] == str(path) and observed["arguments"] == record[2]
                     and observed["program"] == record[2][0], f"loaded {label} is not this proof's job")
                self.created_jobs.add(label)
                if observed["pid"] is not None:
                    self.job_pids.add(observed["pid"])
        for path, target in self.links.items():
            if os.path.lexists(path):
                need(path.is_symlink() and os.readlink(path) == target, f"command {path.name} is not owned")
                token = identity(path)
                need(updating or path not in self.link_tokens or token == self.link_tokens[path],
                     f"command {path.name} was replaced")
                self.link_tokens[path] = token
        if include_poll_state:
            self.observe_poll_state(updating=updating)

    def stop_jobs(self, files):
        errors = []
        for label, path in self.plists.items():
            try:
                observed = job(label)
                record = self.owned_plist(label, path) if os.path.lexists(path) else None
                if record:
                    need(path not in self.files or record == self.files[path], f"{label} plist was replaced")
                    files[path] = record[:2]
                if observed is None:
                    continue
                need(record and observed["path"] == str(path) and observed["arguments"] == record[2]
                     and observed["program"] == record[2][0], f"loaded {label} is not this proof's job")
                self.created_jobs.add(label)
                if observed["pid"] is not None:
                    self.job_pids.add(observed["pid"])
                result = ctl("bootout", f"gui/{os.getuid()}/{label}")
                # launchctl bootout can exit 3 (ESRCH), 36 (EINPROGRESS), or 113 when a periodic
                # job exits or is already unloading; accept it if launchd confirms the job is gone.
                if result.returncode not in (0, 3, 36, 113) and job(label) is not None:
                    raise CleanupFailure(f"launchctl bootout {label} failed (exit {result.returncode})")
                deadline = time.monotonic() + 90
                while job(label) is not None:
                    need(time.monotonic() < deadline,
                         f"owned {label} still exists (bootout exit {result.returncode})")
                    time.sleep(1)
            except Exception as error:
                errors.append(f"job {label}: {safe_error(error)}")
        return errors

    def stop_processes(self):
        errors = []
        for process in self.processes:
            try:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=60)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=30)
                        raise CleanupFailure("an owned plain daemon required a forced stop") from None
                need(process.poll() is not None, "an owned plain daemon still exists")
            except Exception as error:
                errors.append(f"owned plain daemon: {safe_error(error)}")
        deadline = time.monotonic() + 90
        while True:
            self.job_pids = {pid for pid in self.job_pids if alive(pid)}
            if not self.job_pids:
                break
            if time.monotonic() >= deadline:
                errors.append("an observed owned service process still exists")
                break
            time.sleep(1)
        return errors

    def restore_environment(self):
        errors = []
        for name in sorted(self.attempted):
            try:
                old, current = self.baselines[name], environment_value(name)
                need(current in (old, DAEMON_ENV[name]), f"launchctl {name} has a foreign replacement")
                if current != old:
                    args = ("unsetenv", name) if old is None else ("setenv", name, old)
                    need(ctl(*args).returncode == 0, f"launchctl restore {name} failed")
                need(environment_value(name) == old, f"launchctl {name} was not restored")
            except Exception as error:
                errors.append(f"environment {name}: {type(error).__name__}")
        return errors

    def remove_files(self, files):
        # Check every selected file/link before removing any; preserve foreign replacements.
        for path, (token, data) in files.items():
            need(identity(path) == token and path.read_bytes() == data, "an owned plist changed during cleanup")
        for path, target in self.links.items():
            if os.path.lexists(path):
                token = identity(path)
                need(path not in self.link_tokens or token == self.link_tokens[path], f"command {path.name} was replaced")
                need(path.is_symlink() and os.readlink(path) == target, f"command {path.name} has a foreign replacement")
        for path, (token, data) in files.items():
            need(identity(path) == token and path.read_bytes() == data, "an owned plist changed during cleanup")
            path.unlink()
            need(not os.path.lexists(path), "an owned plist remains")
        for path, target in self.links.items():
            if os.path.lexists(path):
                expected = self.link_tokens.get(path)
                need((expected is None or identity(path) == expected)
                     and path.is_symlink() and os.readlink(path) == target,
                     f"command {path.name} changed during cleanup")
                path.unlink()
            need(not os.path.lexists(path), f"owned command {path.name} remains")

    def cleanup(self):
        errors, files = [], {}
        try:
            self.observe(updating=False, include_poll_state=False)
        except Exception as error:
            errors.append(f"resource ownership: {safe_error(error)}")
        try:
            need(not self.root.is_symlink() and identity(self.root) == self.root_identity
                 and self.root.parent == Path("/tmp").resolve() and self.root.name.startswith("lu-"),
                 "generated root identity changed; preserving it")
            errors.extend(self.stop_jobs(files))
            errors.extend(self.stop_processes())
        except Exception as error:
            errors.append(f"owned shutdown: {safe_error(error)}")
        try:
            # Observe poll_state after all LaunchAgents and processes have stopped so a periodic
            # poll firing right before bootout cannot trigger a TOCTOU failure.
            self.observe_poll_state(updating=False)
        except Exception as error:
            errors.append(f"resource ownership: {safe_error(error)}")
        errors.extend(self.restore_environment())
        if not errors:
            try:
                if os.path.lexists(self.poll_state):
                    need(self.poll_state.is_dir() and not self.poll_state.is_symlink(), "poll state is not an owned directory")
                    need(self.poll_identity is not None and identity(self.poll_state) == self.poll_identity,
                         "poll state is not this proof's observed directory")
                self.remove_files(files)
                if os.path.lexists(self.poll_state):
                    shutil.rmtree(self.poll_state)
                    need(not os.path.lexists(self.poll_state), "owned poll state remains")
                need(identity(self.root) == self.root_identity, "generated root changed before removal")
                shutil.rmtree(self.root)
                need(not os.path.lexists(self.root), "owned generated root remains")
                for label, path in self.plists.items():
                    need(job(label) is None and not os.path.lexists(path), f"owned {label} remains after removal")
                need(not any(alive(pid) for pid in self.job_pids), "an owned service process remains after removal")
                for name in sorted(self.attempted):
                    need(environment_value(name) == self.baselines[name], f"launchctl {name} changed after restoration")
            except Exception as error:
                errors.append(f"owned files: {safe_error(error)}")
        if errors:
            raise CleanupFailure("; ".join(errors)) from None
        return sorted(self.created_jobs)
