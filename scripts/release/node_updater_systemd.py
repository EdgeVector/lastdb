"""Ownership and observed cleanup for the real Linux CI updater operation (systemd user units).

The counterpart of node_updater_cleanup.OwnedCleanup, which handles launchd.
"""
import os
from pathlib import Path
import shutil
import subprocess
import time

from launchd_labels import label_for
from node_updater_cleanup import (CleanupFailure, DAEMON_ENV, OwnedCleanup, alive, identity, need,
                                  safe_error)

DAEMON = "com.edgevector.lastdbd"
CHECK = "lastdb-upgrade.service"
TIMER = "lastdb-upgrade.timer"


def user_ctl(*args, timeout=120):
    try:
        return subprocess.run(["/usr/bin/systemctl", "--user", *args], capture_output=True, text=True,
                              timeout=timeout, check=False)
    except subprocess.TimeoutExpired:
        raise CleanupFailure(f"systemctl {args[0]} did not finish in {timeout} seconds") from None


def unit_state(unit):
    done = user_ctl("show", "-p", "ActiveState,MainPID", unit)
    need(done.returncode == 0, f"the state of {unit} is unknown")
    fields = dict(line.split("=", 1) for line in done.stdout.splitlines() if "=" in line)
    return fields.get("ActiveState"), int(fields.get("MainPID") or 0)


def manager_environment():
    done = user_ctl("show-environment")
    need(done.returncode == 0, "the environment of the systemd user manager is unknown")
    return {line.split("=", 1)[0] for line in done.stdout.splitlines()}


class SystemdCleanup(OwnedCleanup):
    def __init__(self, os_home=None):
        need(os_home is None, "the Linux updater proof uses a home of its own, not ~/.lastdb")
        runtime = f"/run/user/{os.getuid()}"
        os.environ.setdefault("XDG_RUNTIME_DIR", runtime)
        os.environ.setdefault("DBUS_SESSION_BUS_ADDRESS", f"unix:path={runtime}/bus")
        state = user_ctl("is-system-running").stdout.strip()
        need(state in ("running", "degraded"), f"no systemd user manager here ({state or 'no answer'})")
        self.os_home = Path(os.environ["HOME"]).resolve(strict=True)
        self.unit_dir = self.os_home / ".config/systemd/user"
        self.launcher = self.os_home / ".local/bin/lastdb"
        for unit in (DAEMON + ".service", CHECK, TIMER):
            need(not os.path.lexists(self.unit_dir / unit), f"pre-existing {unit} is not owned by this proof")
        need(not os.path.lexists(self.launcher), "pre-existing lastdb launcher is not owned by this proof")
        self.links, self.baselines, self.attempted, self.processes = {}, {}, set(), []
        self.files, self.link_tokens, self.job_pids, self.created_jobs = {}, {}, set(), set()

    def bind(self, root, home):
        self.root, self.home = root, home
        # A build from before the suffixed names installs the plain one.
        self.labels = {DAEMON: (DAEMON, label_for(DAEMON, home))}
        self.daemon_units = [label + ".service" for label in self.labels[DAEMON]]
        self.root_identity = identity(root)
        self.links[self.launcher] = str(home / "current/lastdb")

    def units(self):
        return [TIMER, CHECK, *self.daemon_units]

    def prepare(self):
        need(not self.baselines, "the systemd environment was already prepared")
        present = manager_environment() & set(DAEMON_ENV)
        need(not present, f"the systemd user manager already sets {sorted(present)}")
        self.baselines = {name: None for name in DAEMON_ENV}
        self.attempted.update(DAEMON_ENV)
        need(user_ctl("set-environment", *[f"{k}={v}" for k, v in DAEMON_ENV.items()]).returncode == 0,
             "systemctl set-environment failed")

    def owned_unit(self, unit):
        path = self.unit_dir / unit
        need(path.is_file() and not path.is_symlink(), f"{unit} is not an owned regular file")
        data = path.read_bytes()
        if unit != TIMER:  # The timer names no home; it only starts CHECK, which does.
            program = "lastdb upgrade --auto" if unit == CHECK else "lastdbd"
            lines = data.decode().splitlines()
            need(f"ExecStart={self.home}/current/{program}" in lines
                 and f"Environment=LASTDB_HOME={self.home}" in lines, f"{unit} belongs to another home")
        return identity(path), data

    def observe(self, updating=True, include_poll_state=True):
        """Record the units and links that this Host's real product command made."""
        self.job_pids = {pid for pid in self.job_pids if alive(pid)}
        for unit in self.units():
            path = self.unit_dir / unit
            if not os.path.lexists(path):
                continue
            record = self.owned_unit(unit)
            need(updating or path not in self.files or record == self.files[path], f"{unit} was replaced")
            self.files[path] = record
            self.created_jobs.add(unit)
            # A timer has no main process; a check that runs now ends by itself.
            pid = unit_state(unit)[1] if unit != TIMER else 0
            if pid:
                self.job_pids.add(pid)
        for path, target in self.links.items():
            if os.path.lexists(path):
                need(path.is_symlink() and os.readlink(path) == target, f"command {path.name} is not owned")
                self.link_tokens[path] = identity(path)

    def stop_jobs(self, files):
        errors = []
        for unit in self.units():  # The timer first, so that it starts no new check.
            path = self.unit_dir / unit
            try:
                if not os.path.lexists(path):
                    continue
                files[path] = self.owned_unit(unit)
                # A daemon may take its whole stop window. `disable` also removes the start-at-login link.
                user_ctl("disable", "--now", unit, timeout=700)
                deadline = time.monotonic() + 90
                while unit_state(unit)[0] not in ("inactive", "failed"):
                    need(time.monotonic() < deadline, f"owned {unit} still runs")
                    time.sleep(1)
                user_ctl("reset-failed", unit)
            except Exception as error:
                errors.append(f"unit {unit}: {safe_error(error)}")
        return errors

    def restore_environment(self):
        if not self.attempted:
            return []
        try:
            need(user_ctl("unset-environment", *sorted(self.attempted)).returncode == 0
                 and not manager_environment() & self.attempted, "the systemd environment was not restored")
        except Exception as error:
            return [f"environment: {safe_error(error)}"]
        return []

    def verify_absent(self):
        need(user_ctl("daemon-reload").returncode == 0, "systemctl daemon-reload failed")
        for unit in self.units():
            left = [path for path in (self.unit_dir / unit, self.unit_dir / "default.target.wants" / unit,
                                      self.unit_dir / "timers.target.wants" / unit) if os.path.lexists(path)]
            need(not left and unit_state(unit)[0] == "inactive", f"owned {unit} remains after removal")
        need(not any(alive(pid) for pid in self.job_pids), "an owned service process remains after removal")

    def cleanup(self):
        errors, files = [], {}
        try:
            self.observe(updating=False)
            need(not self.root.is_symlink() and identity(self.root) == self.root_identity
                 and self.root.parent == Path("/tmp").resolve() and self.root.name.startswith("lu-"),
                 "generated root identity changed; preserving it")
        except Exception as error:
            errors.append(f"resource ownership: {safe_error(error)}")
        errors.extend(self.stop_jobs(files))
        errors.extend(self.stop_processes())
        errors.extend(self.restore_environment())
        if not errors:
            try:
                self.remove_files(files)
                self.verify_absent()
                shutil.rmtree(self.root)
                need(not os.path.lexists(self.root), "owned generated root remains")
            except Exception as error:
                errors.append(f"owned files: {safe_error(error)}")
        if errors:
            raise CleanupFailure("; ".join(errors)) from None
        return sorted(self.created_jobs)
