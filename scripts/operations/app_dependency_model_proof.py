#!/usr/bin/env python3
"""Prove app dependencies + indexer opt-in on a fresh local node.

No registry publish (install still clones a public GitHub SHA). This proof:

1. Starts lastdbd on a generated home.
2. `lastdb app publish --prepare` refuses a manifest without `access`.
3. Prepare succeeds with `access`, `dependencies`, optional `indexers`, and
   `indexer: true`; the prepared body includes those fields for signing.
4. Registers an owner and an indexer on the owner socket, then registers the
   merged indexer read grant the installer syncs when both are present, and
   checks `app-grants.json`.

    python3 scripts/operations/app_dependency_model_proof.py \\
      --bin-dir target/debug --output \"$RUNNER_TEMP/app-dep-model-proof\"
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time


SOURCE = "https://github.com/EdgeVector/lastdb.git"


class Proof:
    def __init__(self, bin_dir: Path, output: Path):
        self.lastdb = bin_dir / "lastdb"
        self.daemon = bin_dir / "lastdbd"
        self.output = output
        self.root = Path(tempfile.mkdtemp(prefix="ldb-dep-", dir="/tmp")).resolve()
        self.inode = self.root.stat().st_ino
        self.home = self.root / "home"
        self.os_home = self.root / "os-home"
        self.tmp = self.root / "tmp"
        for path in (self.os_home, self.tmp):
            path.mkdir(mode=0o700)
        keep = {k: v for k, v in os.environ.items() if k in ("PATH", "LANG", "USER", "LOGNAME")}
        self.env = {
            **keep,
            "HOME": str(self.os_home),
            "TMPDIR": str(self.tmp),
            "LASTDB_HOME": str(self.home),
            "LASTDB_APPS_ROOT": str(self.root / "apps"),
            "LAST_STACK_APPS_OFF": "1",
            "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1",
        }
        self.process = None
        self.log = None

    def cli(self, *args, check=True, timeout=120, data_dir=True):
        cmd = [str(self.lastdb)]
        if data_dir:
            cmd.extend(["--data-dir", str(self.home)])
        cmd.extend(args)
        done = subprocess.run(cmd, env=self.env, capture_output=True, timeout=timeout)
        if check and done.returncode:
            err = done.stderr.decode("utf-8", "replace").strip() or done.stdout.decode()
            raise RuntimeError(f"lastdb {' '.join(args[:6])} failed: {err[-500:]}")
        return done

    def init_home(self):
        phrase = self.home / "recovery-phrase.txt"
        self.cli(
            "admin",
            "backup",
            "init",
            "--into",
            str(self.home),
            "--recovery-phrase-out",
            str(phrase),
            "--env",
            "dev",
            "--json",
            data_dir=False,
        )

    def start(self):
        self.log = (self.output / "node.log").open("a")
        self.process = subprocess.Popen(
            [str(self.daemon), "--data-dir", str(self.home)],
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=self.log,
            stderr=self.log,
            start_new_session=True,
        )
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError("node exited before health")
            if self.cli("status", "--json", check=False).returncode == 0:
                return
            time.sleep(0.2)
        raise RuntimeError("node did not become healthy")

    def stop(self):
        if self.process is None:
            return
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)
        if self.log is not None:
            self.log.close()
        self.process = None

    def write_manifest(self, app_id: str, body: dict) -> Path:
        source = self.root / "sources" / app_id
        source.mkdir(parents=True, mode=0o700)
        (source / "lastdb-app.json").write_text(json.dumps(body, indent=2) + "\n")
        subprocess.run(["git", "init", "-q"], cwd=source, check=True)
        subprocess.run(["git", "remote", "add", "origin", SOURCE], cwd=source, check=True)
        subprocess.run(["git", "add", "lastdb-app.json"], cwd=source, check=True)
        subprocess.run(
            ["git", "-c", "user.email=dep-proof@example.invalid",
             "-c", "user.name=dep-proof", "commit", "-q", "-m", app_id],
            cwd=source,
            check=True,
        )
        return source

    def prepare(self, source: Path, out_name: str, check=True):
        out = self.root / "prepared" / out_name
        out.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        done = self.cli(
            "app", "publish", "--channel", "next", "--manifest",
            str(source / "lastdb-app.json"), "--prepare", str(out),
            check=check,
        )
        if out.exists():
            shutil.copy2(out, self.output / out_name)
            payload = json.loads(out.read_text())
        else:
            payload = None
        return done, payload

    def post_owner(self, path: str, body: dict):
        raw = json.dumps(body).encode()
        sock = self.home / "folddb.sock"
        # lastdb has no raw POST helper; use Python unix HTTP.
        import http.client
        import socket as pysock

        class UDS(http.client.HTTPConnection):
            def __init__(self, path):
                super().__init__("localhost")
                self.path = path

            def connect(self):
                self.sock = pysock.socket(pysock.AF_UNIX, pysock.SOCK_STREAM)
                self.sock.connect(self.path)

        conn = UDS(str(sock))
        conn.request("POST", path, body=raw, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        if resp.status >= 400:
            raise RuntimeError(f"POST {path} -> {resp.status}: {data[:400]!r}")
        return json.loads(data) if data else None

    def close(self):
        try:
            self.stop()
        finally:
            if (
                self.root.parent != Path("/tmp").resolve()
                or not self.root.name.startswith("ldb-dep-")
                or self.root.is_symlink()
                or self.root.stat().st_ino != self.inode
            ):
                raise RuntimeError("generated proof home identity changed; refuse cleanup")
            shutil.rmtree(self.root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=False)
    proof = Proof(args.bin_dir.resolve(strict=True), args.output)
    result = {"complete": False, "checks": {}, "errors": []}
    try:
        proof.init_home()
        proof.start()

        bare = proof.write_manifest(
            "dep-bare",
            {
                "app_id": "dep-bare",
                "version": "0.0.1",
                "dependencies": [],
                "schemas": [],
            },
        )
        done, _ = proof.prepare(bare, "bare-prepare.json", check=False)
        err = done.stderr.decode("utf-8", "replace")
        if done.returncode == 0 or "manifest requires access" not in err:
            raise RuntimeError(f"prepare without access should fail early: {err[-400:]}")
        result["checks"]["prepare_requires_access"] = True

        owner = proof.write_manifest(
            "dep-owner",
            {
                "app_id": "dep-owner",
                "version": "0.0.1",
                "dependencies": [],
                "indexers": ["dep-indexer"],
                "access": {"read": [], "write": [], "extensions": []},
                "schemas": [],
            },
        )
        # indexers names an unlisted app → prepare must fail the channel check.
        done, _ = proof.prepare(owner, "owner-bad-indexer.json", check=False)
        err = done.stderr.decode("utf-8", "replace")
        if done.returncode == 0 or "indexer 'dep-indexer' is not a listed app" not in err:
            raise RuntimeError(f"prepare should reject unlisted indexer: {err[-400:]}")
        result["checks"]["prepare_rejects_unlisted_indexer"] = True

        indexer = proof.write_manifest(
            "dep-indexer",
            {
                "app_id": "dep-indexer",
                "version": "0.0.1",
                "dependencies": [],
                "indexer": True,
                "access": {"read": [], "write": [], "extensions": []},
                "schemas": [],
            },
        )
        done, payload = proof.prepare(indexer, "indexer-prepare.json")
        if (
            payload.get("dependencies") != []
            or payload.get("indexer") is not True
            or "access" not in payload
            or "indexers" in payload
        ):
            raise RuntimeError(f"indexer prepare payload differs: {payload}")
        result["checks"]["prepare_indexer_fields"] = True

        # Owner with empty indexers list (no channel lookup of named ids).
        owner_ok = proof.write_manifest(
            "dep-owner-ok",
            {
                "app_id": "dep-owner-ok",
                "version": "0.0.1",
                "dependencies": [],
                "indexers": [],
                "access": {"read": [], "write": [], "extensions": []},
                "schemas": [],
            },
        )
        done, payload = proof.prepare(owner_ok, "owner-prepare.json")
        if payload.get("dependencies") != [] or payload.get("indexers") != []:
            raise RuntimeError(f"owner prepare payload differs: {payload}")
        result["checks"]["prepare_owner_indexers_empty"] = True

        # Node grant shape the installer sync writes for an indexer opt-in.
        proof.post_owner(
            "/api/apps/register",
            {
                "app": "dep-owner-ok",
                "access": {
                    "read": ["dep-owner-ok/Note"],
                    "write": ["dep-owner-ok/Note"],
                    "extensions": [],
                },
            },
        )
        proof.post_owner(
            "/api/apps/register",
            {
                "app": "dep-indexer",
                "access": {"read": [], "write": [], "extensions": []},
            },
        )
        # Merged indexer grant (owner opted in → indexer may read owner writes).
        proof.post_owner(
            "/api/apps/register",
            {
                "app": "dep-indexer",
                "access": {
                    "read": ["dep-owner-ok/Note"],
                    "write": [],
                    "extensions": [],
                },
            },
        )
        grants = json.loads((proof.home / "app-grants.json").read_text())
        indexer_grant = grants["apps"]["dep-indexer"]
        if indexer_grant.get("read") != ["dep-owner-ok/Note"]:
            raise RuntimeError(f"indexer grant differs: {indexer_grant}")
        if "dep-owner-ok" not in grants["apps"]:
            raise RuntimeError("owner grant missing")
        result["checks"]["indexer_read_grant"] = True

        # install.requires is gone: InstallPlan deny_unknown_fields.
        bad_install = {
            "app_id": "dep-requires",
            "version": "0.0.1",
            "dependencies": [],
            "access": {"read": [], "write": [], "extensions": []},
            "schemas": [],
            "install": {
                "requires": ["other"],
                "links": [{"source": "bin/x", "command": "x"}],
                "probe": [{"argv": ["bin/x", "--version"]}],
            },
        }
        (proof.output / "requires-manifest.json").write_text(
            json.dumps(bad_install, indent=2) + "\n"
        )
        # Confirm the example and README no longer teach install.requires.
        example = Path("examples/app-manifest.example.json").read_text()
        if '"requires"' in example or "install.requires" in example:
            raise RuntimeError("example still carries install.requires")
        readme = Path("README.md").read_text()
        if "install.requires" not in readme or "There is no separate `install.requires`" not in readme:
            raise RuntimeError("README does not document the requires removal")
        result["checks"]["docs_drop_requires"] = True

        result["complete"] = True
        print("app dependency model proof passed", flush=True)
    except BaseException as exc:
        result["errors"].append(str(exc) or type(exc).__name__)
        raise
    finally:
        try:
            proof.close()
            result["home_removed"] = True
        except Exception as exc:
            result["errors"].append(str(exc))
        (args.output / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    if not result["complete"] or result["errors"]:
        raise SystemExit("app dependency model proof failed; see result.json")


if __name__ == "__main__":
    main()
