#!/usr/bin/env python3
"""Publish throwaway apps with dependencies to DEV next; verify the signed rank.

Tom-approved ranking (2026-12-01): scores come only from signed manifests.
This proof exercises the lastdb CLI path that copies manifest `dependencies`
into the signed publish body, then reads the registry's KMS-signed
`v1/rank/next/api/1.json` and verifies it with the pinned list key.

The standing DEV node identity seed is read from standard input (LastSecrets
`lastdb-dev-app-registry-node-identity-seed-20261201`). No key file and no
`EXEMEM_DEV_API_KEY`. The script builds a fresh home, starts `lastdbd`,
publishes two temporary apps from clean git checkouts (base + dependent),
checks both listings, verifies the rank document shows the dependency link,
withdraws both apps, revokes the developer key, and removes the home.

    env -u OBS_SENTRY_DSN lastsecrets get lastdb-dev-app-registry-node-identity-seed-20261201 | \\
      python3 scripts/operations/app_dependencies_rank_proof.py \\
        --bin-dir target/debug --output \"$RUNNER_TEMP/app-rank-proof\"
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

ACCOUNT = "c31273ae73b0eae74ba336e0559d106d"
PUBLISHER_KEY = "xvVDMFJBvn9FwmVR0VvoCUK+Hsdqk0MrM2mxfbi+A50="
DEV_API = "https://kn2b53tt1c.execute-api.us-east-1.amazonaws.com"
DEV_INDEX = "https://lastdb-app-registry-dev-152335099025.s3.us-east-1.amazonaws.com/v1/lists"
DEV_RANK = "https://lastdb-app-registry-dev-152335099025.s3.us-east-1.amazonaws.com/v1/rank"
LIST_KEY = "3xySKyIR6nD2GjBXq15Jp6UtkasK2+OAhCUEvBd60sw="
SOURCE = "https://github.com/EdgeVector/lastdb.git"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class DevHTTPError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f"DEV HTTP {code}")


def request(url, payload=None, bearer=None, method=None):
    headers = {"Content-Type": "application/json", "User-Agent": "lastdb-app-rank-proof"}
    if bearer is not None:
        headers["Authorization"] = "Bearer " + bearer
    req = urllib.request.Request(
        url,
        data=None if payload is None else json.dumps(payload).encode(),
        headers=headers,
        method=method,
    )
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=45) as response:
            raw = response.read(3 * 1024 * 1024 + 1)
            if len(raw) > 3 * 1024 * 1024:
                raise RuntimeError("DEV response exceeded its bound")
            if not raw:
                return None
            return json.loads(raw)
    except urllib.error.HTTPError as exc:
        raise DevHTTPError(exc.code) from None


def signed_object(base_url):
    http = urllib.request.build_opener(NoRedirect)
    with http.open(base_url, timeout=30) as response:
        data = response.read(2 * 1024 * 1024 + 1)
    envelope = request(base_url + ".sig")
    public = base64.b64decode(LIST_KEY)
    digest = hashlib.sha256(data).hexdigest()
    if (
        len(data) > 2 * 1024 * 1024
        or envelope.get("alg") != "ed25519"
        or envelope.get("key_id") != hashlib.sha256(public).hexdigest()
        or envelope.get("payload_sha256") != digest
    ):
        raise RuntimeError("DEV signed envelope differs")
    Ed25519PublicKey.from_public_bytes(public).verify(
        base64.b64decode(envelope["sig"]), digest.encode()
    )
    return json.loads(data), digest


def write_app(root: Path, app_id: str, dependencies: list[str]) -> Path:
    source = root / app_id
    source.mkdir(mode=0o700)
    manifest = {
        "app_id": app_id,
        "version": "0.0.1",
        "audience": "public",
        "metadata": {
            "display_name": f"Rank proof {app_id}",
            "description": "Synthetic DEV listing used only to prove dependencies and rank.",
        },
        "dependencies": dependencies,
        "access": {"read": [], "write": [], "extensions": []},
        "schemas": [],
    }
    (source / "lastdb-app.json").write_text(json.dumps(manifest, indent=2) + "\n")
    subprocess.run(["git", "init", "-q"], cwd=source, check=True)
    subprocess.run(["git", "remote", "add", "origin", SOURCE], cwd=source, check=True)
    subprocess.run(["git", "add", "lastdb-app.json"], cwd=source, check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.email=rank-proof@example.invalid",
            "-c",
            "user.name=rank-proof",
            "commit",
            "-q",
            "-m",
            f"rank proof {app_id}",
        ],
        cwd=source,
        check=True,
    )
    return source


class Proof:
    def __init__(self, bin_dir: Path, output: Path):
        self.lastdb = bin_dir / "lastdb"
        self.daemon = bin_dir / "lastdbd"
        self.output = output
        self.root = Path(tempfile.mkdtemp(prefix="ldb-rank-", dir="/tmp")).resolve()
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
            "ENVIRONMENT": "dev",
            "EXEMEM_ENV": "dev",
            "LAST_STACK_APPS_OFF": "1",
            "LASTDB_SUPPRESS_RECOVERY_PHRASE": "1",
        }
        self.process = None
        self.log = None
        self.api_version = None
        self.bearer = None
        self.key_prefix = None
        self.base_id = None
        self.dep_id = None
        self.published = []

    def cli(self, *args, stdin=None, timeout=180):
        done = subprocess.run(
            [str(self.lastdb), *args],
            env=self.env,
            input=stdin,
            capture_output=True,
            timeout=timeout,
        )
        if done.returncode:
            reason = (done.stderr.decode("utf-8", "replace").strip().splitlines() or ["no output"])[
                -1
            ]
            raise RuntimeError(
                f"lastdb {' '.join(args[:6])} failed (exit {done.returncode}): {reason[:400]}"
            )
        return done.stdout.decode()

    def build_home(self, seed_text: str):
        receipt = json.loads(
            self.cli(
                "admin",
                "backup",
                "recover-credentials-home",
                "--into",
                str(self.home),
                "--env",
                "dev",
                "--expected-user-hash",
                ACCOUNT,
                "--identity-seed-stdin",
                "--json",
                stdin=seed_text.encode(),
            )
        )
        if (
            receipt.get("ok") is not True
            or receipt.get("account_id") != ACCOUNT
            or receipt.get("environment") != "dev"
        ):
            raise RuntimeError("DEV proof home was not built for the standing DEV account")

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
                raise RuntimeError("DEV node exited before health")
            done = subprocess.run(
                [str(self.lastdb), "--data-dir", str(self.home), "status", "--json"],
                env=self.env,
                capture_output=True,
                timeout=30,
            )
            if done.returncode == 0:
                return
            time.sleep(0.2)
        raise RuntimeError("DEV node did not become healthy")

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

    def developer_key(self):
        reply = json.loads(
            self.cli("--data-dir", str(self.home), "cloud", "developer-key", "create", "--json")
        )
        if (
            reply.get("environment") != "dev"
            or not str(reply.get("key", "")).startswith("em_")
            or not reply.get("prefix")
        ):
            raise RuntimeError("developer key reply differs")
        self.bearer, self.key_prefix = reply["key"], reply["prefix"]

    def publish_app(self, source: Path, expected_deps: list[str]):
        prepared = self.output / f"{source.name}-prepared.json"
        self.cli(
            "--data-dir",
            str(self.home),
            "app",
            "publish",
            "--env",
            "dev",
            "--channel",
            "next",
            "--manifest",
            str(source / "lastdb-app.json"),
            "--prepare",
            str(prepared),
        )
        payload = json.loads(prepared.read_text())
        if payload.get("dependencies") != expected_deps:
            raise RuntimeError(
                f"prepare did not copy dependencies for {source.name}: "
                f"{payload.get('dependencies')!r}"
            )
        self.api_version = payload["api_version"]
        listed = json.loads(
            self.cli(
                "--data-dir",
                str(self.home),
                "app",
                "publish",
                "--env",
                "dev",
                "--channel",
                "next",
                "--manifest",
                str(source / "lastdb-app.json"),
                "--json",
            )
        )
        if listed.get("status") != "listed":
            raise RuntimeError(f"DEV did not list {source.name}")
        self.published.append(payload["app_id"])
        apps = signed_object(f"{DEV_INDEX}/next/api/{self.api_version}.json")[0]["apps"]
        match = next((row for row in apps if row["app_id"] == payload["app_id"]), None)
        if not match:
            raise RuntimeError(f"{payload['app_id']} missing from the signed DEV list")
        if match.get("dependencies") != expected_deps:
            raise RuntimeError(
                f"signed list dependencies differ for {payload['app_id']}: "
                f"{match.get('dependencies')!r}"
            )
        if match.get("publisher_key") != PUBLISHER_KEY or match.get("publisher_account") != ACCOUNT:
            raise RuntimeError("listing is not under the standing DEV node key/account")
        return match

    def verify_rank(self):
        document, digest = signed_object(f"{DEV_RANK}/next/api/1.json")
        if (
            document.get("rank_version") != 1
            or document.get("channel") != "next"
            or document.get("api_version") != 1
        ):
            raise RuntimeError("DEV rank document belongs to another interface")
        apps = {row["app_id"]: row for row in document.get("apps", [])}
        if self.base_id not in apps or self.dep_id not in apps:
            raise RuntimeError("throwaway apps missing from the signed DEV rank")
        dependent = apps[self.dep_id]
        if dependent["links"]["dependency"] < 1:
            raise RuntimeError("dependent throwaway lacks a dependency link in the rank")
        return {
            "seq": document["seq"],
            "payload_sha256": digest,
            "base_score": apps[self.base_id]["score"],
            "dependent_score": dependent["score"],
            "dependency_links": dependent["links"]["dependency"],
            "schema_count": len(document.get("schemas", [])),
        }

    def withdraw_all(self):
        if self.bearer is None or self.api_version is None:
            return
        for app_id in list(self.published):
            try:
                reply = request(
                    f"{DEV_API}/v1/apps/{app_id}/withdraw",
                    {"channel": "next", "api_version": self.api_version},
                    bearer=self.bearer,
                )
                if reply and reply.get("status") != "withdrawn":
                    raise RuntimeError(f"DEV did not withdraw {app_id}")
            except DevHTTPError as exc:
                if exc.code != 404:
                    raise
        apps = signed_object(f"{DEV_INDEX}/next/api/{self.api_version}.json")[0]["apps"]
        leftover = [app_id for app_id in self.published if any(row["app_id"] == app_id for row in apps)]
        if leftover:
            raise RuntimeError(f"throwaway apps remain on the signed DEV list: {leftover}")

    def close(self):
        try:
            self.stop()
        finally:
            if self.bearer is not None and self.key_prefix is not None:
                try:
                    self.cli(
                        "--data-dir",
                        str(self.home),
                        "cloud",
                        "developer-key",
                        "revoke",
                        self.key_prefix,
                    )
                except Exception:
                    pass
            if (
                self.root.parent != Path("/tmp").resolve()
                or not self.root.name.startswith("ldb-rank-")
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
    if os.environ.get("EXEMEM_DEV_API_KEY"):
        raise SystemExit("Unset EXEMEM_DEV_API_KEY: this proof publishes with the standing DEV node")
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=False)
    if request(DEV_API + "/v1/health").get("environment") != "dev":
        raise SystemExit("The registry target is not DEV")
    seed_text = sys.stdin.read(129)
    if not seed_text.strip():
        raise SystemExit("Expected the standing DEV node identity seed on standard input")

    proof = Proof(args.bin_dir.resolve(strict=True), args.output)
    result = {"environment": "dev", "channel": "next", "complete": False, "errors": []}
    try:
        proof.build_home(seed_text)
        proof.start()
        proof.developer_key()
        suffix = hashlib.sha256(os.urandom(16)).hexdigest()[:8]
        proof.base_id = f"rank-base-{suffix}"
        proof.dep_id = f"rank-dep-{suffix}"
        base_src = write_app(proof.root, proof.base_id, [])
        dep_src = write_app(proof.root, proof.dep_id, [proof.base_id])
        result["apps"] = [proof.base_id, proof.dep_id]
        proof.publish_app(base_src, [])
        proof.publish_app(dep_src, [proof.base_id])
        result["rank"] = proof.verify_rank()
        proof.withdraw_all()
        result["withdrawn"] = True
        result["complete"] = True
        print(
            f"DEV rank proof: published {proof.dep_id} depending on {proof.base_id}, "
            f"verified signed rank seq {result['rank']['seq']}, withdrew both listings",
            flush=True,
        )
    except BaseException as exc:
        result["errors"].append(str(exc) or type(exc).__name__)
        try:
            proof.withdraw_all()
            result["withdrawn"] = True
        except Exception as cleanup:
            result["errors"].append(f"withdraw cleanup: {cleanup}")
        raise
    finally:
        try:
            proof.close()
            result["home_removed"] = True
        except Exception as exc:
            result["errors"].append(str(exc))
        forbidden = [value.encode() for value in (proof.bearer, seed_text.strip()) if value]
        for path in args.output.iterdir():
            if path.is_file() and path.suffix not in (".gz", ".zip"):
                if any(secret in path.read_bytes() for secret in forbidden):
                    path.unlink()
                    result["errors"].append("Removed secret-bearing evidence before upload")
        (args.output / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    if not result["complete"] or result["errors"]:
        raise SystemExit("app dependencies rank proof failed; see result.json")


if __name__ == "__main__":
    main()
