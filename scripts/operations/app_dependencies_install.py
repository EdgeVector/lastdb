"""Drive dependency installs through the real CLI and a signed local registry in CI.

The caller builds a CI-only CLI with the ephemeral catalog key pinned, just as
dev_session_quickstart.py does. Every source, identity and node belongs to this
operation. No cloud endpoint or primary data is used.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from app_dependencies_install_isolation import catalog_entry_isolation
from dev_session_quickstart import encode, json_bytes, require

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dev.processes import socket_request  # noqa: E402

PEOPLE, ORG, LEAF = "dependency-people", "dependency-org", "dependency-leaf"


class Operation:
    def __init__(self, root, cli, catalog):
        self.root, self.cli, self.catalog = root, str(cli), catalog
        self.home, self.index = root / "h", root / "index"
        self.bin = self.home / ".local/bin"
        self.bin.mkdir(parents=True)
        (self.bin / "lastdb").symlink_to(cli)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("LASTDB_")}
        self.env.update(HOME=str(self.home), PATH=str(self.bin) + os.pathsep + self.env["PATH"],
                        GIT_CONFIG_GLOBAL=str(self.home / ".gitconfig"), GIT_CONFIG_NOSYSTEM="1",
                        GIT_TERMINAL_PROMPT="0")
        self.publisher = Ed25519PrivateKey.generate()
        self.seq, self.entries = 0, []
        self.prefix = [self.cli, "dev", "--session", "dependencies"]
        try:
            state = json.loads(self.command(*self.prefix, "up", "--json").stdout)
        except RuntimeError:
            sessions = self.home / ".local/state/lastdb/sessions"
            for log in sessions.glob("*/owner/process.log"):
                with log.open("rb") as stream:
                    stream.seek(max(0, log.stat().st_size - 4096))
                    print(stream.read().decode(errors="replace"), file=sys.stderr)
            subprocess.run([*self.prefix, "down", "--delete"], cwd=self.root, env=self.env,
                           text=True, capture_output=True, timeout=180, check=False)
            raise
        require(state["relay"]["kind"] == "local", "dependency operation needs a local relay")
        node = state["nodes"][0]
        home = Path(node["home"])
        self.apps = home.parent / "apps" / home.name
        self.version = socket_request(node["socket"], "/api/version")

    def command(self, *argv, succeeds=True, extra_env=None):
        result = subprocess.run(argv, cwd=self.root, env={**self.env, **(extra_env or {})},
                                text=True, capture_output=True, timeout=180)
        if (result.returncode == 0) != succeeds:
            raise RuntimeError(f"{' '.join(map(str, argv))}: {result.stdout}\n{result.stderr}")
        return result

    def app(self, *args, succeeds=True, extra_env=None):
        # dev exec intentionally strips LASTDB_* from its own input. Set an
        # updater flag only on the actual CLI process inside the owned session.
        environment = ["/usr/bin/env", *(f"{key}={value}" for key, value in (extra_env or {}).items())]
        return self.command(*self.prefix, "exec", "owner", "--", *environment, self.cli, "app", *args,
                            succeeds=succeeds)

    def install(self, app, *flags, succeeds=True, action="install", extra_env=None):
        return self.app(action, app, "--env", "prod", "--channel", "next", "--index",
                        str(self.index), "--json", *flags, succeeds=succeeds, extra_env=extra_env)

    def release(self, app, version, dependencies=None, fail=False):
        source = self.root / app
        origin = f"https://github.com/lastdb-ci/{app}.git"
        if not source.exists():
            source.mkdir()
            self.command("git", "init", "-q", str(source))
            self.command("git", "-C", str(source), "remote", "add", "origin", origin)
            self.command("git", "config", "--global", f"url.{source.as_uri()}.insteadOf", origin)
        dependencies = dependencies or {}
        executable = source / "run.py"
        executable.write_text(f"#!/usr/bin/env python3\nprint({app + ':' + version!r})\n"
                              + ("raise SystemExit(7)\n" if fail else ""))
        executable.chmod(0o755)
        manifest = {"app_id": app, "version": version, "app_api_version": self.version["app_api_version"],
                    "source": origin, "audience": "public",
                    "metadata": {"display_name": app, "description": f"Dependency operation app {app}."},
                    "dependencies": dependencies, "schemas": [], "contract_surfaces": ["http"],
                    "run": {"runtime": "command", "entrypoint": "run.py"},
                    "access": {"read": [], "write": [], "extensions": []},
                    "install": {"links": [{"source": "run.py", "command": app}],
                                "probe": [{"argv": ["python3", "-B", "run.py"]}]}}
        (source / "lastdb-app.json").write_text(json.dumps(manifest) + "\n")
        self.command("git", "-C", str(source), "add", ".")
        self.command("git", "-C", str(source), "-c", "user.name=LastDB CI", "-c",
                     "user.email=lastdb-ci@example.invalid", "commit", "-qm", f"Release {version}")
        sha = self.command("git", "-C", str(source), "rev-parse", "HEAD").stdout.strip()
        signed = {"app_id": app, "app_version": version, "source": origin, "sha": sha,
                  "api_version": self.version["app_api_version"], "lastdb_build": self.version["build"],
                  "channel": "next", "audience": "public", "dependencies": dependencies,
                  "access": {"read": {}, "write": {}, "extensions": []}}
        entry = {**signed, "publisher_sig": encode(self.publisher.sign(json_bytes(signed))),
                 "publisher_key": encode(self.publisher.public_key().public_bytes_raw()),
                 "publisher_account": "local-dependency-operation", "status": "listed",
                 "published_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        self.entries.append(entry)
        return entry

    def catalog_entries(self, entries=None):
        entries = self.entries if entries is None else entries
        latest = {}
        for entry in entries:
            current = latest.get(entry["app_id"])
            version = lambda row: tuple(map(int, row["app_version"].split(".")))
            if current is None or version(entry) > version(current):
                latest[entry["app_id"]] = entry
        self.seq += 1
        api = self.version["app_api_version"]
        payload = json_bytes({"list_version": 2, "channel": "next", "api_version": api,
                              "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                              "seq": self.seq, "apps": list(latest.values()), "releases": entries})
        target = self.index / "next/api" / str(api) / "releases.signed.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(payload).hexdigest()
        public = self.catalog.public_key().public_bytes_raw()
        signature = {
            "alg": "ed25519", "key_id": hashlib.sha256(public).hexdigest(),
            "payload_sha256": digest, "sig": encode(self.catalog.sign(digest.encode("ascii"))),
        }
        target.write_bytes(json_bytes({"payload": encode(payload), "signature": signature}))

    def receipt(self, app):
        return json.loads((self.apps / app / "current/lastdb-app-install.json").read_text())

    def snapshot(self):
        installed = {}
        if self.apps.exists():
            for root in sorted(self.apps.iterdir()):
                current = root / "current"
                if current.is_symlink():
                    previous = root / "previous"
                    installed[root.name] = {"current": str(current.readlink()),
                                            "previous": str(previous.readlink()) if previous.is_symlink() else None,
                                            "receipt": (current / "lastdb-app-install.json").read_text()}
        links = {path.name: str(path.readlink()) for path in self.bin.iterdir() if path.is_symlink()}
        return {"installed": installed, "links": links}

    def unchanged(self, before, message):
        require(self.snapshot() == before, message)

    def run_app(self, app, version):
        output = self.app("run", app, app).stdout.strip()
        require(output == f"{app}:{version}", f"wrong active executable for {app}: {output}")
        receipt = self.receipt(app)
        require(receipt["version"] == version and receipt["sha"] == receipt["listing"]["sha"]
                and receipt["publisher"] == receipt["listing"]["publisher_key"], "receipt identity drift")

    def close(self):
        self.command(*self.prefix, "down", "--delete")


def refused(result, text):
    require(text in result.stdout + result.stderr, f"missing refusal {text}: {result.stdout} {result.stderr}")


def install_with_plan(op, app, *flags):
    proposal = op.install(app, "--accept-install", *flags, succeeds=False)
    refused(proposal, "--accept-install alone never approves")
    doc = json.loads(proposal.stdout)
    plan = doc.get("accept_dependency_plan")
    require(doc.get("state") == "needs_dependency_approval" and isinstance(plan, str) and len(plan) == 64, f"no plan for {app}")
    return op.install(app, "--accept-install", "--accept-dependency-plan", plan, *flags)


def fresh_install(operation):
    op = operation
    leaf = op.release(LEAF, "1.2.0")
    op.release(LEAF, "1.3.0")
    op.release(PEOPLE, "1.0.15", {LEAF: "~1.2.0"})
    newer = op.release(PEOPLE, "1.1.0", {LEAF: "~1.2.0"})
    op.release(ORG, "1.0.0", {PEOPLE: "^1.0.15"})
    op.catalog_entries()
    install_with_plan(op, ORG)
    op.run_app(ORG, "1.0.0")
    op.run_app(PEOPLE, "1.1.0")
    op.run_app(LEAF, "1.2.0")
    require(op.receipt(PEOPLE)["sha"] == newer["sha"] and op.receipt(LEAF)["sha"] == leaf["sha"],
            "missing dependencies did not select the highest compatible signed releases")
    before = op.receipt(PEOPLE)
    op.release(PEOPLE, "1.2.0", {LEAF: "~1.2.0"})
    op.release(ORG, "1.0.1", {PEOPLE: "^1.0.15"})
    op.catalog_entries()
    op.install(ORG, "--accept-install")
    require(op.receipt(PEOPLE) == before, "a compatible installed dependency was replaced")
    op.run_app(ORG, "1.0.1")
    require(op.receipt(ORG)["listing"]["dependencies"] == {PEOPLE: "^1.0.15"},
            "the receipt lost the signed dependency range")
    print("Signed CLI install required exact plan approval for brand-new transitive dependencies and kept compatible installed People.")


def approval(operation):
    op = operation
    old = op.release(PEOPLE, "1.0.0")
    op.catalog_entries([old])
    op.install(PEOPLE, "--accept-install")
    op.release(PEOPLE, "1.0.15")
    op.release(ORG, "1.0.0", {PEOPLE: "^1.0.15"})
    op.catalog_entries()
    before = op.snapshot()
    proposal = op.install(ORG, "--accept-install", succeeds=False)
    refused(proposal, "--accept-install alone never approves")
    document = json.loads(proposal.stdout)
    require(document["state"] == "needs_dependency_approval", "no structured dependency proposal")
    plan = document["accept_dependency_plan"]
    require(len(plan) == 64 and document["plan"]["plan_hash"] == plan, "missing exact approval hash")
    op.unchanged(before, "a proposed dependency upgrade changed active apps")
    wrong = op.install(ORG, "--accept-install", "--accept-dependency-plan", "0" * 64, succeeds=False)
    refused(wrong, "does not match")
    op.unchanged(before, "a wrong approval hash changed active apps")
    op.release(PEOPLE, "1.0.16")
    op.catalog_entries()
    stale = op.install(ORG, "--accept-install", "--accept-dependency-plan", plan, succeeds=False)
    refused(stale, "does not match")
    op.unchanged(before, "a stale approval authorized a different signed release")
    proposal = op.install(ORG, "--accept-install", succeeds=False)
    plan = json.loads(proposal.stdout)["accept_dependency_plan"]
    op.install(ORG, "--accept-install", "--accept-dependency-plan", plan)
    op.run_app(PEOPLE, "1.0.16")
    op.run_app(ORG, "1.0.0")
    print("An out-of-range installed People remained active until its exact dependency plan was approved; generic consent, a wrong hash and a stale plan did not bypass it.")


def refusals_and_recovery(operation):
    op = operation
    before = op.snapshot()
    for action in ("remove", "rollback"):
        refusal = op.app(action, PEOPLE, "--json", succeeds=False)
        refused(refusal, "requires")
        op.unchanged(before, f"{action} broke an installed reverse dependency")
    op.release("dependency-conflict", "1.0.0", {PEOPLE: "^2.0.0"})
    op.release("dependency-cycle-a", "1.0.0", {"dependency-cycle-b": "*"})
    op.release("dependency-cycle-b", "1.0.0", {"dependency-cycle-a": "*"})
    op.catalog_entries()
    for app, reason in (("dependency-conflict", "no compatible dependency solution"),
                        ("dependency-cycle-a", "dependency cycle")):
        refused(op.install(app, "--accept-install", succeeds=False), reason)
        op.unchanged(before, f"{reason} changed active apps")
    # The new Org requires a dependency change and deliberately fails its actual
    # activation probe. The earlier executables and exact receipts must recover.
    op.release(PEOPLE, "2.0.0")
    op.release(ORG, "1.0.1", {PEOPLE: "^2.0.0"}, fail=True)
    op.catalog_entries()
    polling = op.app("upgrade", "--all", "--accept-install", "--env", "prod", "--channel", "next",
                     "--index", str(op.index), "--json", succeeds=False,
                     extra_env={"LASTDB_APP_REGISTRY_POLL": "1"})
    require(any(row.get("state") == "needs_dependency_approval" for row in json.loads(polling.stdout)),
            "the background updater did not report the blocked dependency plan")
    op.unchanged(before, "the background updater changed an unapproved dependency plan")
    pending = op.install(ORG, "--accept-install", succeeds=False)
    plan = json.loads(pending.stdout)["accept_dependency_plan"]
    failure = op.install(ORG, "--accept-install", "--accept-dependency-plan", plan, succeeds=False)
    refused(failure, "executable recovery: completed")
    refused(failure, "schema, data and service effects")
    op.unchanged(before, "failed activation did not restore earlier app receipts and command links")
    op.run_app(ORG, "1.0.0")
    op.run_app(PEOPLE, "1.0.16")
    op.app("remove", ORG, "--json")
    op.app("rollback", PEOPLE, "--json")
    op.run_app(PEOPLE, "1.0.0")
    op.app("remove", PEOPLE, "--json")
    require(not (op.apps / PEOPLE / "current").exists(), "unreferenced People was not removable")
    print("Conflicts, cycles and the background updater changed no active apps; removal and rollback preserved reverse constraints; failed activation recovered working commands and receipts.")


def upgrade_dependency_parent(operation):
    op = operation
    parent, child, root = "dependency-parent", "dependency-child", "dependency-new-root"
    op.release(child, "1.0.0")
    op.release(parent, "1.0.0", {child: "^1.0.0"})
    op.catalog_entries()
    install_with_plan(op, parent)
    op.run_app(parent, "1.0.0")
    op.run_app(child, "1.0.0")
    before = op.snapshot()
    op.release(child, "2.0.0")
    op.release(parent, "2.0.0", {child: "^2.0.0"})
    op.release(root, "1.0.0", {parent: ">=1.0.0", child: "^2.0.0"})
    op.catalog_entries()
    # Parent 1 already satisfies >=1, but its child range conflicts with the
    # requested root. Resolve through Parent 2 instead of a false conflict.
    pending = op.install(root, "--accept-install", succeeds=False)
    document = json.loads(pending.stdout)
    require(document["state"] == "needs_dependency_approval", "parent upgrades did not require approval")
    changes = {row["app"]: row for row in document["plan"]["changes"]}
    require(all(changes[app]["to"] == "2.0.0" and changes[app]["dependency"] for app in (parent, child)),
            "the plan did not select the compatible parent and child upgrades")
    op.unchanged(before, "parent backtracking changed an unapproved dependency plan")
    op.install(root, "--accept-install", "--accept-dependency-plan", document["accept_dependency_plan"])
    op.run_app(parent, "2.0.0")
    op.run_app(child, "2.0.0")
    op.run_app(root, "1.0.0")
    print("The resolver upgraded an already-range-compatible parent to satisfy the full child graph, proposed both dependency upgrades and activated them only after exact plan approval.")


def default_registry_isolation(op):
    legacy, base = "dependency-legacy-local", "dependency-public-base"
    public, upgrade, consumer = "dependency-public-root", "dependency-new-major", "dependency-needs-legacy"
    op.release(base, "1.0.0")
    op.release(legacy, "1.0.0", {base: "^1.0.0"})
    op.catalog_entries()
    install_with_plan(op, legacy)
    # Metadata only: represent a previously installed app whose private index
    # predates account locators. The value names no secret and is never resolved.
    receipt = op.receipt(legacy)
    receipt["index"] = "lastsecrets://ci-unsupported-private-index"
    (op.apps / legacy / "current/lastdb-app-install.json").write_text(json.dumps(receipt))
    before = op.snapshot()
    op.release(public, "1.0.0")
    eligible = lambda: [entry for entry in op.entries if entry["app_id"] != legacy]
    op.catalog_entries(eligible())
    require("LASTDB_REGISTRY_INDEX" not in op.env, "the default registry proof has an explicit index override")
    flags = ("--env", "prod", "--channel", "next", "--accept-install", "--json")
    # The CI-only profile embeds this signed directory as its default index;
    # passing --index or LASTDB_REGISTRY_INDEX would miss the actual caller path.
    op.app("install", public, *flags)
    op.run_app(public, "1.0.0")
    current = op.snapshot()
    require(current["installed"][legacy] == before["installed"][legacy]
            and current["links"][legacy] == before["links"][legacy],
            "the default public install changed an unrelated legacy app")
    op.run_app(legacy, "1.0.0")
    op.release(base, "2.0.0")
    op.release(upgrade, "1.0.0", {base: "^2.0.0"})
    op.catalog_entries(eligible())
    before = op.snapshot()
    conflict = op.app("install", upgrade, *flags, succeeds=False)
    refused(conflict, "no compatible dependency solution")
    refused(conflict, legacy)
    op.unchanged(before, "ignoring an unrelated registry locator lost its reverse dependency constraint")
    op.release(consumer, "1.0.0", {legacy: "^1.0.0"})
    op.catalog_entries(eligible())
    for target in (legacy, consumer):
        refusal = op.app("install", target, *flags, succeeds=False)
        for word in (legacy, "app show", "--save"):
            refused(refusal, word)
        op.unchanged(before, "an unsupported requested legacy registry locator changed active apps")
    print("Default public installation ignored an unrelated legacy private locator while preserving its receipt, command and reverse constraint; requested or reachable legacy apps named their account-locator remediation.")
    held = "dependency-held-current"
    older = op.release(held, "1.0.0")
    default_index = op.index
    op.index = op.root / "held-index"
    op.release(held, "2.0.0")
    op.catalog_entries()
    op.install(held, "--accept-install")
    op.index = default_index
    op.catalog_entries([entry for entry in eligible() if entry["app_id"] != held] + [older])
    before = op.snapshot()
    op.app("install", held, *flags)
    op.unchanged(before, "an older default release bypassed discovery of the installed source")
    op.run_app(held, "2.0.0")
    print("A requested installed app retained its newer signed recorded-source release when the default catalogue listed an older version.")


def main():
    require(os.environ.get("GITHUB_ACTIONS") == "true", "Run this dependency operation in GitHub Actions.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", type=Path, required=True)
    parser.add_argument("--catalog-key", type=Path, required=True)
    parser.add_argument("--default-index", type=Path, required=True)
    args = parser.parse_args()
    cli = args.cli.resolve(strict=True)
    catalog = Ed25519PrivateKey.from_private_bytes(args.catalog_key.read_bytes())
    # macOS needs space for the socket's atomic .tmp sibling, inside the
    # HOME-based dev session path. Keep both the root and scenario names short.
    with tempfile.TemporaryDirectory(prefix="d-", dir="/tmp") as temporary:
        scenarios = (("f", (fresh_install,)), ("u", (approval, refusals_and_recovery)),
                     ("p", (upgrade_dependency_parent,)), ("d", (default_registry_isolation,)),
                     ("i", (catalog_entry_isolation,)))
        for name, actions in scenarios:
            root = Path(temporary) / name
            root.mkdir()
            operation = Operation(root, cli, catalog)
            if name == "d":
                operation.index = args.default_index.resolve()
            try:
                for action in actions:
                    action(operation)
            finally:
                operation.close()
    print("Dependency CLI operation cleaned up its synthetic sessions, source repositories and catalog.")

if __name__ == "__main__":
    main()
