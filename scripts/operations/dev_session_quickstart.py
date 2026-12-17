"""Run the documented starter through a signed local registry install in CI."""

import argparse
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import subprocess
import tempfile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from dev_session_hardening import exercise_round9_hardening
from dev_session_security import exercise_security_controls

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from lastdb_contract import SIGNED_KINDS, SIGNED_OBJECTS  # noqa: E402

def release_key(channel, api):
    return SIGNED_OBJECTS["registrySignedReleaseList"][1].format(channel=channel, api_version=api)


GUIDE = Path(__file__).resolve().parents[2] / "docs/develop-app.md"
APP = "notes-demo"
ORIGIN = "https://github.com/example/notes-demo.git"
TITLE = "My first note: Hello LastDB"


def run(directory, *argv, expected=0, capture_err=False, input_text=None):
    stderr = subprocess.STDOUT if capture_err else None
    result = subprocess.run(argv, cwd=directory, text=True, stdout=subprocess.PIPE, stderr=stderr, timeout=360,
                            input=input_text)
    if (expected is not None and result.returncode != expected) or (expected is None and result.returncode == 0):
        raise RuntimeError(f"{argv} exited {result.returncode}: {result.stdout}")
    return result.stdout.strip()


def require(value, message):
    if not value:
        raise RuntimeError(message)


def guide_block(heading, language, count):
    section = GUIDE.read_text().split(heading + "\n", 1)[1].split("\n##", 1)[0]
    blocks = re.findall(r"^[ \t]*```" + language + r"\n(.*?)^[ \t]*```$", section, re.M | re.S)
    require(len(blocks) == count, f"unexpected number of {language} blocks in {heading}")
    return blocks


def shell(directory, commands, *, expected=0):
    return run(directory, "bash", "-eu", "-o", "pipefail", "-c", commands, expected=expected)


def edit_schema(source):
    (fields,) = guide_block("### Add a title field", "json", 1)
    write, read = guide_block("### Add a title field", "ts", 2)
    path = source / "lastdb-app.json"
    manifest = json.loads(path.read_text())
    # The guide shows the entry that the schema's `fields` map gains.
    added, schema = json.loads("{" + fields + "}"), manifest["schemas"][0]
    require(set(added) == {"note_title"} and set(added["note_title"]) == {"type", "description"},
            "the guide's title field is not one `fields` entry with a type and a description")
    schema["fields"].update(added)
    path.write_text(json.dumps(manifest, indent=2) + "\n")
    path = source / "app.ts"
    app = path.read_text()
    app, writes = re.subn(r"(?ms)^  const write = await db\.write\(\{.*?^  \}\);$", lambda _: indent(write), app)
    app, reads = re.subn(r"(?ms)^  if \(note === undefined.*?^  console\.log\(note\.record\.note_text\);$", lambda _: indent(read), app)
    require(writes == reads == 1, "the documented schema edit no longer applies to the starter")
    path.write_text(app)


def indent(snippet):
    return "\n".join("  " + line for line in snippet.rstrip().splitlines())


def commit(source, message="Follow the LastDB developer guide"):
    if not (source / ".git").exists():
        run(source, "git", "init", "-q")
        run(source, "git", "remote", "add", "origin", ORIGIN)
    run(source, "git", "add", ".")
    run(source, "git", "-c", "user.name=LastDB CI", "-c", "user.email=lastdb-ci@example.invalid", "commit", "-qm", message)
    return run(source, "git", "rev-parse", "HEAD")


def encode(value):
    return base64.b64encode(value).decode("ascii")


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def sign_labeled(key, label, payload):
    """Ed25519 over `label ‖ 0x00 ‖ SHA-256(payload)`, the one rule every registry signature uses."""
    return encode(key.sign(label.encode("ascii") + b"\0" + hashlib.sha256(payload).digest()))


class ListedRow(dict):
    """A list row as sent (`statement`, `publisher_key`, ...). Reading a field the row does not
    carry reads it from the decoded statement, so callers can ask a row for `api_version`."""

    def __init__(self, row, statement):
        super().__init__(row)
        self.statement = statement

    def __missing__(self, key):
        return self.statement[key]


def sign_release(statement, publisher, account="local-quickstart-proof"):
    """Sign the exact bytes of a release statement and return its list row."""
    statement = dict(statement, kind=SIGNED_KINDS["AppReleaseStatement"])
    payload = json_bytes(statement)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return ListedRow({"statement": encode(payload),
                      "publisher_key": encode(publisher.public_key().public_bytes_raw()),
                      "publisher_sig": sign_labeled(publisher, statement["kind"], payload),
                      "publisher_account": account, "status": "listed", "published_at": now}, statement)


def sign_entry(listing, publisher, source_override=None, sha_override=None, version_override=None):
    # `listing` is the release statement a dry run prints; every field of it is signed.
    statement = dict(listing)
    for key, val in (("source", source_override), ("sha", sha_override), ("app_version", version_override)):
        if val:
            statement[key] = val
    return sign_release(statement, publisher)


def write_catalog(directory, catalog, api, seq, apps, releases, tarballs=None, revocations=None, key_rotations=None,
                  *, channel="next", environment="dev"):
    now = datetime.now(timezone.utc)
    doc = {"kind": SIGNED_KINDS["VersionedInterfaceListDoc"], "channel": channel, "api_version": api,
           "generated_at": now.isoformat(timespec="seconds"),
           "expires_at": (now + timedelta(days=1)).isoformat(timespec="seconds"),
           "environment": environment, "seq": seq, "apps": apps, "releases": releases}
    if tarballs:
        doc["tarballs"] = tarballs
    if revocations:
        doc["revocations"] = revocations
    if key_rotations:
        doc["key_rotations"] = key_rotations
    write_signed_document(directory / release_key(channel, api), catalog, doc)


def write_signed_document(target, catalog, doc):
    """Use the same labelled Ed25519 envelope for release lists and ranks."""
    payload = json_bytes(doc)
    public = catalog.public_key().public_bytes_raw()
    target.parent.mkdir(parents=True, exist_ok=True)
    sig = {"alg": "ed25519", "key_id": hashlib.sha256(public).hexdigest(),
           "payload_sha256": hashlib.sha256(payload).hexdigest(),
           "sig": sign_labeled(catalog, doc["kind"], payload)}
    target.write_bytes(json_bytes({"payload": encode(payload), "signature": sig}))


def preview(source, rev):
    commands = guide_block("## Publish a release", "sh", 5)[0]
    dirty = source / ".uncommitted"
    dirty.touch()
    try:
        rejected = json.loads(shell(source, commands, expected=1))
        require(not rejected["ok"] and rejected["stage"] == "declaration"
                and "clean git checkout" in rejected["error"], "the dry run accepted a dirty checkout")
    finally:
        dirty.unlink()
    report = json.loads(shell(source, commands))
    require(report["ok"] and report["listing"]["sha"] == rev, "the dry run named a different source")
    require(report["install"]["links"][0] == {"source": f"bin/{APP}", "command": APP},
            "the dry run did not identify the starter launcher")
    return report["listing"]


def install_and_open(source, directory, rev, index, catalog, publisher, entry1):
    prefix = ["lastdb", "dev", "--session", "registry-proof"]
    state = json.loads(run(source, *prefix, "up", "--json"))
    try:
        owner_home = Path(state["nodes"][0]["home"])
        apps_root = owner_home.parent / "apps" / owner_home.name
        exec_node = [*prefix, "exec", "owner", "--", "lastdb", "app"]
        run(source, *exec_node, "install", APP, "--env", "prod", "--channel", "next",
            "--index", str(index), "--accept-install", "--json")
        status = json.loads(run(source, *exec_node, "status", APP, "--check", "--json"))["items"]
        require(status[0]["installed_release"] == rev, "the installed commit differs from the dry run")
        read_starter_skill(source, exec_node, rev)
        reopened = run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello LastDB")
        require(reopened == TITLE, "the registry launcher did not read the evolved schema")
        exercise_round9_hardening(source, directory, prefix, exec_node, catalog, entry1["api_version"],
                                  state["nodes"][0], apps_root)
        from dev_session_hardening_ext import exercise_round10_hardening
        exercise_round10_hardening(source, directory, prefix, exec_node, catalog, state["nodes"][0], apps_root)
        exercise_security_controls(source, directory, prefix, exec_node, index, catalog, publisher, entry1, owner_home, apps_root)
    finally:
        run(source, *prefix, "down", "--delete")


def read_starter_skill(source, exec_node, rev):
    name = "notes-usage"
    manifest = json.loads((source / "lastdb-app.json").read_text())
    declared = manifest["skills"][name]
    apps = json.loads(run(source, *exec_node, "skills", "list", "--json"))["items"]
    matches = [app for app in apps if app["app_id"] == APP]
    require(len(matches) == 1 and matches[0]["sha"] == rev,
            "automatic skill discovery selected a different app revision")
    skill = json.loads(run(source, *exec_node, "skills", "show", APP, name, "--json"))
    require(skill["sha"] == rev and skill["markdown"] == (source / declared["path"]).read_text(),
            "the installed skill differs from the published checkout")


def proof(directory, catalog):
    source = directory / APP
    (commands,) = guide_block("## Create an app and write a record", "sh", 1)
    # Until npm serves the SDK version the starter pins, the starter uses this checkout's SDK.
    helper = Path(__file__).resolve().parents[1] / "lib" / "local_sdk.py"
    require(commands.count("\nbun install\n") == 1, "the guide no longer runs bun install once")
    commands = commands.replace("\nbun install\n", f"\npython3 {helper} .\nbun install\n")
    try:
        require(shell(directory, commands).endswith("Hello LastDB"), "the starter did not read its first note")
        edit_schema(source)
        (commands,) = guide_block("### Add a title field", "sh", 1)
        require(shell(source, commands).endswith(TITLE), "the edited starter did not read its title")
        require(json.loads(run(source, "lastdb", "dev", "check", "--json"))["ok"], "dev check failed")
        rev = commit(source)
        listing, index, publisher = preview(source, rev), directory / "index", Ed25519PrivateKey.generate()
        entry1 = sign_entry(listing, publisher)
        write_catalog(index, catalog, entry1["api_version"], 1, [entry1], [entry1])
        run(directory, "git", "config", "--global", f"url.{source.as_uri()}.insteadOf", ORIGIN)
        install_and_open(source, directory, rev, index, catalog, publisher, entry1)
        print("Verified signed app install and node upgrade selection with only the second CI signer available.")
        print(f"Quickstart created, edited, checked, previewed and installed {APP} at {rev}.")
        print("Verified Seatbelt sandbox, nested probe_home, access requirement, key rotation, APFS tarball checks, and revocation retention.")
    finally:
        if source.is_dir():
            run(source, "lastdb", "dev", "down", "--delete")


def failover_pins(public):
    # The first signer is unavailable. Only the independent second signer can issue
    # lists for the real install and updater operations in this CI-only build.
    first = Ed25519PrivateKey.generate().public_key().public_bytes_raw()
    require(first != public, "the two CI pins must be distinct")
    return [encode(first), encode(public)]


def configure_catalog(environments, key_file, default_index, node_index):
    """Pin a local default catalog and a signed local node/v2 tree in the CI-only build.

    After #2595 the product `node_index` is `/node/v2`, which is empty until a node-list
    publish runs. The upgrade-rejected proof needs a stable list, so CI pins a file://
    tree signed with an ephemeral key (same pattern as the local app catalog).
    """
    default_index = default_index.resolve()
    default_index.mkdir(mode=0o700)
    catalog = Ed25519PrivateKey.generate()
    with os.fdopen(os.open(key_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(catalog.private_bytes_raw())
    node_key = write_local_node_index(node_index.resolve())
    config = json.loads(environments.read_text())
    prod = config["environments"]["prod"]
    public_pins = []
    for field in ("registry_list_keys", "node_release_keys"):
        require(len(prod[field]) == 2, f"{field} must include an independent standby")
        public_pins.extend(base64.b64decode(pin, validate=True) for pin in prod[field])
    require(len(set(public_pins)) == 4 and all(len(pin) == 32 for pin in public_pins),
            "production catalog pins must be distinct 32-byte public keys")
    prod["registry_list_keys"] = failover_pins(catalog.public_key().public_bytes_raw())
    config["environments"]["prod"]["registry_index"] = str(default_index)
    config["environments"]["prod"]["node_index"] = f"file://{node_index.resolve()}"
    prod["node_release_keys"] = failover_pins(node_key)
    environments.write_text(json.dumps(config, indent=2) + "\n")


def write_local_node_index(directory):
    """Write a grammar-2 stable list for this runner's target and return the public key bytes."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    signer = Ed25519PrivateKey.generate()
    public = signer.public_key().public_bytes_raw()
    system, machine = os.uname().sysname.lower(), os.uname().machine
    if system == "darwin":
        target = "aarch64-apple-darwin"
    elif system == "linux" and machine in ("aarch64", "arm64"):
        target = "aarch64-unknown-linux-gnu"
    elif system == "linux":
        target = "x86_64-unknown-linux-gnu"
    else:
        target = None
    require(target, f"no node list target for {system}/{machine}")
    releases = seed_node_releases(target)
    now = datetime.now(timezone.utc)
    doc = {
        "kind": SIGNED_KINDS["NodeList"],
        "channel": "stable",
        "target": target,
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "expires_at": (now + timedelta(days=14)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": "prod",
        "seq": 1,
        "releases": releases,
    }
    payload = json_bytes(doc)
    envelope = {
        "alg": "ed25519",
        "key_id": hashlib.sha256(public).hexdigest(),
        "payload_sha256": hashlib.sha256(payload).hexdigest(),
        "sig": sign_labeled(signer, doc["kind"], payload),
    }
    list_name, sig_name = (
        SIGNED_OBJECTS["nodeList"][1].format(channel="stable", target=target),
        SIGNED_OBJECTS["nodeListSig"][1].format(channel="stable", target=target),
    )
    list_path = directory / list_name
    list_path.parent.mkdir(parents=True, exist_ok=True)
    list_path.write_bytes(payload)
    (directory / sig_name).write_bytes(json_bytes(envelope))
    return public


def seed_node_releases(target):
    """Two active stable releases for the upgrade-rejected proof (local tree only)."""
    oid = "4a5c90e9506c9896a47c2ed4756a4a5ec158ecd9"
    digest = "2a627f4a569b64f123de45681277455a9fdf989e0618ab5787ef5457d7de744b"
    binary = "e66085c809537494d9c8bf2ee60578d1b3a9062024ea12de2e42a3e38863faa5"
    daemon = "8a66166801cac91f2aba44ed9944046da087cd7a936cfd927db917528e70e97a"
    # Archive hosts are the allowlisted GitHub release prefixes in upgrade/list.rs.
    base = "https://github.com/EdgeVector/homebrew-lastdb/releases/download"
    rows = []
    for version, published in (("0.23.104", "2026-12-11T20:15:50Z"), ("0.23.103", "2026-12-11T17:08:45Z")):
        rows.append({
            "version": version,
            "source_git_oid": oid,
            "published_at": published,
            "archive_url": f"{base}/v{version}/lastdb-{target}.tar.gz",
            "archive_sha256": digest,
            "archive_bytes": 25610169,
            "binaries": [
                {"name": "lastdb", "sha256": binary, "size": 29061472},
                {"name": "lastdbd", "sha256": daemon, "size": 29780208},
            ],
            "signing": "developer-id" if "apple-darwin" in target else "none",
            "rollout": {"percent": 100, "started_at": published},
            "status": "active",
        })
    return rows


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("Run the developer quickstart operation in GitHub Actions.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog-key", type=Path, required=True)
    parser.add_argument("--default-index", type=Path)
    parser.add_argument("--node-index", type=Path, help="local node/v2 tree for the CI-only upgrade list")
    parser.add_argument("--registry-rehearsal", action="store_true", help="run the isolated publisher and recipient journey")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--configure", type=Path, metavar="ENVIRONMENTS")
    mode.add_argument("--cli", type=Path)
    args = parser.parse_args()
    if args.configure:
        if args.default_index is None or args.node_index is None:
            parser.error("--configure requires --default-index and --node-index")
        configure_catalog(args.configure, args.catalog_key, args.default_index, args.node_index)
        return
    cli = args.cli.resolve(strict=True)
    catalog = Ed25519PrivateKey.from_private_bytes(args.catalog_key.read_bytes())
    with tempfile.TemporaryDirectory(prefix="ldb-", dir="/tmp") as temporary:
        directory = Path(temporary).resolve()
        home = directory / "h"
        launchers = home / ".local/bin"
        launchers.mkdir(parents=True)
        (launchers / "lastdb").symlink_to(cli)
        os.environ.update(HOME=str(home), GIT_CONFIG_GLOBAL=str(home / ".gitconfig"), GIT_CONFIG_NOSYSTEM="1",
                          PATH=str(cli.parent) + os.pathsep + os.environ["PATH"])
        if args.registry_rehearsal:
            from dev_session_registry_rehearsal import rehearsal
            rehearsal(directory, catalog)
        else:
            proof(directory, catalog)


if __name__ == "__main__":
    main()
