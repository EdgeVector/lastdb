"""Run the documented starter through a signed local registry install in CI."""

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey


GUIDE = Path(__file__).resolve().parents[2] / "docs/develop-app.md"
APP = "notes-demo"
ORIGIN = "https://github.com/example/notes-demo.git"
TITLE = "My first note: Hello LastDB"


def run(directory, *argv, expected=0):
    result = subprocess.run(argv, cwd=directory, text=True, stdout=subprocess.PIPE, timeout=360)
    if result.returncode != expected:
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
    manifest["schemas"][0]["fields"].update(json.loads("{" + fields + "}"))
    path.write_text(json.dumps(manifest, indent=2) + "\n")
    path = source / "app.ts"
    app = path.read_text()
    app, writes = re.subn(r"(?ms)^  const write = await db\.write\(\[.*?^  \]\);$",
                          lambda _: indent(write), app)
    app, reads = re.subn(r"(?ms)^  if \(note === undefined.*?^  console\.log\(note\.record\.note_text\);$",
                         lambda _: indent(read), app)
    require(writes == reads == 1, "the documented schema edit no longer applies to the starter")
    path.write_text(app)


def indent(snippet):
    return "\n".join("  " + line for line in snippet.rstrip().splitlines())


def commit(source):
    run(source, "git", "init", "-q")
    run(source, "git", "remote", "add", "origin", ORIGIN)
    run(source, "git", "add", ".")
    run(source, "git", "-c", "user.name=LastDB CI", "-c", "user.email=lastdb-ci@example.invalid",
        "commit", "-qm", "Follow the LastDB developer guide")
    return run(source, "git", "rev-parse", "HEAD")


def encode(value):
    return base64.b64encode(value).decode("ascii")


def json_bytes(value):
    # This generated starter statement has only ASCII keys and scalar strings,
    # integers, objects and arrays, so compact sorted JSON matches its JCS bytes.
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def local_catalog(directory, listing, catalog):
    entry = {key: value for key, value in listing.items() if key != "description"}
    publisher = Ed25519PrivateKey.generate()
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    entry.update(publisher_sig=encode(publisher.sign(json_bytes(entry))),
                 publisher_key=encode(publisher.public_key().public_bytes_raw()),
                 publisher_account="local-quickstart-proof", status="listed", published_at=now)
    api = entry["api_version"]
    payload = json_bytes({"list_version": 2, "channel": "next", "api_version": api,
                          "generated_at": now, "seq": 1, "apps": [entry], "releases": [entry]})
    digest = hashlib.sha256(payload).hexdigest()
    public = catalog.public_key().public_bytes_raw()
    target = directory / "next" / "api" / str(api) / "releases.json"
    target.parent.mkdir(parents=True)
    target.write_bytes(payload)
    signature = {
        "alg": "ed25519", "key_id": hashlib.sha256(public).hexdigest(),
        "payload_sha256": digest, "sig": encode(catalog.sign(digest.encode("ascii"))),
    }
    target.with_suffix(".json.sig").write_bytes(json_bytes(signature))
    target.with_suffix(".signed.json").write_bytes(json_bytes({"payload": encode(payload), "signature": signature}))


def preview(source, rev):
    commands = guide_block("## Publish a release", "sh", 4)[0]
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


def install_and_open(source, rev, index):
    prefix = ["lastdb", "dev", "--session", "registry-proof"]
    run(source, *prefix, "up")
    try:
        exec_node = [*prefix, "exec", "owner", "--", "lastdb", "app"]
        run(source, *exec_node, "install", APP, "--env", "prod", "--channel", "next",
            "--index", str(index), "--accept-install", "--json")
        status = json.loads(run(source, *exec_node, "status", APP, "--check", "--json"))
        require(status[0]["installed_release"] == rev, "the installed commit differs from the dry run")
        reopened = run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello LastDB")
        require(reopened == TITLE, "the registry launcher did not read the evolved schema")
    finally:
        run(source, *prefix, "down", "--delete")


def proof(directory, catalog):
    source = directory / APP
    (commands,) = guide_block("## Create an app and write a record", "sh", 1)
    try:
        require(shell(directory, commands).endswith("Hello LastDB"), "the starter did not read its first note")
        edit_schema(source)
        (commands,) = guide_block("### Add a title field", "sh", 1)
        require(shell(source, commands).endswith(TITLE), "the edited starter did not read its title")
        require(json.loads(run(source, "lastdb", "dev", "check", "--json"))["ok"], "dev check failed")
        rev = commit(source)
        listing = preview(source, rev)
        index = directory / "index"
        local_catalog(index, listing, catalog)
        # Map only the generated app's declared HTTPS origin to its local Git
        # checkout. The installer still clones, verifies the SHA and runs the plan.
        run(directory, "git", "config", "--global", f"url.{source.as_uri()}.insteadOf", ORIGIN)
        install_and_open(source, rev, index)
        print(f"Quickstart created, edited, checked, previewed and installed {APP} at {rev}.")
        print("The signed local registry install ran the app and read back its title and text.")
    finally:
        if source.is_dir():
            run(source, "lastdb", "dev", "down", "--delete")


def configure_catalog(environments, key_file, default_index):
    """Pin a local default catalog and its ephemeral key in the CI-only build."""
    default_index = default_index.resolve()
    default_index.mkdir(mode=0o700)
    catalog = Ed25519PrivateKey.generate()
    with os.fdopen(os.open(key_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(catalog.private_bytes_raw())
    config = json.loads(environments.read_text())
    config["environments"]["prod"]["registry_list_key"] = encode(catalog.public_key().public_bytes_raw())
    config["environments"]["prod"]["registry_index"] = str(default_index)
    environments.write_text(json.dumps(config, indent=2) + "\n")


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("Run the developer quickstart operation in GitHub Actions.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog-key", type=Path, required=True)
    parser.add_argument("--default-index", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--configure", type=Path, metavar="ENVIRONMENTS")
    mode.add_argument("--cli", type=Path)
    args = parser.parse_args()
    if args.configure:
        if args.default_index is None:
            parser.error("--configure requires --default-index")
        configure_catalog(args.configure, args.catalog_key, args.default_index)
        return
    cli = args.cli.resolve(strict=True)
    catalog = Ed25519PrivateKey.from_private_bytes(args.catalog_key.read_bytes())
    # The session app and owner sockets must fit macOS's Unix socket path limit.
    with tempfile.TemporaryDirectory(prefix="ldb-", dir="/tmp") as temporary:
        directory = Path(temporary).resolve()
        home = directory / "h"
        launchers = home / ".local/bin"
        launchers.mkdir(parents=True)
        (launchers / "lastdb").symlink_to(cli)
        os.environ.update(HOME=str(home), GIT_CONFIG_GLOBAL=str(home / ".gitconfig"), GIT_CONFIG_NOSYSTEM="1",
                          PATH=str(cli.parent) + os.pathsep + os.environ["PATH"])
        proof(directory, catalog)


if __name__ == "__main__":
    main()
