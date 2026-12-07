"""Run the documented starter through a signed local registry install in CI."""

import argparse, base64, gzip, hashlib, io, json, os, re, subprocess, sys, tarfile, tempfile
from datetime import datetime, timezone
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

GUIDE = Path(__file__).resolve().parents[2] / "docs/develop-app.md"
APP = "notes-demo"
ORIGIN = "https://github.com/example/notes-demo.git"
NOGIT_ORIGIN = "https://github.com/example/notes-demo-tarball-only.git"
TITLE = "My first note: Hello LastDB"

SANDBOX_PROBE_PY = """\
import http.client, json, os, socket, sys
from pathlib import Path
if sys.argv[1] == "af-unix-probe":
    sock_path = os.path.join(os.environ["LASTDB_HOME"], "folddb.sock")
    assert len(sock_path.encode()) <= 103, f"probe socket path too long: {sock_path!r}"
    class UdsConn(http.client.HTTPConnection):
        def connect(self):
            self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.sock.connect(sock_path)
    conn = UdsConn("localhost")
    conn.request("POST", "/v1/read", json.dumps({"reads": [{"schema": "Note", "key": {"hash": "probe"}}]}),
                 {"Content-Type": "application/json", "X-LastDB-App": os.environ["LASTDB_APP"]})
    resp = conn.getresponse()
    assert resp.status == 200, f"probe /v1/read failed: {resp.status} {resp.read()}"
    raise SystemExit(0)
owner_home, apps_root, os_home = map(Path, sys.argv[1:4])
def deny(fn, msg):
    try: fn()
    except PermissionError: return
    raise SystemExit(msg)
if sys.platform == "darwin":
    for s in (owner_home / "recovery-phrase.txt", apps_root / "other-app/data/secret.txt", apps_root / "private-lists.json"):
        deny(s.read_text, f"sandbox allowed reading {s}")
    for sock_name in ("folddb.sock", "apps.sock"):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try: deny(lambda: sock.connect(str(owner_home / sock_name)), f"sandbox allowed connecting to {sock_name}")
        finally: sock.close()
    for pdir in (os_home / ".config/lastdb", os_home / "Library/LaunchAgents", os_home / ".local/bin"):
        deny(lambda: (pdir / "sandbox-escape").write_text("x"), f"sandbox allowed writing {pdir}")
(Path(os.environ["LASTDB_APP_DATA"]) / "sandbox-ok.txt").write_text("ok")
print("SANDBOX_OK")
"""


def run(directory, *argv, expected=0, capture_err=False):
    stderr = subprocess.STDOUT if capture_err else None
    result = subprocess.run(argv, cwd=directory, text=True, stdout=subprocess.PIPE, stderr=stderr, timeout=360)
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
    manifest["schemas"][0]["fields"].update(json.loads("{" + fields + "}"))
    path.write_text(json.dumps(manifest, indent=2) + "\n")
    path = source / "app.ts"
    app = path.read_text()
    app, writes = re.subn(r"(?ms)^  const write = await db\.write\(\[.*?^  \]\);$", lambda _: indent(write), app)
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


def encode(value): return base64.b64encode(value).decode("ascii")
def json_bytes(value): return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def sign_entry(listing, publisher, source_override=None, sha_override=None, version_override=None):
    entry = {key: value for key, value in listing.items() if key != "description"}
    for key, val in (("source", source_override), ("sha", sha_override), ("app_version", version_override)):
        if val:
            entry[key] = val
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    entry.update(publisher_sig=encode(publisher.sign(json_bytes(entry))),
                 publisher_key=encode(publisher.public_key().public_bytes_raw()),
                 publisher_account="local-quickstart-proof", status="listed", published_at=now)
    return entry


def write_catalog(directory, catalog, api, seq, apps, releases, tarballs=None, revocations=None):
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc = {"list_version": 2, "channel": "next", "api_version": api, "generated_at": now,
           "seq": seq, "apps": apps, "releases": releases}
    if tarballs:
        doc["tarballs"] = tarballs
    if revocations:
        doc["revocations"] = revocations
    payload = json_bytes(doc)
    digest = hashlib.sha256(payload).hexdigest()
    public = catalog.public_key().public_bytes_raw()
    target = directory / "next" / "api" / str(api) / "releases.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)
    sig = {"alg": "ed25519", "key_id": hashlib.sha256(public).hexdigest(),
           "payload_sha256": digest, "sig": encode(catalog.sign(digest.encode("ascii")))}
    target.with_suffix(".json.sig").write_bytes(json_bytes(sig))
    target.with_suffix(".signed.json").write_bytes(json_bytes({"payload": encode(payload), "signature": sig}))


def sign_tarball_meta(publisher, sha, gz_bytes):
    digest = hashlib.sha256(gz_bytes).hexdigest()
    stmt = {"kind": "lastdb:app-tarball:v1", "app_id": APP, "sha": sha, "tarball_sha256": digest, "size": len(gz_bytes)}
    return {f"{APP}@{sha}": {"sha256": digest, "size": len(gz_bytes),
                             "publisher_key": encode(publisher.public_key().public_bytes_raw()),
                             "publisher_sig": encode(publisher.sign(json_bytes(stmt)))}}


def sign_revocation_entry(signer, api, target_type, target_value):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stmt = {"kind": "lastdb:app-revocation:v1", "app_id": APP, "channel": "next", "api_version": api,
            "target": {"type": target_type, "value": target_value}, "reason": "quickstart revocation proof", "revoked_at": now}
    return {"statement": stmt, "signer_key": encode(signer.public_key().public_bytes_raw()),
            "sig": encode(signer.sign(json_bytes(stmt)))}


def build_checkout_tar_gz(source):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
            for rel in sorted(run(source, "git", "ls-files").splitlines()):
                full = source / rel
                data = full.read_bytes()
                info = tarfile.TarInfo(name=rel)
                info.size, info.mode = len(data), (0o755 if os.access(full, os.X_OK) else 0o644)
                tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def build_chained_symlink_tar_gz(manifest_bytes):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
            m = tarfile.TarInfo(name="lastdb-app.json")
            m.size, m.mode = len(manifest_bytes), 0o644
            tar.addfile(m, io.BytesIO(manifest_bytes))
            for link_path, link_target in (("a/b/c/s1", "../../.."), ("s2", "a/b/c/s1/../../outside")):
                s = tarfile.TarInfo(name=link_path)
                s.type, s.linkname = tarfile.SYMTYPE, link_target
                tar.addfile(s)
    return buf.getvalue()


def prepare_tarball_release(source):
    manifest_path = source / "lastdb-app.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["version"] = "0.1.1"
    manifest.setdefault("install", {}).setdefault("probe", []).append(
        {"argv": [f"./bin/{APP}", "af-unix-probe"], "timeout_s": 10}
    )
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    (source / "sandbox_probe.py").write_text(SANDBOX_PROBE_PY)
    launcher = source / "bin" / APP
    launcher.write_text(
        "#!/bin/sh\nset -eu\ncd \"$(dirname \"$0\")/..\"\n"
        "if [ \"${1:-}\" = \"sandbox-probe\" ]; then shift; exec python3 ./sandbox_probe.py \"$@\"; fi\n"
        "if [ \"${1:-}\" = \"af-unix-probe\" ]; then exec python3 ./sandbox_probe.py \"$@\"; fi\n"
        "exec bun ./app.ts \"$@\"\n"
    )
    launcher.chmod(0o755)
    rev2, key = commit(source, "Release 0.1.1 with sandbox probe"), f"url.{source.as_uri()}.insteadOf"
    run(source, "git", "config", "--global", "--unset", key)
    try: listing2 = preview(source, rev2)
    finally: run(source, "git", "config", "--global", key, ORIGIN)
    return rev2, listing2, build_checkout_tar_gz(source)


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


def verify_nested_probe_home(source, directory, prefix, index, exec_node):
    nested_apps = directory / ("nested-" + "a" * 50) / ("apps-" + "b" * 50)
    nested_apps.mkdir(parents=True, mode=0o700)
    old_probe_sock = nested_apps / APP / "data/tmp/probe-home/folddb.sock"
    require(len(str(old_probe_sock).encode()) > 105, f"nested probe path not >105 bytes: {old_probe_sock}")
    before = set(Path("/tmp").glob("lastdb-probe-*"))
    res = json.loads(run(
        source, *prefix, "exec", "owner", "--", "/usr/bin/env", f"LASTDB_APPS_ROOT={nested_apps}",
        "lastdb", "app", "install", APP, "--env", "prod", "--channel", "next",
        "--index", str(index), "--accept-install", "--json",
    ))
    require(res[0]["receipt"]["app_id"] == APP and (nested_apps / APP / "current").is_symlink(),
            f"nested LASTDB_APPS_ROOT install failed: {res}")
    leftover = set(Path("/tmp").glob("lastdb-probe-*")) - before
    require(not leftover, f"leftover /tmp/lastdb-probe-* dirs: {leftover}")
    run(source, *exec_node, "install", APP, "--env", "prod", "--channel", "next",
        "--index", str(index), "--accept-install", "--json")


def exercise_security_controls(source, directory, prefix, exec_node, index, catalog, publisher, entry1, owner_home, apps_root):
    api, os_home = entry1["api_version"], Path(os.environ["HOME"])
    for d in (os_home / ".config/lastdb", os_home / "Library/LaunchAgents", os_home / ".local/bin"):
        d.mkdir(parents=True, exist_ok=True)
    (owner_home / "recovery-phrase.txt").write_text("synthetic-ci-phrase\n")
    (apps_root / "other-app/data").mkdir(parents=True, exist_ok=True)
    (apps_root / "other-app/data/secret.txt").write_text("sibling-secret\n")
    (apps_root / "private-lists.json").write_text("{}\n")
    rev2, listing2, gz2 = prepare_tarball_release(source)
    entry2_git, tar_meta2 = sign_entry(listing2, publisher), sign_tarball_meta(publisher, rev2, gz2)
    tar_dir = index / "tarballs" / APP
    tar_dir.mkdir(parents=True, exist_ok=True)
    tar_file = tar_dir / f"{rev2}.tar.gz"
    up_args = ("upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json")

    # Missing signed tarball, tampered tarball bytes, and chained-symlink escape must all fail closed.
    write_catalog(index, catalog, api, 2, [entry2_git], [entry1, entry2_git], tarballs=tar_meta2)
    missing_err = run(source, *exec_node, *up_args, expected=None, capture_err=True)
    require("missing" in missing_err.lower(), f"missing signed tarball did not fail closed: {missing_err}")
    tampered = bytearray(gz2)
    tampered[-1] ^= 0xFF
    tar_file.write_bytes(bytes(tampered))
    sha_err = run(source, *exec_node, *up_args, expected=None, capture_err=True)
    require("sha-256 mismatch" in sha_err.lower(), f"tampered tarball did not fail closed: {sha_err}")
    sym_sha, sym_gz = "b" * 40, build_chained_symlink_tar_gz((source / "lastdb-app.json").read_bytes())
    (tar_dir / f"{sym_sha}.tar.gz").write_bytes(sym_gz)
    entry_sym = sign_entry(listing2, publisher, source_override=NOGIT_ORIGIN, sha_override=sym_sha, version_override="0.1.2")
    write_catalog(index, catalog, api, 3, [entry_sym], [entry1, entry_sym], tarballs=sign_tarball_meta(publisher, sym_sha, sym_gz))
    sym_err = run(source, *exec_node, *up_args, expected=None, capture_err=True)
    require("escapes archive root" in sym_err, f"chained-symlink tarball was not rejected: {sym_err}")

    # Valid signed tarball install with unreachable git origin + macOS Seatbelt and nested probe_home checks.
    tar_file.write_bytes(gz2)
    entry2_nogit = sign_entry(listing2, publisher, source_override=NOGIT_ORIGIN)
    write_catalog(index, catalog, api, 4, [entry2_nogit], [entry1, entry2_nogit], tarballs=tar_meta2)
    run(source, *exec_node, *up_args)
    status2 = json.loads(run(source, *exec_node, "status", APP, "--check", "--json"))
    require(status2[0]["installed_release"] == rev2, "tarball upgrade did not activate rev2")
    require(run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello LastDB") == TITLE, "tarball roundtrip failed")
    probe_args = ["run", APP, APP, "sandbox-probe", str(owner_home), str(apps_root), str(os_home)]
    require(run(source, *exec_node, *probe_args) == "SANDBOX_OK", "sandbox probe failed")
    spoofed = run(source, *prefix, "exec", "owner", "--", "/usr/bin/env", "LASTDB_IN_APP_SANDBOX=1", "lastdb", "app", *probe_args)
    require(spoofed == "SANDBOX_OK", "LASTDB_IN_APP_SANDBOX=1 bypassed Seatbelt")
    verify_nested_probe_home(source, directory, prefix, index, exec_node)

    # Cross-publisher forged revocation must NOT deactivate; legitimate revocation deactivates & persists.
    other_pub = Ed25519PrivateKey.generate()
    write_catalog(index, catalog, api, 5, [entry2_nogit], [entry1, entry2_nogit], tarballs=tar_meta2,
                  revocations=[sign_revocation_entry(other_pub, api, "version", "0.1.1")])
    run(source, *exec_node, *up_args)
    require(run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello LastDB") == TITLE, "cross-publisher revocation deactivated app")
    real_rev = sign_revocation_entry(publisher, api, "publisher_key", encode(publisher.public_key().public_bytes_raw()))
    write_catalog(index, catalog, api, 6, [entry2_nogit], [entry1, entry2_nogit], tarballs=tar_meta2, revocations=[real_rev])
    deact = json.loads(run(source, *exec_node, *up_args))
    require(deact[0]["state"] == "deactivated" and deact[0]["receipt"]["inactive"] is True, f"revoked app was not deactivated: {deact}")
    run_err = run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello", expected=None, capture_err=True)
    require("deactivated" in run_err, f"deactivated app was allowed to run: {run_err}")
    write_catalog(index, catalog, api, 7, [entry2_nogit], [entry1, entry2_nogit], tarballs=tar_meta2)
    retained_err = run(source, *exec_node, "list", APP, "--env", "prod", "--channel", "next",
                       "--index", str(index), "--json", expected=None, capture_err=True)
    require(f"no app '{APP}'" in retained_err, f"omitted revocation resurrected revoked app: {retained_err}")


def install_and_open(source, directory, rev, index, catalog, publisher, entry1):
    prefix = ["lastdb", "dev", "--session", "registry-proof"]
    state = json.loads(run(source, *prefix, "up", "--json"))
    try:
        owner_home = Path(state["nodes"][0]["home"])
        apps_root = owner_home.parent / "apps" / owner_home.name
        exec_node = [*prefix, "exec", "owner", "--", "lastdb", "app"]
        run(source, *exec_node, "install", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json")
        status = json.loads(run(source, *exec_node, "status", APP, "--check", "--json"))
        require(status[0]["installed_release"] == rev, "the installed commit differs from the dry run")
        reopened = run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello LastDB")
        require(reopened == TITLE, "the registry launcher did not read the evolved schema")
        exercise_security_controls(source, directory, prefix, exec_node, index, catalog, publisher, entry1, owner_home, apps_root)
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
        listing, index, publisher = preview(source, rev), directory / "index", Ed25519PrivateKey.generate()
        entry1 = sign_entry(listing, publisher)
        write_catalog(index, catalog, entry1["api_version"], 1, [entry1], [entry1])
        run(directory, "git", "config", "--global", f"url.{source.as_uri()}.insteadOf", ORIGIN)
        install_and_open(source, directory, rev, index, catalog, publisher, entry1)
        print(f"Quickstart created, edited, checked, previewed and installed {APP} at {rev}.")
        print("Verified Seatbelt sandbox, nested probe_home, signed tarball & chained-symlink rejection, and revocation retention.")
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
