"""Security boundary, key-rotation/revocation, and APFS archive proofs for dev_session_quickstart."""

from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tarfile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

APP = "notes-demo"
ORIGIN = "https://github.com/example/notes-demo.git"
NOGIT_ORIGIN = "https://github.com/example/notes-demo-tarball-only.git"
TITLE = "My first note: Hello LastDB"

SANDBOX_PROBE_PY = """\
import http.client, json, os, socket, subprocess, sys
from pathlib import Path
if sys.argv[1] == "af-unix-probe":
    sock_path = os.path.join(os.environ["LASTDB_HOME"], "owner.sock")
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
if sys.platform == "darwin":
    denied_reads = (
        owner_home / "recovery-phrase.txt",
        apps_root / "other-app/data/secret.txt",
        apps_root / "other-app/last-steps.log",
        apps_root / "notes-demo/last-steps.log",
        apps_root / "private-lists.json",
        os_home / ".config/lastdb/secret.json",
        os_home / ".local/state/lastdb-app-registry/cache.json",
        os_home / ".ssh/id_ed25519",
        os_home / "Library/Keychains/login.keychain-db",
    )
    for secret in denied_reads:
        try:
            secret.read_text()
            raise SystemExit(f"sandbox allowed reading {secret}")
        except PermissionError:
            pass
    for sock_name in ("owner.sock", "apps.sock"):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.connect(str(owner_home / sock_name))
            raise SystemExit(f"sandbox allowed connecting to {sock_name}")
        except PermissionError:
            pass
        finally:
            sock.close()
    denied_writes = (
        os_home / ".config/lastdb/sandbox-escape",
        os_home / ".local/state/lastdb-app-registry/sandbox-escape",
        os_home / ".local/bin/sandbox-escape",
        os_home / ".zshrc",
        os_home / ".gitconfig",
        os_home / ".bun/bin/sandbox-escape",
        os_home / "Library/LaunchAgents/escape.plist",
        os_home / "Library/Preferences/escape.plist",
    )
    for target in denied_writes:
        try:
            target.write_text("x")
            raise SystemExit(f"sandbox allowed writing {target}")
        except PermissionError:
            pass
nested = subprocess.run(
    [str(os_home / ".local/bin/notes-demo"), "roundtrip", "Nested Command"],
    capture_output=True, text=True, check=False,
)
assert nested.returncode == 0 and nested.stdout.strip() == "My first note: Nested Command", (
    f"sandbox command-link subcall failed: {nested.returncode} {nested.stdout} {nested.stderr}"
)
(Path(os.environ["LASTDB_APP_DATA"]) / "sandbox-ok.txt").write_text("ok")
print("SANDBOX_OK")
"""


def sign_tarball_meta(publisher, sha, gz_bytes, app_id=APP):
    from dev_session_quickstart import encode, json_bytes

    digest = hashlib.sha256(gz_bytes).hexdigest()
    stmt = {"kind": "lastdb:app-tarball:v1", "app_id": app_id, "sha": sha,
            "tarball_sha256": digest, "size": len(gz_bytes)}
    return {f"{app_id}@{sha}": {"sha256": digest, "size": len(gz_bytes),
                                "publisher_key": encode(publisher.public_key().public_bytes_raw()),
                                "publisher_sig": encode(publisher.sign(json_bytes(stmt)))}}


def sign_revocation_entry(signer, api, target_type, target_value, app_id=APP):
    from dev_session_quickstart import encode, json_bytes

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stmt = {"kind": "lastdb:app-revocation:v1", "app_id": app_id, "channel": "next", "api_version": api,
            "target": {"type": target_type, "value": target_value},
            "reason": "quickstart revocation proof", "revoked_at": now}
    return {"statement": stmt, "signer_key": encode(signer.public_key().public_bytes_raw()),
            "sig": encode(signer.sign(json_bytes(stmt)))}


def sign_rotation_entry(old_key, new_key, app_id=APP, kind="lastdb:app-key-rotation:v1", extra=None):
    from dev_session_quickstart import encode, json_bytes

    old_b64 = encode(old_key.public_key().public_bytes_raw())
    new_b64 = encode(new_key.public_key().public_bytes_raw())
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stmt = {"kind": kind, "app_id": app_id, "old_publisher_key": old_b64, "new_publisher_key": new_b64}
    if extra:
        stmt.update(extra)
    return {"app_id": app_id, "old_publisher_key": old_b64, "new_publisher_key": new_b64,
            "statement": stmt, "old_sig": encode(old_key.sign(json_bytes(stmt))), "rotated_at": now}


def build_checkout_tar_gz(source, run_fn):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
            for rel in sorted(run_fn(source, "git", "ls-files").splitlines()):
                full = source / rel
                data = full.read_bytes()
                info = tarfile.TarInfo(name=rel)
                info.size, info.mode = len(data), (0o755 if os.access(full, os.X_OK) else 0o644)
                tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def build_custom_tar_gz(manifest_bytes, files=(), symlinks=()):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
            m = tarfile.TarInfo(name="lastdb-app.json")
            m.size, m.mode = len(manifest_bytes), 0o644
            tar.addfile(m, io.BytesIO(manifest_bytes))
            for name, body in files:
                f = tarfile.TarInfo(name=name)
                f.size, f.mode = len(body), 0o644
                tar.addfile(f, io.BytesIO(body))
            for link_path, link_target in symlinks:
                s = tarfile.TarInfo(name=link_path)
                s.type, s.linkname = tarfile.SYMTYPE, link_target
                tar.addfile(s)
    return buf.getvalue()


def prepare_tarball_release(source, version_str, commit_fn, preview_fn, run_fn):
    manifest_path = source / "lastdb-app.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["version"] = version_str
    probe_list = manifest.setdefault("install", {}).setdefault("probe", [])
    af_probe = {"argv": [f"./bin/{APP}", "af-unix-probe"], "timeout_s": 10}
    if af_probe not in probe_list:
        probe_list.append(af_probe)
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
    rev, key = commit_fn(source, f"Release {version_str}"), f"url.{source.as_uri()}.insteadOf"
    run_fn(source, "git", "config", "--global", "--unset", key)
    try:
        listing = preview_fn(source, rev)
    finally:
        run_fn(source, "git", "config", "--global", key, ORIGIN)
    return rev, listing, build_checkout_tar_gz(source, run_fn)


def verify_nested_probe_home(source, directory, prefix, index, exec_node):
    from dev_session_quickstart import require, run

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
    require(res[0]["app_id"] == APP and (nested_apps / APP / "current").is_symlink(),
            f"nested LASTDB_APPS_ROOT install failed: {res}")
    leftover = set(Path("/tmp").glob("lastdb-probe-*")) - before
    require(not leftover, f"leftover /tmp/lastdb-probe-* dirs: {leftover}")
    run(source, *exec_node, "install", APP, "--env", "prod", "--channel", "next",
        "--index", str(index), "--accept-install", "--json")


def verify_legacy_installed_no_access(source, exec_node, index, catalog, entry1, listing2, apps_root, os_home, seq):
    from dev_session_quickstart import commit, json_bytes, require, run, sign_entry, write_catalog

    api, sa_id, sa_origin = entry1["api_version"], "schema-advisor", "https://github.com/example/schema-advisor.git"
    sa_repo = source.parent / "schema-advisor-repo"
    (sa_repo / "bin").mkdir(parents=True)
    sa_plan = {"probe": [{"argv": ["./bin/schema-advisor", "probe"], "timeout_s": 5}],
               "links": [{"source": "bin/schema-advisor", "command": "schema-advisor"}]}
    (sa_repo / "lastdb-app.json").write_text(json.dumps({"app_id": sa_id, "version": "0.2.2", "install": sa_plan}) + "\n")
    (sa_repo / "bin/schema-advisor").write_text("#!/bin/sh\n[ \"${1:-}\" = \"probe\" ] && exit 0\nprintf '%s\\n' \"${LASTDB_SOCKET_PATH:-}\"\n")
    (sa_repo / "bin/schema-advisor").chmod(0o755)
    sa_sha1 = commit(sa_repo, "Release 0.2.2")
    run(source, "git", "config", "--global", f"url.{sa_repo.as_uri()}.insteadOf", sa_origin)
    sa_pub, sa_base = Ed25519PrivateKey.generate(), {k: v for k, v in dict(listing2, app_id=sa_id).items() if k != "access"}
    sa_e1 = sign_entry(sa_base, sa_pub, source_override=sa_origin, sha_override=sa_sha1, version_override="0.2.2")
    write_catalog(index, catalog, api, seq, [entry1, sa_e1], [entry1, sa_e1])
    seq += 1
    new_err = run(source, *exec_node, "install", sa_id, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json", expected=None, capture_err=True)
    require("no lastdb access" in new_err.lower(), f"new install without access was not refused: {new_err}")

    base_rec = json.loads((apps_root / APP / "current/lastdb-app-install.json").read_text())
    ver_dir = apps_root / sa_id / "versions" / f"{sa_sha1}-1"
    shutil.copytree(sa_repo, ver_dir / "source")
    canon_plan = {"uses": [], "prepare": [], "post_install": [], "requires": [],
                  "probe": [{"argv": ["./bin/schema-advisor", "probe"], "timeout_s": 5, "accept_exit": [0]}],
                  "links": [{"source": "bin/schema-advisor", "command": "schema-advisor"}]}
    sa_rec = dict(base_rec, app_id=sa_id, sha=sa_sha1, version="0.2.2", publisher=sa_e1["publisher_key"],
                  consent_hash=hashlib.sha256(json_bytes(canon_plan)).hexdigest(), listing=sa_e1)
    (ver_dir / "lastdb-app-install.json").write_text(json.dumps(sa_rec, indent=2) + "\n")
    (apps_root / sa_id / "current").symlink_to(ver_dir)
    (os_home / ".local/bin/schema-advisor").symlink_to(apps_root / sa_id / "current/source/bin/schema-advisor")

    st = json.loads(run(source, *exec_node, "status", sa_id, "--check", "--json"))
    require(st[0]["state"] == "current" and st[0]["probe"] is None, f"legacy installed status --check failed: {st}")
    ls = json.loads(run(source, *exec_node, "list", "--env", "prod", "--channel", "next", "--index", str(index), "--json"))
    require(any(a["app_id"] == sa_id for a in ls["apps"]), f"list missing {sa_id}: {ls}")
    u0 = json.loads(run(source, *exec_node, "upgrade", sa_id, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json"))
    require(u0[0]["state"] == "current" and u0[0]["receipt"]["version"] == "0.2.2", f"legacy unchanged upgrade failed: {u0}")

    (sa_repo / "lastdb-app.json").write_text(json.dumps({"app_id": sa_id, "version": "0.2.3", "install": sa_plan}) + "\n")
    sa_sha2 = commit(sa_repo, "Release 0.2.3")
    sa_e2 = sign_entry(sa_base, sa_pub, source_override=sa_origin, sha_override=sa_sha2, version_override="0.2.3")
    write_catalog(index, catalog, api, seq, [entry1, sa_e2], [entry1, sa_e1, sa_e2])
    seq += 1
    u1 = json.loads(run(source, *exec_node, "upgrade", sa_id, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json"))
    require(u1[0]["state"] == "current" and u1[0]["receipt"]["version"] == "0.2.3", f"legacy new-version upgrade failed: {u1}")
    require(run(source, *exec_node, "run", sa_id, sa_id).endswith("lastdb-unavailable.sock"), "legacy no-access app got a LastDB socket")
    require(json.loads(run(source, *exec_node, "rollback", sa_id, "--json"))["version"] == "0.2.2", "legacy rollback failed")
    run(source, *exec_node, "remove", sa_id, "--delete-data", "--json")
    return seq


def exercise_missing_access_and_bad_archives(source, exec_node, index, catalog, publisher, entry1, listing2, tar_dir, apps_root, os_home):
    from dev_session_quickstart import require, run, sign_entry, write_catalog

    api = entry1["api_version"]
    no_access_dir = source.parent / "no-access-checkout"
    shutil.copytree(source, no_access_dir, ignore=shutil.ignore_patterns(".git", "node_modules"))
    na_manifest = json.loads((no_access_dir / "lastdb-app.json").read_text())
    na_manifest.pop("access", None)
    na_manifest["app_id"] = "no-access-app"
    (no_access_dir / "lastdb-app.json").write_text(json.dumps(na_manifest, indent=2) + "\n")
    co_err = run(source, *exec_node, "install", "--from-checkout", str(no_access_dir), "--accept-install", "--json", expected=None, capture_err=True)
    require("access" in co_err.lower(), f"--from-checkout without access was not refused: {co_err}")
    seq = verify_legacy_installed_no_access(source, exec_node, index, catalog, entry1, listing2, apps_root, os_home, 2)

    manifest_bytes = (source / "lastdb-app.json").read_bytes()
    cases = (
        ("b" * 40, "0.1.2", build_custom_tar_gz(manifest_bytes, symlinks=(("a/b/c/s1", "../../.."), ("s2", "a/b/c/s1/../../outside"))), "escapes archive root"),
        ("c" * 40, "0.1.3", build_custom_tar_gz(manifest_bytes, symlinks=(("dangling", "missing_dir/../../outside_missing"),)), "escapes archive root"),
        ("d" * 40, "0.1.4", build_custom_tar_gz(manifest_bytes, files=((".GIT/config", b"x"),)), "forbidden path"),
        ("e" * 40, "0.1.5", build_custom_tar_gz(manifest_bytes, files=(("Foo.txt", b"1"), ("foo.txt", b"2"))), "case-colliding"),
    )
    for bad_sha, bad_ver, bad_gz, needle in cases:
        (tar_dir / f"{bad_sha}.tar.gz").write_bytes(bad_gz)
        bad_entry = sign_entry(listing2, publisher, source_override=NOGIT_ORIGIN, sha_override=bad_sha, version_override=bad_ver)
        write_catalog(index, catalog, api, seq, [bad_entry], [entry1, bad_entry],
                      tarballs=sign_tarball_meta(publisher, bad_sha, bad_gz))
        seq += 1
        err = run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next",
                  "--index", str(index), "--accept-install", "--json", expected=None, capture_err=True)
        require(needle in err.lower(), f"archive case {bad_ver} ({needle}) was not rejected: {err}")
    return seq


def exercise_security_controls(source, directory, prefix, exec_node, index, catalog, publisher, entry1, owner_home, apps_root):
    from dev_session_quickstart import commit, encode, preview, require, run, sign_entry, write_catalog

    api = entry1["api_version"]
    os_home = Path(os.environ["HOME"])
    for d in (os_home / ".config/lastdb", os_home / ".local/state/lastdb-app-registry",
              os_home / ".ssh", os_home / "Library/Keychains", os_home / "Library/LaunchAgents",
              os_home / "Library/Preferences", os_home / ".bun/bin", os_home / ".local/bin"):
        d.mkdir(parents=True, exist_ok=True)
    for f in (os_home / ".config/lastdb/secret.json", os_home / ".local/state/lastdb-app-registry/cache.json",
              os_home / ".ssh/id_ed25519", os_home / "Library/Keychains/login.keychain-db"):
        f.write_text("secret\n")
    (owner_home / "recovery-phrase.txt").write_text("synthetic-ci-phrase\n")
    (apps_root / "other-app/data").mkdir(parents=True, exist_ok=True)
    (apps_root / "other-app/data/secret.txt").write_text("sibling-secret\n")
    (apps_root / "other-app/last-steps.log").write_text("sibling-log\n")
    (apps_root / APP / "last-steps.log").write_text("self-step-log\n")
    (apps_root / "private-lists.json").write_text("{}\n")

    rev2, listing2, gz2 = prepare_tarball_release(source, "0.1.1", commit, preview, run)
    tar_dir = index / "tarballs" / APP
    tar_dir.mkdir(parents=True, exist_ok=True)
    tar_file = tar_dir / f"{rev2}.tar.gz"
    seq = exercise_missing_access_and_bad_archives(source, exec_node, index, catalog, publisher, entry1, listing2, tar_dir, apps_root, os_home)

    entry2_git, tar_meta2 = sign_entry(listing2, publisher), sign_tarball_meta(publisher, rev2, gz2)
    tar_file.unlink(missing_ok=True)
    write_catalog(index, catalog, api, seq, [entry2_git], [entry1, entry2_git], tarballs=tar_meta2)
    seq += 1
    missing_err = run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json", expected=None, capture_err=True)
    require("missing" in missing_err.lower(), f"missing signed tarball did not fail closed: {missing_err}")

    tampered = bytearray(gz2)
    tampered[-1] ^= 0xFF
    tar_file.write_bytes(bytes(tampered))
    sha_err = run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json", expected=None, capture_err=True)
    require("sha-256 mismatch" in sha_err.lower(), f"tampered tarball did not fail closed: {sha_err}")

    tar_file.write_bytes(gz2)
    entry2_nogit = sign_entry(listing2, publisher, source_override=NOGIT_ORIGIN)
    write_catalog(index, catalog, api, seq, [entry2_nogit], [entry1, entry2_nogit], tarballs=tar_meta2)
    seq += 1
    run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json")
    probe_args = ["run", APP, APP, "sandbox-probe", str(owner_home), str(apps_root), str(os_home)]
    require(run(source, *exec_node, *probe_args) == "SANDBOX_OK", "sandbox probe failed")
    spoofed = run(source, *prefix, "exec", "owner", "--", "/usr/bin/env", "LASTDB_IN_APP_SANDBOX=1", "lastdb", "app", *probe_args)
    require(spoofed == "SANDBOX_OK", "LASTDB_IN_APP_SANDBOX=1 bypassed Seatbelt")
    verify_nested_probe_home(source, directory, prefix, index, exec_node)
    if sys.platform == "darwin":
        outer_err = run(source, *prefix, "exec", "owner", "--", "sandbox-exec", "-p", "(version 1)(allow default)", "lastdb", "app", "run", APP, APP, "roundtrip", "Hello", expected=None, capture_err=True)
        require("outer macos seatbelt sandbox" in outer_err.lower(), f"permissive outer Seatbelt did not fail closed: {outer_err}")

    # Key rotation K1 -> K2 where K2 revokes K1 upgrades notes-demo smoothly, while future rotation quarantines only its app.
    publisher2 = Ed25519PrivateKey.generate()
    rev3, listing3, gz3 = prepare_tarball_release(source, "0.2.0", commit, preview, run)
    (tar_dir / f"{rev3}.tar.gz").write_bytes(gz3)
    entry3_k2 = sign_entry(listing3, publisher2, source_override=NOGIT_ORIGIN)
    tar_meta23 = {**tar_meta2, **sign_tarball_meta(publisher2, rev3, gz3)}
    rot_k1_k2 = sign_rotation_entry(publisher, publisher2)
    rev_k1_by_k2 = sign_revocation_entry(publisher2, api, "publisher_key", encode(publisher.public_key().public_bytes_raw()))
    fut_k1, fut_k2 = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    fut_e1 = sign_entry(dict(listing3, app_id="future-rot-app"), fut_k1, source_override=NOGIT_ORIGIN, sha_override="9" * 40, version_override="0.1.0")
    fut_entry = sign_entry(dict(listing3, app_id="future-rot-app"), fut_k2, source_override=NOGIT_ORIGIN, sha_override="f" * 40)
    fut_rot = sign_rotation_entry(fut_k1, fut_k2, app_id="future-rot-app", kind="lastdb:app-key-rotation:v2", extra={"future_flag": True})
    write_catalog(index, catalog, api, seq, [entry3_k2, fut_entry], [entry1, entry2_nogit, entry3_k2, fut_e1, fut_entry],
                  tarballs=tar_meta23, revocations=[rev_k1_by_k2], key_rotations=[rot_k1_k2, fut_rot])
    seq += 1
    fut_err = run(source, *exec_node, "install", "future-rot-app", "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json", expected=None, capture_err=True)
    require("newer registry format" in fut_err.lower(), f"future rotation app was not quarantined: {fut_err}")

    upg3 = json.loads(run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json"))
    require(upg3[0]["state"] == "current" and upg3[0]["receipt"]["sha"] == rev3, f"K1->K2 rotation with K1 revoked did not upgrade cleanly: {upg3}")
    require(run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello LastDB") == TITLE, "K2 release roundtrip failed")

    # Cross-publisher forged revocation must NOT deactivate notes-demo.
    other_pub = Ed25519PrivateKey.generate()
    write_catalog(index, catalog, api, seq, [entry3_k2], [entry3_k2], tarballs=tar_meta23, revocations=[sign_revocation_entry(other_pub, api, "version", "0.2.0")])
    seq += 1
    run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json")

    # Legitimate K2 self-revocation deactivates app, blocks launch, and persists across seq omitting revocations.
    real_rev_k2 = sign_revocation_entry(publisher2, api, "publisher_key", encode(publisher2.public_key().public_bytes_raw()))
    write_catalog(index, catalog, api, seq, [entry3_k2], [entry3_k2], tarballs=tar_meta23, revocations=[real_rev_k2])
    seq += 1
    deact = json.loads(run(source, *exec_node, "upgrade", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--accept-install", "--json"))
    require(deact[0]["state"] == "deactivated" and deact[0]["receipt"]["inactive"] is True, f"not deactivated: {deact}")
    run_err = run(source, *exec_node, "run", APP, APP, "roundtrip", "Hello", expected=None, capture_err=True)
    require("deactivated" in run_err, f"deactivated app was allowed to run: {run_err}")
    write_catalog(index, catalog, api, seq, [entry3_k2], [entry3_k2], tarballs=tar_meta23)
    retained_err = run(source, *exec_node, "list", APP, "--env", "prod", "--channel", "next", "--index", str(index), "--json", expected=None, capture_err=True)
    require(f"No app named '{APP}'" in retained_err, f"omitted revocation resurrected revoked app: {retained_err}")
    require((apps_root / APP / "last-steps.log").exists(), "expected last-steps.log before remove")
    run(source, *exec_node, "remove", APP, "--delete-data", "--json")
    require(not (apps_root / APP).exists(), f"app directory remained after remove --delete-data: {list((apps_root / APP).iterdir()) if (apps_root / APP).exists() else []}")
