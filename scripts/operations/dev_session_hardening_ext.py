"""Round-10 live proofs: tarball delegate revocation, manifest access parity, app_bind eviction, and Seatbelt status."""

import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from v1_records import contract  # noqa: E402
from dev_session_hardening import _dry_run_listing, _init_repo, _uds_post
from dev_session_security import (
    build_checkout_tar_gz,
    build_custom_tar_gz,
    sign_revocation_entry,
    sign_rotation_entry,
    sign_tarball_meta,
)

REV_DEL_APP = "rev-del-app"
MISMATCH_APP = "mismatch-access"
NOOP_BINDER_APP = "noop-binder"
SELF_STATUS_APP = "self-status-app"

SELF_STATUS_SCRIPT = """#!/usr/bin/env python3
import json, os, subprocess, sys
from pathlib import Path

if sys.argv[1] == "probe":
    print("probe-ok")
    raise SystemExit(0)

r10_index = sys.argv[2]
assert "XDG_STATE_HOME" not in os.environ, f"leaked XDG_STATE_HOME: {os.environ.get('XDG_STATE_HOME')}"
assert "XDG_CONFIG_HOME" not in os.environ, f"leaked XDG_CONFIG_HOME: {os.environ.get('XDG_CONFIG_HOME')}"
home = os.environ["LASTDB_HOME"]
app_data = Path(os.environ["LASTDB_APP_DATA"])

st = subprocess.run(
    ["lastdb", "--data-dir", home, "app", "status", "self-status-app", "--check", "--json"],
    capture_output=True, text=True, timeout=30, check=False,
)
assert st.returncode == 0, f"sandbox status --check failed: {st.returncode} {st.stdout} {st.stderr}"
rows = json.loads(st.stdout)
assert rows[0]["state"] == "current" and rows[0]["probe"] is None, f"unexpected status: {rows}"
assert (app_data / "tmp/last-steps.log").is_file(), "sandbox step_log did not write under app_data/tmp"

poison_env = {**os.environ, "XDG_STATE_HOME": str(Path(os.environ["HOME"]) / ".local/state")}
ls = subprocess.run(
    ["lastdb", "--data-dir", home, "app", "list", "--env", "prod", "--channel", "next",
     "--index", r10_index, "--json"],
    env=poison_env, capture_output=True, text=True, timeout=30, check=False,
)
assert ls.returncode == 0, f"sandbox list with poisoned XDG_STATE_HOME failed: {ls.returncode} {ls.stderr}"
assert (app_data / "state/lastdb-app-registry").is_dir(), "sandbox list did not cache under LASTDB_APP_DATA/state"
print("SELF_STATUS_SEATBELT_OK")
"""


def _uds_get(sock_path, route):
    conn = http.client.HTTPConnection("localhost", timeout=10)
    conn.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.sock.settimeout(10)
    conn.sock.connect(str(sock_path))
    try:
        conn.request("GET", route)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def _sign_delegated_tarball_meta(root_pub, delegate_key, sha, gz_bytes, app_id):
    from dev_session_quickstart import encode, json_bytes

    root_b64 = encode(root_pub.public_key().public_bytes_raw())
    del_b64 = encode(delegate_key.public_key().public_bytes_raw())
    del_stmt = {
        "kind": "lastdb:app-publisher-delegation:v1",
        "publisher_key": root_b64,
        "delegate_key": del_b64,
        "app_id": app_id,
    }
    delegation = {
        "delegate_key": del_b64,
        "app_id": app_id,
        "root_sig": encode(root_pub.sign(json_bytes(del_stmt))),
    }
    digest = __import__("hashlib").sha256(gz_bytes).hexdigest()
    tar_stmt = {
        "kind": "lastdb:app-tarball:v1",
        "app_id": app_id,
        "sha": sha,
        "tarball_sha256": digest,
        "size": len(gz_bytes),
    }
    return del_b64, {
        f"{app_id}@{sha}": {
            "sha256": digest,
            "size": len(gz_bytes),
            "publisher_key": root_b64,
            "publisher_delegation": delegation,
            "publisher_sig": encode(delegate_key.sign(json_bytes(tar_stmt))),
        }
    }


def _verify_revoked_delegate_tarball(source, directory, exec_node, r10_index, catalog, seq):
    from dev_session_quickstart import require, run, sign_entry, write_catalog

    repo = directory / f"{REV_DEL_APP}-repo"
    origin = f"https://github.com/example/{REV_DEL_APP}.git"
    sha = _init_repo(repo, origin, REV_DEL_APP, "0.1.0",
                     {"read": [], "write": [], "extensions": []}, "#!/bin/sh\nexit 0\n")
    listing = _dry_run_listing(source, repo, origin, exec_node)
    api = listing["api_version"]
    gz = build_checkout_tar_gz(repo, run)
    tar_dir = r10_index / "tarballs" / REV_DEL_APP
    tar_dir.mkdir(parents=True, exist_ok=True)
    (tar_dir / f"{sha}.tar.gz").write_bytes(gz)

    root_pub, delegate_ci = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    entry_root = sign_entry(listing, root_pub)
    del_b64, tar_meta = _sign_delegated_tarball_meta(root_pub, delegate_ci, sha, gz, REV_DEL_APP)

    write_catalog(r10_index, catalog, api, seq, [entry_root], [entry_root], tarballs=tar_meta)
    seq += 1
    human_list = run(source, *exec_node, "list", REV_DEL_APP, "--env", "prod", "--channel", "next",
                     "--index", str(r10_index))
    require("releases.signed.json" in human_list, f"describe_interface did not show releases.signed.json: {human_list}")

    rev_del = sign_revocation_entry(root_pub, api, "delegate_key", del_b64, app_id=REV_DEL_APP)
    write_catalog(r10_index, catalog, api, seq, [entry_root], [entry_root],
                  tarballs=tar_meta, revocations=[rev_del])
    seq += 1
    all_list = json.loads(run(source, *exec_node, "list", "--env", "prod", "--channel", "next",
                              "--index", str(r10_index), "--json"))
    require(f"{REV_DEL_APP}@{sha}" not in (all_list.get("tarballs") or {}),
            f"revoked-delegate tarball remained in list.tarballs: {all_list}")
    inst_err = run(source, *exec_node, "install", REV_DEL_APP, "--env", "prod", "--channel", "next",
                   "--index", str(r10_index), "--accept-install", "--json", expected=None, capture_err=True)
    require(REV_DEL_APP in inst_err, f"revoked-delegate tarball install did not fail closed: {inst_err}")

    rot_index = directory / "r10-rot-tarball-index"
    (rot_index / "tarballs" / REV_DEL_APP).mkdir(parents=True, exist_ok=True)
    (rot_index / "tarballs" / REV_DEL_APP / f"{sha}.tar.gz").write_bytes(gz)
    root_pub2 = Ed25519PrivateKey.generate()
    rot_link = sign_rotation_entry(root_pub, root_pub2, app_id=REV_DEL_APP)
    rev_by_k2 = sign_revocation_entry(root_pub2, api, "delegate_key", del_b64, app_id=REV_DEL_APP)
    write_catalog(rot_index, catalog, api, 1, [entry_root], [entry_root],
                  tarballs=tar_meta, revocations=[rev_by_k2], key_rotations=[rot_link])
    rot_err = run(source, *exec_node, "install", REV_DEL_APP, "--env", "prod", "--channel", "next",
                  "--index", str(rot_index), "--accept-install", "--json", expected=None, capture_err=True)
    require(REV_DEL_APP in rot_err, f"rotated-publisher delegate tarball revocation did not fail closed: {rot_err}")
    return api, seq


def _verify_manifest_access_mismatch(source, directory, exec_node, r10_index, catalog, api, apps_root, seq):
    from dev_session_quickstart import json_bytes, require, run, sign_entry, write_catalog

    repo = directory / f"{MISMATCH_APP}-repo"
    origin = f"https://github.com/example/{MISMATCH_APP}.git"
    _init_repo(repo, origin, MISMATCH_APP, "0.1.0",
               {"read": [], "write": [], "extensions": []}, "#!/bin/sh\nexit 0\n")
    listing = _dry_run_listing(source, repo, origin, exec_node)
    base_manifest = json.loads((repo / "lastdb-app.json").read_text())
    pub = Ed25519PrivateKey.generate()
    tar_dir = r10_index / "tarballs" / MISMATCH_APP
    tar_dir.mkdir(parents=True, exist_ok=True)

    for bad_sha, ver, bad_access, needle in (
        ("1" * 40, "0.1.0", {"read": "*", "write": [], "extensions": []}, "access.read"),
        ("2" * 40, "0.1.1", {"read": [], "write": [], "extensions": ["mailbox"]}, "access.extensions"),
    ):
        tampered = dict(base_manifest, version=ver, access=bad_access)
        gz = build_custom_tar_gz(
            json_bytes(tampered),
            files=((f"bin/{MISMATCH_APP}", b"#!/bin/sh\nexit 0\n"),),
        )
        (tar_dir / f"{bad_sha}.tar.gz").write_bytes(gz)
        entry = sign_entry(listing, pub, sha_override=bad_sha, version_override=ver)
        t_meta = sign_tarball_meta(pub, bad_sha, gz, app_id=MISMATCH_APP)
        write_catalog(r10_index, catalog, api, seq, [entry], [entry], tarballs=t_meta)
        seq += 1
        err = run(source, *exec_node, "install", MISMATCH_APP, "--env", "prod", "--channel", "next",
                  "--index", str(r10_index), "--accept-install", "--json", expected=None, capture_err=True)
        require(needle in err.lower() and "differs from the signed listing" in err.lower(),
                f"manifest access mismatch ({needle}) was not rejected: {err}")
        require(not (apps_root / MISMATCH_APP / "current").exists(),
                f"mismatched manifest app activated: {apps_root / MISMATCH_APP}")
    return seq


def _find_foreign_eperm_pid(fallback_pid):
    for candidate in range(2, 600):
        try:
            os.kill(candidate, 0)
        except PermissionError:
            return candidate
        except ProcessLookupError:
            continue
    return fallback_pid


def _verify_app_bind_eviction_and_launcher_prune(
    source, directory, exec_node, r10_index, catalog, owner_socket, seq
):
    from dev_session_quickstart import require, run, sign_entry, write_catalog

    l_app, t_app = "evict-launcher", "evict-target"
    l_data, t_data = directory / l_app / "data", directory / t_app / "data"
    l_data.mkdir(parents=True, exist_ok=True)
    t_data.mkdir(parents=True, exist_ok=True)
    temp_ldirs = []
    try:
        st, body = _uds_post(owner_socket, "/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": l_app, "data": str(l_data),
            "access": {"read": [], "write": [], "extensions": ["app_bind"]},
        })
        require(st == 200, f"register {l_app} failed: {st} {body}")
        st, body = _uds_post(owner_socket, "/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": t_app, "data": str(t_data),
            "access": {"read": [], "write": [], "extensions": []},
        })
        require(st == 200, f"register {t_app} failed: {st} {body}")
        st, l_bind = _uds_post(owner_socket, "/api/apps/bind", {"app": l_app})
        require(st == 200, f"bind {l_app} failed: {st} {l_bind}")
        launcher_sock = Path(l_bind["socket"])

        # Non-PID SDK app_bind request: must NOT be treated as immediately exited!
        st, sdk_bind = _uds_post(
            launcher_sock, "/v1/x/app_bind", {"app": t_app}, headers={"X-LastDB-App": l_app}
        )
        require(st == 200, f"SDK non-PID app_bind failed: {st} {sdk_bind}")
        sdk_sock = Path(sdk_bind["socket"])
        require(_uds_get(sdk_sock, "/api/version")[0] == 200, "initial SDK non-PID socket unreachable")

        dummy = subprocess.Popen([sys.executable, "-c", "pass"])
        dummy.wait(timeout=10)
        dead_pid = dummy.pid
        eperm_pid = _find_foreign_eperm_pid(dead_pid)

        first_dead_sock = None
        for idx in range(260):
            ldir_name = f"lastdb-launched-{uuid.uuid4().hex}"
            ldir_path = Path("/tmp") / ldir_name
            ldir_path.mkdir(mode=0o700)
            temp_ldirs.append(ldir_path)
            pid_hdr = str(eperm_pid if idx == 0 else dead_pid)
            st, rep = _uds_post(
                launcher_sock,
                "/v1/x/app_bind",
                {"app": t_app, "launcher_dir": ldir_name},
                headers={"X-LastDB-App": l_app, "X-LastDB-Consumer-Pid": pid_hdr},
            )
            require(st == 200, f"app_bind slot {idx} failed: {st} {rep}")
            if idx == 0:
                first_dead_sock = Path(rep["socket"])

        require(_uds_get(sdk_sock, "/api/version")[0] == 200,
                "non-PID SDK app_bind socket was prematurely evicted ahead of dead/EPERM PID sockets")
        require(first_dead_sock is not None and not first_dead_sock.exists(),
                f"EPERM/dead PID socket {first_dead_sock} was not evicted first")
    finally:
        _uds_post(owner_socket, "/api/apps/unregister", {"app": l_app})
        _uds_post(owner_socket, "/api/apps/unregister", {"app": t_app})
        for ldir_path in temp_ldirs:
            if ldir_path.exists():
                for child in ldir_path.iterdir():
                    child.unlink(missing_ok=True)
                ldir_path.rmdir()

    # Unused /tmp/lastdb-launched-<uuid> directory from an exited app_bind CLI must be pruned by lastdbd.
    repo = directory / f"{NOOP_BINDER_APP}-repo"
    origin = f"https://github.com/example/{NOOP_BINDER_APP}.git"
    script = "#!/usr/bin/env python3\nimport os, sys\nif sys.argv[1:] == ['probe']: raise SystemExit(0)\nprint(os.environ['LASTDB_LAUNCHER_DIR'])\n"
    _init_repo(repo, origin, NOOP_BINDER_APP, "0.1.0",
               {"read": [], "write": [], "extensions": ["app_bind"]}, script)
    listing = _dry_run_listing(source, repo, origin, exec_node)
    entry = sign_entry(listing, Ed25519PrivateKey.generate())
    write_catalog(r10_index, catalog, entry["api_version"], seq, [entry], [entry])
    seq += 1
    run(source, *exec_node, "install", NOOP_BINDER_APP, "--env", "prod", "--channel", "next",
        "--index", str(r10_index), "--accept-install", "--json")
    launched_name = run(source, *exec_node, "run", NOOP_BINDER_APP, NOOP_BINDER_APP, "run").strip()
    require(launched_name.startswith("lastdb-launched-"), f"unexpected launcher dir: {launched_name}")
    _uds_post(owner_socket, "/api/apps/bind", {"app": NOOP_BINDER_APP})
    require(not (Path("/tmp") / launched_name).exists(),
            f"unused launcher dir /tmp/{launched_name} leaked after process exit and bind reap")
    run(source, *exec_node, "remove", NOOP_BINDER_APP, "--delete-data", "--json")
    return seq


def _verify_seatbelt_status_and_cache(source, directory, prefix, exec_node, r10_index, catalog, seq):
    from dev_session_quickstart import require, run, sign_entry, write_catalog

    repo = directory / f"{SELF_STATUS_APP}-repo"
    origin = f"https://github.com/example/{SELF_STATUS_APP}.git"
    schema = {
        "name": "Item",
        "purpose_statement": "Synthetic item with alternate key for sandboxed status --check proof.",
        "schema_type": "Hash",
        "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
        "fields": ["item_id", "tag"],
        "field_types": {"item_id": "String", "tag": "String"},
        "field_descriptions": {"item_id": "Primary item identifier.", "tag": "Tag alternate key."},
        "field_keys": {"tag": {"alternate_key": True}},
    }
    fq = f"{SELF_STATUS_APP}/Item"
    _init_repo(repo, origin, SELF_STATUS_APP, "0.1.0",
               {"read": [fq], "write": [fq], "extensions": []}, SELF_STATUS_SCRIPT, schemas=[schema])
    listing = _dry_run_listing(source, repo, origin, exec_node)
    entry = sign_entry(listing, Ed25519PrivateKey.generate())
    write_catalog(r10_index, catalog, entry["api_version"], seq, [entry], [entry])
    seq += 1
    run(source, *exec_node, "install", SELF_STATUS_APP, "--env", "prod", "--channel", "next",
        "--index", str(r10_index), "--accept-install", "--json")

    os_home = Path(os.environ["HOME"])
    out = run(
        source, *prefix, "exec", "owner", "--", "/usr/bin/env",
        f"XDG_STATE_HOME={os_home / '.local/state'}",
        f"XDG_CONFIG_HOME={os_home / '.config'}",
        "lastdb", "app", "run", SELF_STATUS_APP, SELF_STATUS_APP, "check", str(r10_index),
    )
    require(out == "SELF_STATUS_SEATBELT_OK", f"Seatbelt self status/list check failed: {out}")

    if sys.platform == "darwin":
        denied_state = (directory / "denied-mutating-state").resolve()
        denied_state.mkdir(parents=True, exist_ok=True)
        sbpl = f'(version 1)(allow default)(deny file-read* file-write* (subpath "{denied_state}"))'
        mut_err = run(
            source, *prefix, "exec", "owner", "--", "/usr/bin/env",
            f"XDG_STATE_HOME={denied_state}",
            "sandbox-exec", "-p", sbpl,
            "lastdb", "app", "upgrade", SELF_STATUS_APP, "--env", "prod", "--channel", "next",
            "--index", str(r10_index), "--json",
            expected=None, capture_err=True,
        )
        require("failed" in mut_err.lower() or "permitted" in mut_err.lower() or "denied" in mut_err.lower(),
                f"mutating upgrade under cache-denying Seatbelt did not fail closed: {mut_err}")

    run(source, *exec_node, "remove", SELF_STATUS_APP, "--delete-data", "--json")
    return seq


def exercise_round10_hardening(source, directory, prefix, exec_node, catalog, owner_node, apps_root):
    r10_index = directory / "r10-hardening-index"
    api, seq = _verify_revoked_delegate_tarball(source, directory, exec_node, r10_index, catalog, 1)
    seq = _verify_manifest_access_mismatch(
        source, directory, exec_node, r10_index, catalog, api, apps_root, seq
    )
    seq = _verify_app_bind_eviction_and_launcher_prune(
        source, directory, exec_node, r10_index, catalog, owner_node["socket"], seq
    )
    _verify_seatbelt_status_and_cache(source, directory, prefix, exec_node, r10_index, catalog, seq)
