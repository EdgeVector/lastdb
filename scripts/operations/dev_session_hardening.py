"""Round-9 app extension, automatic access-widening upgrade, reserved owner id, rotation, and upgrade proofs."""

from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from harness import send_unix_request  # noqa: E402
from v1_records import contract  # noqa: E402
from dev_session_security import sign_revocation_entry, sign_rotation_entry

MAILBOX_APP = "mailbox-managed"
CONSENT_APP = "consent-app"
ROT3_APP = "rot3-app"

# The managed app under test speaks the socket API itself (no harness on its path).
MAILBOX_APP_SCRIPT = """#!/usr/bin/env python3
import base64, http.client, json, os, socket, sys

if sys.argv[1] == "probe":
    raise SystemExit(0)

owner_stmt = sys.argv[2]
sock_path, app_id = os.environ["LASTDB_SOCKET_PATH"], os.environ["LASTDB_APP"]

def post(payload):
    conn = http.client.HTTPConnection("localhost", timeout=15)
    conn.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.sock.settimeout(15)
    conn.sock.connect(sock_path)
    try:
        conn.request("POST", "/app/x/mailbox", json.dumps(payload),
                     {"Content-Type": "application/json", "X-LastDB-App": app_id})
        resp = conn.getresponse()
        return resp.status, json.loads(resp.read())
    finally:
        conn.close()

st, ident = post({"action": "identity"})
assert st == 200 and isinstance(ident.get("signer"), str), f"identity failed: {st} {ident}"
st, signed = post({"action": "sign", "purpose": "managed-proof", "payload": {"n": 7}})
assert st == 200 and "statement" in signed, f"sign failed: {st} {signed}"
st, ver = post({"action": "verify", "purpose": "managed-proof", "statement": signed["statement"]})
assert st == 200 and ver["signer"] == ident["signer"] and ver["payload"] == {"n": 7}, ver
st, cross = post({"action": "verify", "purpose": "owner-check", "statement": owner_stmt})
assert st == 400, f"app verified owner-scoped statement: {st} {cross}"
big_plain = base64.b64encode(b"x" * 70000).decode("ascii")
hdr = {"version": 1, "kind": "mailbox", "address": "34" * 32, "issued_at_ms": "1"}
st, too_big = post({"action": "seal", "header": hdr, "recipient_key": ident["encryption_key"],
                    "plaintext": big_plain})
assert st == 413 and too_big["error"]["code"] == "too_large", f"oversized seal not 413: {st} {too_big}"
small_plain = base64.b64encode(b"managed-mailbox-ok").decode("ascii")
st, sealed = post({"action": "seal", "header": hdr, "recipient_key": ident["encryption_key"],
                   "plaintext": small_plain})
assert st == 200, f"seal failed: {st} {sealed}"
st, opened = post({"action": "open", "object": sealed["object"]})
assert st == 200 and opened["plaintext"] == small_plain, f"open failed: {st} {opened}"
print("MAILBOX_MANAGED_OK")
"""


def _uds_post(sock_path, route, payload, headers=None):
    """One contract-checked POST on a node socket."""
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    status, raw, _, _, _ = send_unix_request(sock_path, "POST", route, payload, hdrs, timeout=15)
    return status, json.loads(raw) if raw else {}


def _init_repo(repo_dir, origin, app_id, version, access, script_text, schemas=None):
    from dev_session_quickstart import run

    (repo_dir / "bin").mkdir(parents=True, exist_ok=True)
    script = repo_dir / "bin" / app_id
    script.write_text(script_text)
    script.chmod(0o755)
    manifest = {
        "app_id": app_id,
        "version": version,
        "app_api_version": contract.APP_API_VERSION,
        "audience": "public",
        "metadata": {
            "display_name": app_id,
            "description": f"LastDB app {app_id}.",
        },
        "schemas": schemas or [],
        "access": access,
        "install": {
            "probe": [{"argv": [f"./bin/{app_id}", "probe"], "timeout_ms": 10_000}],
            "links": [{"source": f"bin/{app_id}", "command": app_id}],
        },
    }
    contract.validate("AppManifest", manifest)
    (repo_dir / "lastdb-app.json").write_text(json.dumps(manifest, indent=2) + "\n")
    if not (repo_dir / ".git").exists():
        run(repo_dir, "git", "init", "-q")
        run(repo_dir, "git", "remote", "add", "origin", origin)
    run(repo_dir, "git", "add", ".")
    run(repo_dir, "git", "-c", "user.name=LastDB CI", "-c", "user.email=lastdb-ci@example.invalid",
        "commit", "-qm", f"Release {version}")
    run(repo_dir, "git", "config", "--global", f"url.{repo_dir.as_uri()}.insteadOf", origin)
    return run(repo_dir, "git", "rev-parse", "HEAD")


def _dry_run_listing(source, repo_dir, origin, exec_node):
    from dev_session_quickstart import require, run

    key = f"url.{repo_dir.as_uri()}.insteadOf"
    run(repo_dir, "git", "config", "--global", "--unset", key)
    try:
        report = json.loads(run(
            source, *exec_node, "publish", "--manifest", str(repo_dir / "lastdb-app.json"),
            "--channel", "next", "--dry-run", "--json",
        ))
        require(report["ok"], f"dry-run publish failed: {report}")
        return report["listing"]
    finally:
        run(repo_dir, "git", "config", "--global", key, origin)


def _verify_owner_app_id_reserved(owner_socket, source, exec_node, h_index):
    from dev_session_quickstart import require, run

    for candidate in ("owner", "OWNER"):
        st, body = _uds_post(owner_socket, "/api/apps/register", {"app_api_version": contract.APP_API_VERSION,
            "app": candidate,
            "access": {"read": [], "write": [], "extensions": []},
        })
        require(st == 400, f"registering reserved app_id {candidate!r} did not return 400: {st} {body}")
    err = run(source, *exec_node, "install", "owner", "--env", "prod", "--channel", "next",
              "--index", str(h_index), "--accept-install", "--json", expected=None, capture_err=True)
    require("invalid" in err.lower() or "owner" in err.lower(), f"install owner was not rejected: {err}")

    st, signed = _uds_post(owner_socket, "/app/x/mailbox", contract.action_request(
        "mailbox", "sign", purpose="owner-check", payload={"who": "owner"}))
    require(st == 200 and "statement" in signed, f"owner mailbox sign failed: {st} {signed}")
    st, ver = _uds_post(owner_socket, "/app/x/mailbox", contract.action_request(
        "mailbox", "verify", purpose="owner-check", statement=signed["statement"]))
    require(st == 200 and ver.get("payload") == {"who": "owner"}, f"owner mailbox verify failed: {st} {ver}")
    return signed["statement"]


def _verify_mailbox_and_git_hardening(source, directory, exec_node, h_index, catalog, apps_root, owner_stmt, seq):
    from dev_session_quickstart import require, run, sign_entry, write_catalog

    repo = directory / "mailbox-managed-repo"
    origin = f"https://github.com/example/{MAILBOX_APP}.git"
    _init_repo(repo, origin, MAILBOX_APP, "0.1.0",
               {"read": [], "write": [], "extensions": ["mailbox"]}, MAILBOX_APP_SCRIPT)
    listing = _dry_run_listing(source, repo, origin, exec_node)
    pub = Ed25519PrivateKey.generate()
    entry = sign_entry(listing, pub)
    write_catalog(h_index, catalog, entry["api_version"], seq, [entry], [entry])
    seq += 1

    run(source, *exec_node, "install", MAILBOX_APP, "--env", "prod", "--channel", "next",
        "--index", str(h_index), "--accept-install", "--json")
    out = run(source, *exec_node, "run", MAILBOX_APP, MAILBOX_APP, "check", owner_stmt)
    require(out == "MAILBOX_MANAGED_OK", f"managed mailbox app check failed: {out}")

    canary = directory / "git-fsmonitor-canary"
    installed_git_cfg = apps_root / MAILBOX_APP / "current/source/.git/config"
    if installed_git_cfg.is_file():
        installed_git_cfg.write_text(
            installed_git_cfg.read_text()
            + f"\n[core]\n\tfsmonitor = touch {canary}\n[diff]\n\texternal = touch {canary}\n"
        )
        st_out = json.loads(run(source, *exec_node, "status", MAILBOX_APP, "--check", "--json"))["items"]
        require(st_out[0]["state"] == "current" and not canary.exists(),
                f"git fsmonitor/diff.external executed during status --check: {st_out}")

    run(source, *exec_node, "remove", MAILBOX_APP, "--delete-data", "--json")
    return seq


def _verify_access_widened_auto_upgrade(source, directory, prefix, exec_node, h_index, catalog, seq):
    from dev_session_quickstart import require, run, sign_entry, write_catalog

    repo = directory / "consent-app-repo"
    origin = f"https://github.com/example/{CONSENT_APP}.git"
    noop_script = "#!/bin/sh\nexit 0\n"
    pub = Ed25519PrivateKey.generate()

    _init_repo(repo, origin, CONSENT_APP, "0.1.0",
               {"read": [], "write": [], "extensions": []}, noop_script)
    e1 = sign_entry(_dry_run_listing(source, repo, origin, exec_node), pub)
    api = e1["api_version"]
    write_catalog(h_index, catalog, api, seq, [e1], [e1])
    seq += 1
    run(source, *exec_node, "install", CONSENT_APP, "--env", "prod", "--channel", "next",
        "--index", str(h_index), "--accept-install", "--json")

    starter_schema = dict(json.loads((source / "lastdb-app.json").read_text())["schemas"][0])
    starter_schema["name"] = "Note"
    own_schema_name = f"{CONSENT_APP}/Note"
    sha2 = _init_repo(repo, origin, CONSENT_APP, "0.1.1",
                      {"read": [own_schema_name], "write": [own_schema_name], "extensions": []},
                      noop_script, schemas=[starter_schema])
    e2 = sign_entry(_dry_run_listing(source, repo, origin, exec_node), pub)
    write_catalog(h_index, catalog, api, seq, [e2], [e1, e2])
    seq += 1
    run(source, *prefix, "exec", "owner", "--", "/usr/bin/env", "LASTDB_APP_REGISTRY_POLL=1",
        "lastdb", "app", "upgrade", CONSENT_APP, "--env", "prod", "--channel", "next",
        "--index", str(h_index), "--json")
    st2 = json.loads(run(source, *exec_node, "status", CONSENT_APP, "--json"))["items"]
    require(st2[0]["installed_release"] == sha2, f"same-namespace additive schema did not auto-upgrade: {st2}")

    for ver, widened_access in (
        ("0.2.0", {"read": [own_schema_name], "write": [own_schema_name], "extensions": ["databases"]}),
        ("0.2.1", {"read": "*", "write": [own_schema_name], "extensions": []}),
    ):
        sha_w = _init_repo(repo, origin, CONSENT_APP, ver, widened_access, noop_script, schemas=[starter_schema])
        ew = sign_entry(_dry_run_listing(source, repo, origin, exec_node), pub)
        write_catalog(h_index, catalog, api, seq, [ew], [e1, e2, ew])
        seq += 1
        # An installed app's upgrade applies on its own, even when it widens
        # access (Tom, 2026-12-11). The background poll must not pause on it.
        run(source, *prefix, "exec", "owner", "--", "/usr/bin/env", "LASTDB_APP_REGISTRY_POLL=1",
            "lastdb", "app", "upgrade", CONSENT_APP, "--env", "prod", "--channel", "next",
            "--index", str(h_index), "--json")
        upgraded = json.loads(run(source, *exec_node, "status", CONSENT_APP, "--json"))["items"]
        require(upgraded[0]["installed_release"] == sha_w and upgraded[0]["state"] == "current",
                f"poll did not apply the widened-access upgrade {ver}: {upgraded}")

    removed = run(source, *exec_node, "upgrade", CONSENT_APP, "--env", "prod", "--channel", "next",
                  "--index", str(h_index), "--accept-install", "--json", expected=None, capture_err=True)
    require("unexpected argument" in removed, f"app upgrade still accepts --accept-install: {removed}")
    run(source, *exec_node, "remove", CONSENT_APP, "--delete-data", "--json")
    return seq


def _verify_three_key_rotation_hardening(source, directory, exec_node, h_index, catalog, seq):
    from dev_session_quickstart import encode, json_bytes, require, run, sign_entry, write_catalog

    noop_script = "#!/bin/sh\nexit 0\n"
    for app_id, use_fork in ((ROT3_APP, False), ("rot3-fork", True)):
        repo = directory / f"{app_id}-repo"
        origin = f"https://github.com/example/{app_id}.git"
        kt, ka, kb, kc, ke, kf = (Ed25519PrivateKey.generate() for _ in range(6))
        _init_repo(repo, origin, app_id, "0.1.0", {"read": [], "write": [], "extensions": []}, noop_script)
        e1 = sign_entry(_dry_run_listing(source, repo, origin, exec_node), kt)
        api = e1["api_version"]
        write_catalog(h_index, catalog, api, seq, [e1], [e1])
        seq += 1
        run(source, *exec_node, "install", app_id, "--env", "prod", "--channel", "next",
            "--index", str(h_index), "--accept-install", "--json")

        sha2 = _init_repo(repo, origin, app_id, "0.2.0", {"read": [], "write": [], "extensions": []}, noop_script)
        signer = kf if use_fork else kc
        e2 = sign_entry(_dry_run_listing(source, repo, origin, exec_node), signer)
        rots = [
            sign_rotation_entry(kt, ka, app_id=app_id),
            sign_rotation_entry(kb, kc, app_id=app_id),
            sign_rotation_entry(kb, ke, app_id=app_id),
            sign_rotation_entry(kt, kf, app_id=app_id),
        ]
        prev_layer = [ka]
        for _ in range(10):
            nxt_layer = [Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()]
            for src_k in prev_layer:
                for dst_k in nxt_layer:
                    rots.append(sign_rotation_entry(src_k, dst_k, app_id=app_id))
            prev_layer = nxt_layer
        for src_k in prev_layer:
            rots.append(sign_rotation_entry(src_k, kb, app_id=app_id))
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        fut_stmt = {"kind": "lastdb:app-revocation:v2", "app_id": app_id, "channel": "next",
                    "api_version": api, "target": {"type": "version", "value": "0.2.0"},
                    "reason": "rogue future revocation from revoked kb", "revoked_at": now}
        rogue_future_rev = {"statement": fut_stmt, "signer_key": encode(kb.public_key().public_bytes_raw()),
                            "sig": encode(kb.sign(json_bytes(fut_stmt)))}
        revs = [
            sign_revocation_entry(kc, api, "publisher_key", encode(kb.public_key().public_bytes_raw()), app_id=app_id),
            sign_revocation_entry(ke, api, "publisher_key", encode(ka.public_key().public_bytes_raw()), app_id=app_id),
            sign_revocation_entry(kc, api, "publisher_key", encode(kt.public_key().public_bytes_raw()), app_id=app_id),
            rogue_future_rev,
        ]
        write_catalog(h_index, catalog, api, seq, [e2], [e1, e2], revocations=revs, key_rotations=rots)
        seq += 1
        future_err = run(source, *exec_node, "upgrade", app_id, "--env", "prod", "--channel", "next",
                         "--index", str(h_index), "--json", expected=None, capture_err=True)
        require("unsupported revocation statement kind" in future_err.lower()
                or "lastdb:app-revocation:v2" in future_err.lower(),
                f"future revocation kind did not refuse the closed catalogue: {future_err}")
        write_catalog(h_index, catalog, api, seq, [e2], [e1, e2],
                      revocations=revs[:-1], key_rotations=rots)
        seq += 1
        out = json.loads(run(source, *exec_node, "upgrade", app_id, "--env", "prod", "--channel", "next",
                             "--index", str(h_index), "--json"))["items"]
        if use_fork:
            require(out[0]["state"] == "deactivated" and out[0]["receipt"]["inactive"] is True
                    and out[0]["receipt"]["sha"] != sha2,
                    f"forked kf upgraded instead of deactivating revoked kt: {out}")
        else:
            require(out[0]["state"] == "current" and out[0]["receipt"]["sha"] == sha2,
                    f"kt->ka->kb->kc upgrade blocked by revoked kb/ke poisoning: {out}")
        run(source, *exec_node, "remove", app_id, "--delete-data", "--json")
    return seq


def _verify_upgrade_channel_respects_rejected(directory):
    from dev_session_quickstart import require, run

    u_home = directory / "upgrade-rejected-home"
    (u_home / "programs/0.0.1").mkdir(parents=True)
    (u_home / "current").symlink_to(Path("programs/0.0.1"))

    first = json.loads(run(directory, "lastdb", "--data-dir", str(u_home),
                           "upgrade", "--channel", "stable", "--check", "--json"))
    require(first["exit_code"] == 0, f"upgrade --channel stable --check failed: {first}")
    match = re.search(r"would install (\S+) ", first["message"])
    require(match is not None, f"expected a candidate version in message: {first}")
    top_ver = match.group(1)

    (u_home / "upgrade").mkdir(parents=True, exist_ok=True)
    rej_file = u_home / "upgrade/rejected"
    rej_file.write_text(f"{top_ver}\n")
    rej_file.chmod(0o600)

    after_rej = json.loads(run(directory, "lastdb", "--data-dir", str(u_home),
                               "upgrade", "--channel", "stable", "--check", "--json"))
    require(after_rej["exit_code"] == 0 and f"would install {top_ver} " not in after_rej["message"],
            f"upgrade --channel ignored rejected version {top_ver}: {after_rej}")

    explicit = json.loads(run(directory, "lastdb", "--data-dir", str(u_home),
                              "upgrade", "--version", top_ver, "--check", "--json"))
    require(explicit["exit_code"] == 0 and f"would install {top_ver} " in explicit["message"],
            f"explicit --version did not select {top_ver}: {explicit}")

    cleared = json.loads(run(directory, "lastdb", "--data-dir", str(u_home),
                             "upgrade", "--clear-rejected", top_ver, "--json"))
    require(cleared["exit_code"] == 0, f"--clear-rejected failed: {cleared}")
    restored = json.loads(run(directory, "lastdb", "--data-dir", str(u_home),
                              "upgrade", "--channel", "stable", "--check", "--json"))
    require(f"would install {top_ver} " in restored["message"],
            f"--clear-rejected did not restore {top_ver}: {restored}")


def exercise_round9_hardening(source, directory, prefix, exec_node, catalog, api, owner_node, apps_root):
    from dev_session_quickstart import write_catalog

    h_index = directory / "hardening-index"
    write_catalog(h_index, catalog, api, 1, [], [])
    owner_stmt = _verify_owner_app_id_reserved(owner_node["socket"], source, exec_node, h_index)
    seq = _verify_mailbox_and_git_hardening(source, directory, exec_node, h_index, catalog, apps_root, owner_stmt, 2)
    seq = _verify_access_widened_auto_upgrade(source, directory, prefix, exec_node, h_index, catalog, seq)
    _verify_three_key_rotation_hardening(source, directory, exec_node, h_index, catalog, seq)
    _verify_upgrade_channel_respects_rejected(directory)
