"""Prove delegated CI publisher signatures and CLI publish-key guardrails offline.

Called by `installed_apps_publisher.check` after root publisher-key transition
checks pass on one active public app. Uses Node's built-in Ed25519 crypto and
local signed registry directories (no ExeMem credentials or network writes):

1. Delegated v2 catalogue entry under delegate key #1 (`seq=1`) verifies via
   `lastdb app list` and stays pinned to the root publisher key.
2. Rotating the listing to delegate key #2 under the same root key (`seq=2` on
   the same directory) advances the rollback cache and verifies with no root
   publisher key change.
3. Forged delegation (`root_sig` signed by another key) is refused.
4. Valid delegation scoped to another app id is refused.
5. Mismatched listing signature (`publisher_sig` signed by a different delegate)
   is refused.
6. Legacy v1 list carrying `publisher_delegation` is refused.
7. Managed receipt disk codec preserves `publisher_delegation` losslessly across
   `lastdb app status --json`.
8. Daemon-free `lastdb app publish` with `LASTDB_PUBLISH_KEY` / `--publish-key`
   (including `--publish-key -` via stdin) enforces token format, delegation
   signature, environment match, app scope, and conflicting-key rules locally
   with no running `lastdbd` and no home credentials.
"""
import base64
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

import installed_apps_isolation as isolation

RECEIPT = "lastdb-app-install.json"
DELEGATION_KIND = "lastdb:app-publisher-delegation:v1"
SIGNED_FIELDS = (
    "app_id",
    "channel",
    "app_version",
    "api_version",
    "lastdb_build",
    "outbox_format_version",
    "source",
    "sha",
    "audience",
    "access",
    "dependencies",
    "indexers",
    "indexer",
    "publisher_delegation",
)

NODE_CRYPTO_SCRIPT = r"""
const crypto = require('node:crypto');
const req = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
if (req.op === 'keygen') {
  const out = {};
  for (const name of req.names) {
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    const pubDer = publicKey.export({ type: 'spki', format: 'der' });
    const privDer = privateKey.export({ type: 'pkcs8', format: 'der' });
    out[name] = {
      pub: pubDer.subarray(pubDer.length - 32).toString('base64'),
      seed: privDer.subarray(privDer.length - 32).toString('base64'),
      pkcs8: privDer.toString('base64'),
    };
  }
  process.stdout.write(JSON.stringify(out));
} else if (req.op === 'sign') {
  const key = crypto.createPrivateKey({
    key: Buffer.from(req.pkcs8, 'base64'),
    format: 'der',
    type: 'pkcs8',
  });
  const sig = crypto.sign(null, Buffer.from(req.msg_b64, 'base64'), key);
  process.stdout.write(sig.toString('base64'));
}
"""


def _node_crypto(payload):
    out = subprocess.check_output(
        ["node", "-e", NODE_CRYPTO_SCRIPT],
        input=json.dumps(payload).encode(),
        timeout=30,
    )
    return out.decode()


def _keygen(*names):
    return json.loads(_node_crypto({"op": "keygen", "names": list(names)}))


def _sign(key, message_bytes):
    return _node_crypto({
        "op": "sign",
        "pkcs8": key["pkcs8"],
        "msg_b64": base64.b64encode(message_bytes).decode(),
    })


def _jcs(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def _make_delegation(root_key, signer_key, delegate_pub, scoped_app):
    statement = {
        "kind": DELEGATION_KIND,
        "publisher_key": root_key["pub"],
        "delegate_key": delegate_pub,
    }
    if scoped_app is not None:
        statement["app_id"] = scoped_app
    delegation = {
        "delegate_key": delegate_pub,
        "root_sig": _sign(signer_key, _jcs(statement)),
    }
    if scoped_app is not None:
        delegation["app_id"] = scoped_app
    return delegation


def _sign_entry(base_entry, root_pub, delegation, delegate_key):
    entry = dict(base_entry)
    entry["publisher_key"] = root_pub
    entry["publisher_delegation"] = delegation
    statement = {k: entry[k] for k in SIGNED_FIELDS if entry.get(k) is not None}
    entry["publisher_sig"] = _sign(delegate_key, _jcs(statement))
    return entry


def _sign_bytes(list_key, raw_bytes):
    digest = hashlib.sha256(raw_bytes).hexdigest()
    key_id = hashlib.sha256(base64.b64decode(list_key["pub"])).hexdigest()
    return {
        "alg": "ed25519",
        "key_id": key_id,
        "payload_sha256": digest,
        "sig": _sign(list_key, digest.encode()),
    }


def _write_v2_index(directory, list_key, channel, api_version, seq, entry):
    doc = {
        "list_version": 2,
        "channel": channel,
        "api_version": api_version,
        "generated_at": "2026-12-04T00:00:00Z",
        "environment": "prod",
        "seq": seq,
        "apps": [entry],
        "releases": [entry],
    }
    raw = _jcs(doc)
    envelope = {
        "payload": base64.b64encode(raw).decode(),
        "signature": _sign_bytes(list_key, raw),
    }
    target = directory / channel / "api" / str(api_version) / "releases.signed.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(envelope, separators=(",", ":")))


def _write_v1_index(directory, list_key, channel, api_version, seq, entry):
    doc = {
        "list_version": 1,
        "channel": channel,
        "api_version": api_version,
        "generated_at": "2026-12-04T00:00:00Z",
        "seq": seq,
        "apps": [entry],
    }
    raw = _jcs(doc)
    target = directory / channel / "api" / f"{api_version}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(raw)
    target.with_suffix(".json.sig").write_text(json.dumps(_sign_bytes(list_key, raw)))


def _list_local(home, app, index_dir, trust_pub, channel, name, timeout):
    args = [
        "list",
        app,
        "--index",
        str(index_dir),
        "--trust-key",
        trust_pub,
        "--channel",
        channel,
        "--json",
    ]
    code, out = home.lastdb(f"{app}-delegation-{name}", args, timeout=timeout)
    err = home.tail(f"{app}-delegation-{name}")
    return code, out, err


def _encode_publish_token(env_name, root_pub, delegate_key, delegation):
    # Synthetic non-secret API key formatted only to exercise offline CLI validation.
    synthetic_api_key = "em_" + ("0" * 48)
    payload = {
        "env": env_name,
        "api_key": synthetic_api_key,
        "publisher_key": root_pub,
        "delegate_secret": delegate_key["seed"],
        "root_sig": delegation["root_sig"],
    }
    if "app_id" in delegation:
        payload["app_id"] = delegation["app_id"]
    encoded = base64.urlsafe_b64encode(_jcs(payload)).decode().rstrip("=")
    return "lastdb_pub_v1_" + encoded


def _check_cli_publish_guardrails(home, keys, app, scratch):
    problems = []
    repo = scratch / "ci-repo"
    repo.mkdir(mode=0o700)
    manifest = {
        "app_id": app,
        "version": "1.0.0",
        "schemas": [],
        "access": {"read": [], "write": [], "extensions": []},
        "dependencies": {},
    }
    (repo / "lastdb-app.json").write_text(json.dumps(manifest, indent=2) + "\n")
    git_env = {
        **home.environment,
        "GIT_AUTHOR_NAME": "ci",
        "GIT_AUTHOR_EMAIL": "ci@example.invalid",
        "GIT_COMMITTER_NAME": "ci",
        "GIT_COMMITTER_EMAIL": "ci@example.invalid",
    }
    for cmd in (
        ["git", "init", "-q", "-b", "main"],
        ["git", "remote", "add", "origin", f"https://github.com/EdgeVector/{app}.git"],
        ["git", "add", "lastdb-app.json"],
        ["git", "commit", "-q", "-m", "init"],
    ):
        subprocess.run(cmd, cwd=repo, env=git_env, check=True, timeout=30)

    empty_home = scratch / "ci-empty-home"
    empty_home.mkdir(mode=0o700)
    other_app = "other-app" if app != "other-app" else "another-app"
    delegation = _make_delegation(keys["root"], keys["root"], keys["del1"]["pub"], other_app)
    token = _encode_publish_token("dev", keys["root"]["pub"], keys["del1"], delegation)
    forged_del = _make_delegation(keys["root"], keys["attacker"], keys["del1"]["pub"], app)
    forged_token = _encode_publish_token("dev", keys["root"]["pub"], keys["del1"], forged_del)

    strip_vars = (
        "LASTDB_PUBLISH_KEY",
        "EXEMEM_DEV_API_KEY",
        "LASTDB_ENV",
        "LASTDB_DEV_ENVIRONMENTS_JSON",
        "LASTDB_DEV_ENVIRONMENTS_FILE",
        "LASTDB_HOME",
        "LASTDB_SOCKET_PATH",
        "EXEMEM_ENV",
        "ENVIRONMENT",
        "EXEMEM_API_URL",
    )

    def run_pub(extra_args, extra_env, stdin_text=None):
        env = {k: v for k, v in home.environment.items() if k not in strip_vars}
        env.update(extra_env)
        proc = subprocess.run(
            [str(home.cli), "--data-dir", str(empty_home), "app", "publish",
             "--manifest", str(repo / "lastdb-app.json"), "--channel", "next", *extra_args],
            env=env,
            input=stdin_text,
            stdin=None if stdin_text is not None else subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
        )
        return proc.returncode, (proc.stderr + "\n" + proc.stdout).strip()

    synthetic_dev_registry = json.dumps({"registry_api": "https://dev-registry.invalid"})
    cases = (
        ("bad-prefix", ["--publish-key", "not-a-valid-key"], {}, None, "lastdb_pub_v1_"),
        ("forged-token", ["--publish-key", "-"], {}, forged_token + "\n", "delegation is invalid"),
        ("env-mismatch", ["--env", "prod"], {"LASTDB_PUBLISH_KEY": token}, None, "belongs to dev"),
        ("wrong-app-scope", [], {"LASTDB_PUBLISH_KEY": token, "LASTDB_DEV_ENVIRONMENTS_JSON": synthetic_dev_registry}, None, f"scoped to app '{other_app}'"),
        ("conflict-api-key", [], {"LASTDB_PUBLISH_KEY": token, "EXEMEM_DEV_API_KEY": "em_" + ("1" * 48)}, None, "cannot combine"),
    )
    for label, extra_args, extra_env, stdin_text, needle in cases:
        code, output = run_pub(extra_args, extra_env, stdin_text)
        if code == 0 or needle not in output:
            problems.append(
                f"delegated CI publish guardrail ({label}): exit {code}, expected '{needle}' in: {output[:300]}"
            )
    return problems


def check(home, app, channel, timeout):
    """Prove delegated v2 verification, rotation, refusals, receipt codec, and daemon-free CLI guardrails."""
    path = home.apps / app / "current" / RECEIPT
    original_raw = path.read_text()
    receipt = json.loads(original_raw)
    base_entry = dict(receipt["listing"])
    api_version = int(base_entry["api_version"])
    keys = _keygen("list", "root", "del1", "del2", "attacker")
    root_pub = keys["root"]["pub"]
    other_app = "other-app" if app != "other-app" else "another-app"
    scratch = Path(tempfile.mkdtemp(prefix="ldb-delegation-", dir="/tmp"))
    problems = []
    try:
        index_dir = scratch / "v2-index"

        # 1. Delegated v2 listing under delegate key #1 verifies with root publisher_key.
        del1 = _make_delegation(keys["root"], keys["root"], keys["del1"]["pub"], app)
        entry1 = _sign_entry(base_entry, root_pub, del1, keys["del1"])
        _write_v2_index(index_dir, keys["list"], channel, api_version, 1, entry1)
        code, out, err = _list_local(home, app, index_dir, keys["list"]["pub"], channel, "del1", timeout)
        listed1 = json.loads(out) if code == 0 and out.strip() else {}
        if code != 0 or listed1.get("publisher_key") != root_pub or listed1.get("publisher_delegation") != del1:
            problems.append(f"delegated v2 list #1 ({app}): exit {code}, err={err[:300]}")

        # 2. Rotate to delegate key #2 under same root key (`seq=2` on same dir).
        del2 = _make_delegation(keys["root"], keys["root"], keys["del2"]["pub"], app)
        entry2 = _sign_entry(base_entry, root_pub, del2, keys["del2"])
        _write_v2_index(index_dir, keys["list"], channel, api_version, 2, entry2)
        code, out, err = _list_local(home, app, index_dir, keys["list"]["pub"], channel, "del2", timeout)
        listed2 = json.loads(out) if code == 0 and out.strip() else {}
        if code != 0 or listed2.get("publisher_key") != root_pub or listed2.get("publisher_delegation") != del2:
            problems.append(f"delegated v2 rotation #2 ({app}): exit {code}, err={err[:300]}")

        # 3. Forged delegation (root_sig signed by attacker instead of root) must be refused.
        forged = _make_delegation(keys["root"], keys["attacker"], keys["del1"]["pub"], app)
        forged_entry = _sign_entry(base_entry, root_pub, forged, keys["del1"])
        forged_dir = scratch / "forged-index"
        _write_v2_index(forged_dir, keys["list"], channel, api_version, 1, forged_entry)
        code, _, err = _list_local(home, app, forged_dir, keys["list"]["pub"], channel, "forged", timeout)
        if code == 0 or "delegation" not in err.lower():
            problems.append(f"forged delegation ({app}) was not refused: exit {code}, err={err[:300]}")

        # 4. Valid delegation scoped to another app must be refused.
        wrong_scope = _make_delegation(keys["root"], keys["root"], keys["del1"]["pub"], other_app)
        wrong_entry = _sign_entry(base_entry, root_pub, wrong_scope, keys["del1"])
        wrong_dir = scratch / "wrong-scope-index"
        _write_v2_index(wrong_dir, keys["list"], channel, api_version, 1, wrong_entry)
        code, _, err = _list_local(home, app, wrong_dir, keys["list"]["pub"], channel, "wrong-scope", timeout)
        if code == 0 or "scoped to" not in err.lower():
            problems.append(f"wrong-app delegation ({app}) was not refused: exit {code}, err={err[:300]}")

        # 5. Delegation authorizes del1, but publisher_sig signed by del2 must be refused.
        mismatch_entry = _sign_entry(base_entry, root_pub, del1, keys["del2"])
        mismatch_dir = scratch / "mismatch-index"
        _write_v2_index(mismatch_dir, keys["list"], channel, api_version, 1, mismatch_entry)
        code, _, err = _list_local(home, app, mismatch_dir, keys["list"]["pub"], channel, "mismatch", timeout)
        if code == 0 or "publisher signature does not verify" not in err.lower():
            problems.append(f"mismatched delegate signature ({app}) was not refused: exit {code}, err={err[:300]}")

        # 6. Legacy v1 list carrying publisher_delegation must be refused.
        v1_dir = scratch / "v1-index"
        _write_v1_index(v1_dir, keys["list"], channel, api_version, 1, entry1)
        code, _, err = _list_local(home, app, v1_dir, keys["list"]["pub"], channel, "v1-reject", timeout)
        if code == 0 or "list version 2" not in err.lower():
            problems.append(f"v1 delegated list ({app}) was not refused: exit {code}, err={err[:300]}")

        # 7. Managed receipt codec preserves publisher_delegation losslessly.
        path.write_text(json.dumps({**receipt, "listing": {**base_entry, "publisher_delegation": del1}}, indent=2))
        code, out = home.lastdb(f"{app}-delegation-receipt", ["status", app, "--json"], timeout=timeout)
        rows = json.loads(out) if code == 0 and out.strip() else []
        roundtrip = (rows[0].get("receipt", {}).get("listing", {}).get("publisher_delegation") if rows else None)
        if code != 0 or roundtrip != del1:
            problems.append(
                f"delegated receipt round-trip ({app}): exit {code}, err={home.tail(f'{app}-delegation-receipt')[:300]}"
            )

        # 8. Daemon-free CLI publish-key guardrails (empty home, no daemon).
        problems += _check_cli_publish_guardrails(home, keys, app, scratch)

        # 9. Forward-compatible v2 catalog entry isolation & fail-closed invariants.
        helpers = {
            "SIGNED_FIELDS": SIGNED_FIELDS,
            "_jcs": _jcs,
            "_sign": _sign,
            "_sign_bytes": _sign_bytes,
        }
        problems += isolation.check(
            home, app, channel, api_version, base_entry, keys, del1, entry1, scratch, timeout, helpers
        )

        print(f"{app}: delegated CI publish keys: v2 verify #1, rotation #2, forged/wrong-app/mismatch/v1 refusals, "
              f"receipt codec, and daemon-free CLI guardrails: {'ok' if not problems else 'FAILED'}", flush=True)
        return problems
    finally:
        path.write_text(original_raw)
        shutil.rmtree(scratch, ignore_errors=True)
