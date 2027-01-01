#!/usr/bin/env python3
"""Pair a fresh device with an owner through the core mailbox namespace.

Node A owns one database and holds another by a grant. Node B shows a pairing
code, A exports, and B previews then commits. B's device id is new. B reads
both databases and writes on its own stream; A syncs that write. The app API
cannot open the reserved namespace. An export over 64 KiB fails before upload.
"""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent), str(_OPS.parent / "lib")]
from lastdb_contract import CLOUD_PATHS  # noqa: E402
from benchmarks.node import Node  # noqa: E402
from harness import node_key, poll_until, send_unix_request  # noqa: E402
from record_runs import definition, held, require  # noqa: E402
import v1_records as v1  # noqa: E402

SCHEMA = "pairingproof/Note"
APP = "pairingproof"
CANARY = "pairing-canary-not-the-seed"
SIZE_ERROR = "pairing export exceeds the 64 KiB mailbox cap"
RESERVED = "core pairing mailbox cannot be opened through the app API"
CAP = 64 * 1024


class Mailbox(BaseHTTPRequestHandler):
    """The existing mailbox put contract on loopback, plus DELETE for import."""

    def do_POST(self):
        if self.path != CLOUD_PATHS["mailboxUpload"]:
            self._send(404, b"")
            return
        body = json.loads(self._read())
        if int(body["size"]) > CAP:
            self._send(413, b'{"field":"size.max"}')
            return
        key = "m/" + body["address"]
        url = f"http://127.0.0.1:{self.server.server_address[1]}/{key}"
        self._send(200, json.dumps({"url": url, "expires_in_seconds": 300, "key": key}).encode())

    def do_PUT(self):
        key = self.path.lstrip("/")
        data = self._read()
        if len(data) > CAP:
            self._send(413, b"")
            return
        if self.headers.get("If-None-Match") != "*":
            self._send(400, b"")
            return
        if key in self.server.objects:
            self._send(412, b"")
            return
        self.server.objects[key] = data
        self._send(200, b"")

    def do_GET(self):
        data = self.server.objects.get(self.path.lstrip("/"))
        if data is None:
            self._send(404, b"")
            return
        self._send(200, data)

    def do_DELETE(self):
        self.server.objects.pop(self.path.lstrip("/"), None)
        self._send(204, b"")

    def log_message(self, fmt, *args):
        return

    def _read(self):
        return self.rfile.read(int(self.headers.get("Content-Length", "0")))

    def _send(self, status, body):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if body:
            self.wfile.write(body)


def main():
    args = parse_args()
    root = Path(tempfile.mkdtemp(prefix="pairing-proof-"))
    mailbox = ThreadingHTTPServer(("127.0.0.1", 0), Mailbox)
    mailbox.objects = {}
    origin = f"http://127.0.0.1:{mailbox.server_address[1]}"
    import threading
    threading.Thread(target=mailbox.serve_forever, daemon=True).start()
    relay, relay_url, _relay_data = start_relay(args.relay, root / "relay")
    env = {"LASTDB_RELAY_URL": relay_url, "LASTDB_DEV_LOCAL_RELAY": "1"}
    # An import copies the databases from the relay, so the pair commands need it too.
    os.environ.update(env)
    nodes = []
    try:
        for name in ("publisher", "owner", "paired"):
            nodes.append(start_node(args, root, name, env))
        publisher, owner, paired = nodes
        refuse_when_off(args.cli, paired)
        prepare(args.cli, publisher, owner)
        code = pair_text(args.cli, paired, origin, "show-code")
        same = pair_text(args.cli, paired, origin, "show-code")
        require(same == code, "a second show-code rotated the one-time key")
        check_code(code)
        oversized(args, root, env, origin, code, mailbox)
        pair_json(args.cli, owner, origin, "export", code)
        require(mailbox_get(origin, code)[0] == 200, "the export did not store one object")
        prove_app_refusal(args.cli, owner, origin, code)
        preview = pair_json(args.cli, paired, origin, "import", "--preview", code)
        check_preview(owner, paired, preview)
        paired.stop()
        committed = pair_json(args.cli, paired, origin, "import", "--commit", code, "--confirm", preview["fingerprint"])
        check_commit(owner, paired, committed, preview)
        require(mailbox_get(origin, code)[0] == 404, "import left the mailbox object")
        require(not (paired.home / "log-sync" / "pairing-session").exists(), "import left the one-time key")
        paired.start()
        prove_sync(publisher, owner, paired)
        print("pairing proof passed", flush=True)
    finally:
        for node in nodes:
            stop_node(node)
        if relay.poll() is None:
            relay.terminate()
            try:
                relay.wait(timeout=5)
            except subprocess.TimeoutExpired:
                relay.kill()
        mailbox.shutdown()


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay", required=True)
    parser.add_argument("--revision", required=True)
    return parser.parse_args()


def start_relay(binary, data):
    data.mkdir(parents=True)
    log = (data / "relay.log").open("w")
    proc = subprocess.Popen(
        [binary, "--listen", "127.0.0.1:0", "--data-dir", str(data)],
        stdout=subprocess.PIPE, stderr=log, text=True)
    ready, _, _ = select.select([proc.stdout], [], [], 30)
    require(ready, "the reference relay did not bind")
    addr = proc.stdout.readline().strip()
    require(addr.startswith("127.0.0.1:"), f"unexpected relay address {addr!r}")
    return proc, f"http://{addr}", data


def start_node(args, root, name, env):
    out = root / name
    out.mkdir()
    node = Node(args.daemon, args.revision, out, environment=dict(env))
    try:
        node.start()
    except Exception:
        stop_node(node)
        raise
    node.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION, "app": APP, "access": {
        "read": [SCHEMA], "write": [SCHEMA], "extensions": ["databases", "mailbox"]}})
    return node


def cli_env(home, origin, enabled):
    env = os.environ.copy()
    env["LASTDB_HOME"] = str(home)
    if enabled:
        env["LASTDB_PAIRING"] = "1"
        env["LASTDB_DEV_LOCAL_MAILBOX"] = origin
    else:
        env.pop("LASTDB_PAIRING", None)
    return env


def run_pair(cli, home, origin, enabled, *args):
    return subprocess.run(
        [cli, "--data-dir", str(home), "pair", *args],
        capture_output=True, text=True, timeout=120, check=False,
        env=cli_env(home, origin, enabled))


def refuse_when_off(cli, node):
    result = run_pair(cli, node.home, "", False, "show-code")
    require(result.returncode != 0 and "device pairing is off" in result.stderr,
            f"pairing ran while off: {result.stderr}")


def pair_text(cli, node, origin, *args):
    result = run_pair(cli, node.home, origin, True, *args)
    require(result.returncode == 0, f"pair {' '.join(args)} failed: {result.stderr}")
    return result.stdout.strip()


def pair_json(cli, node, origin, *args):
    text = pair_text(cli, node, origin, *args, "--json")
    return json.loads(text)


def decode_code(text):
    """The prefix and parameters of a pairing code (contracts/portable_formats pairing.rs).

    The text is `<stem><version>/<base32>`; the body is `tag, length, value` triples.
    Returns the prefix (`LASTDB:JOIN1`, `LASTDB:PAIR1`) and `{tag: bytes}`.
    """
    prefix, _, body = text.strip().upper().partition("/")
    raw = base64.b32decode(body + "=" * (-len(body) % 8))
    params = {}
    while raw:
        tag, length = raw[0], raw[1]
        params[tag] = raw[2:2 + length]
        raw = raw[2 + length:]
    return prefix, params


def check_code(payload):
    prefix, params = decode_code(payload)
    require(prefix == "LASTDB:JOIN1" and set(params) == {1, 2, 3}, f"pairing code shape {prefix}")
    require(len(params[1]) == 32 and len(params[2]) == 32, "pairing code key or address")
    require(all(ch in "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567:/" for ch in payload.removeprefix("LASTDB:JOIN1/")),
            "pairing code is not in the QR alphanumeric set")
    remaining = int.from_bytes(params[3], "big") - int(time.time() * 1000)
    require(8 * 60 * 1000 < remaining <= 10 * 60 * 1000, f"pairing expiry {remaining}")


def prepare(cli, publisher, owner):
    schema = definition(SCHEMA, "Hash", ["id", "note"], description_prefix="Pairing proof ")
    schema.pop("source", None)
    publisher.db = act(publisher, action="create", name="circles")["database"]["id"]
    act(publisher, action="declare_schema", database=publisher.db, schema=schema)
    write_record(publisher, publisher.db, "shared-1", "from-publisher")
    owner.db = act(owner, action="create", name="notes")["database"]["id"]
    act(owner, action="declare_schema", database=owner.db, schema=schema)
    write_record(owner, owner.db, "owned-1", "from-owner")
    link = act(publisher, action="share_link", database=publisher.db)["link"]
    act(owner, action="accept", link=link)
    owner.key = node_key(owner.socket)
    act(publisher, action="grant", database=publisher.db, grantee=owner.key, role="read",
        until_ms=int(time.time() * 1000) + 3_600_000)
    wait_record(owner, publisher.db, "shared-1", "from-publisher")
    publish(owner)
    publisher.shared = publisher.db
    owner.owned = owner.db


def publish(node):
    """Send what the node wrote: a paired device starts from what the owner published."""
    reply = node.call("/api/system/prepare-stop", {"upload": True, "deadline_ms": 60_000, "hold_ms": 60_000})[0]
    node.call("/api/system/prepare-stop/cancel", method="POST")
    require(reply.get("detail") == "uploaded the spool", f"prepare-stop: {reply!r}")


def act(node, **body):
    socket = Path(node.socket).with_name("apps.sock")
    status, raw, *_ = send_unix_request(
        socket, "POST", "/app/x/databases", body,
        {"Content-Type": "application/json", "X-LastDB-App": APP})
    reply = json.loads(raw) if raw else {}
    require(status == 200, f"{body.get('action')}: HTTP {status} {reply!r}")
    return reply


def write_record(node, database, key, note):
    v1.write_items(node, [v1.create_item(
        SCHEMA, {"hash": key}, {"id": key, "note": note}, database=database)])


def wait_record(node, database, key, note):
    """Wait until an ordinary app read shows `note`.

    Do not touch `log-sync/wake`: that explicit wake masked a Direct Sync regression where
    paired-device writes never reached the owner on ordinary reads (Drive product gates).
    `/app/read` must ask Direct Sync to look for news.
    """

    def probe():
        try:
            rows = v1.read_items(node, [v1.point(SCHEMA, {"hash": key}, database=database)])
        except (RuntimeError, OSError):
            return None
        records = (rows[0].get("records") if rows else None) or []
        if records and held(records[0]["record"]).get("note") == note:
            return True
        return None
    poll_until(90, probe, interval=0.05, timeout_error=f"{key} did not sync")


def oversized(args, root, env, origin, code, mailbox):
    scratch = start_node(args, root, "scratch", env)
    try:
        scratch.stop()
        bloat(scratch.home)
        result = run_pair(args.cli, scratch.home, origin, True, "export", code)
        require(result.returncode != 0 and SIZE_ERROR in result.stderr, f"size error: {result.stderr}")
        require(mailbox_get(origin, code)[0] == 404, "an oversized export stored an object")
    finally:
        stop_node(scratch)


def bloat(home):
    path = home / "databases" / "registry.json"
    doc = json.loads(path.read_text())
    used = {row["id"] for row in doc["databases"]}
    for number in range(500):
        ident = secrets.token_hex(32)
        while ident in used:
            ident = secrets.token_hex(32)
        used.add(ident)
        doc["databases"].append({
            "id": ident, "name": f"pad{number:04d}",
            "read_key": {"source": "derived"},
        })
    fd = os.open(path, os.O_WRONLY | os.O_TRUNC, 0o600)
    os.write(fd, json.dumps(doc).encode())
    os.close(fd)
    os.chmod(path, 0o600)


def stop_node(node):
    if node.process is None:
        return
    try:
        node.stop()
    except Exception as error:
        print(f"stop: {error}", file=sys.stderr)


def mailbox_get(origin, code):
    """GET the mailbox object of a pairing code, or of a hex address."""
    address = decode_code(code)[1][2].hex() if code.upper().startswith("LASTDB:") else code
    try:
        with urllib.request.urlopen(f"{origin}/m/{address}", timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def prove_app_refusal(cli, node, origin, code):
    seed = (node.home / "identity.key").read_bytes().hex()
    status, body = app_open(node, pair_text(cli, node, origin, "seal-canary"))
    require(status == 403 and RESERVED in body, f"canary open: {status} {body!r}")
    require(CANARY not in body and seed not in body, "app open returned canary plaintext")
    status, stored = mailbox_get(origin, code)
    require(status == 200, "stored pairing object missing")
    status, body = app_open(node, base64.b64encode(stored).decode())
    require(status != 200 and seed not in body, "app open returned the pairing seed")


def app_open(node, object_b64):
    socket = Path(node.socket).with_name("apps.sock")
    status, raw, *_ = send_unix_request(
        socket, "POST", "/app/x/mailbox", {"action": "open", "object": object_b64},
        {"Content-Type": "application/json", "X-LastDB-App": APP})
    return status, raw.decode("utf-8", "replace")


def check_preview(owner, paired, preview):
    require(preview["name"] == "personal", "preview name")
    require(preview["node_key"] == owner.key, "preview node key")
    require(preview["fingerprint"] == hashlib.sha256(bytes.fromhex(owner.key)).hexdigest()[:16],
            "preview fingerprint")
    leaked = (owner.home / "identity.key").read_bytes().hex()
    require("seed" not in preview and leaked not in json.dumps(preview), "preview leaked the seed")
    before = (paired.home / "identity.key").read_bytes()
    require(before != (owner.home / "identity.key").read_bytes(), "paired home was not fresh")
    paired.before_id = (paired.home / "log-sync" / "device-id").read_text().strip()


def check_commit(owner, paired, committed, preview):
    require(committed["device_id"] != paired.before_id, "commit reused the old device id")
    require(committed["device_id"] != (owner.home / "log-sync" / "device-id").read_text().strip(),
            "commit reused the source device id")
    require(len(committed["device_id"]) == 64, "device id length")
    require(committed["fingerprint"] == preview["fingerprint"], "commit fingerprint")
    require((paired.home / "identity.key").read_bytes() == (owner.home / "identity.key").read_bytes(),
            "commit did not install the node seed")


def prove_sync(publisher, owner, paired):
    wait_record(paired, owner.owned, "owned-1", "from-owner")
    wait_record(paired, publisher.shared, "shared-1", "from-publisher")
    write_record(paired, owner.owned, "owned-2", "from-paired-device")
    wait_record(owner, owner.owned, "owned-2", "from-paired-device")


if __name__ == "__main__":
    main()
