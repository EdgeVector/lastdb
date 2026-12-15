#!/usr/bin/env python3
"""A daemon exports. An embedded node imports through lastdb_ffi only.

Node A is the shipping daemon. Node B is the pairing_ffi_proof process: it
calls pairing_start, pairing_poll, pairing_commit, and Node.open_with_seed.
The seed stays in that process. B's preview fingerprint matches A's, B reads
A's personal database, B's device id is new, and a cancelled session cannot
be imported.

The QR step runs `lastdb pair qr` on A without LASTDB_PAIRING: A shows the
code (`LASTDB:PAIR1/...`, QR alphanumeric characters only), and a second FFI
process, also without LASTDB_PAIRING, scans it into a fresh phone home,
commits, and reads A's personal database through Node.open_with_seed. A code
of a newer version (`LASTDB:PAIR2/`) is refused with "update the app". The CLI reports the code taken and a second scan
of the same code finds nothing. Pairing is a plain copy of the identity with
no deadline: `pair qr` takes no `--for`, its output and the commit carry no
end time, and the paired home opens again and stays in place. This program
does not sleep.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from benchmarks.node import Node  # noqa: E402
from harness import node_key, send_unix_request  # noqa: E402
from pairing_proof import (  # noqa: E402
    Mailbox, decode_code, mailbox_get, pair_json, start_relay, stop_node,
)
from record_runs import definition, require  # noqa: E402
import v1_records as v1  # noqa: E402

NAMESPACE = "phone"
QR_ALPHANUMERIC = set("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ $%*+-./:")
SCHEMA = "phone/Item"
KEY = "note"
BODY = "from-mac"


def main():
    args = parse_args()
    root = Path(tempfile.mkdtemp(prefix="pairing-ffi-proof-"))
    mailbox = MailboxServer()
    relay, relay_url = start_relay(args.relay, root / "relay")[:2]
    owner = None
    phone = None
    scanner = None
    try:
        owner = start_owner(args, root, relay_url)
        publish_personal(owner)
        phone = Phone(args.ffi, relay_url, mailbox.origin)
        prove_import(args, owner, phone, root, mailbox.origin, relay_url)
        prove_cancel(args, owner, phone, root, mailbox.origin)
        scanner = Phone(args.ffi, relay_url, mailbox.origin, pairing_flag=False)
        prove_qr(args, owner, scanner, root, mailbox.origin, relay_url)
        print("pairing ffi proof passed", flush=True)
    finally:
        for process in (phone, scanner):
            if process is not None:
                process.close()
        if owner is not None:
            stop_node(owner)
        if relay.poll() is None:
            relay.terminate()
            try:
                relay.wait(timeout=5)
            except subprocess.TimeoutExpired:
                relay.kill()
        mailbox.close()


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--daemon", required=True)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--relay", required=True)
    parser.add_argument("--ffi", required=True)
    parser.add_argument("--revision", required=True)
    return parser.parse_args()


class MailboxServer:
    """The loopback mailbox from the device pairing proof."""

    def __init__(self):
        import threading
        from http.server import ThreadingHTTPServer
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Mailbox)
        self.httpd.objects = {}
        self.origin = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()


class Phone:
    """One long-lived FFI process. The seed never crosses this pipe."""

    def __init__(self, binary, relay_url, origin, pairing_flag=True):
        env = os.environ.copy()
        env.pop("LASTDB_PAIRING", None)
        if pairing_flag:
            env["LASTDB_PAIRING"] = "1"
        env.update(
            LASTDB_DEV_LOCAL_MAILBOX=origin,
            LASTDB_RELAY_URL=relay_url,
            LASTDB_DEV_LOCAL_RELAY="1",
            LASTDB_SUPPRESS_RECOVERY_PHRASE="1",
        )
        self.proc = subprocess.Popen(
            [binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)

    def call(self, *parts):
        self.proc.stdin.write("\t".join(parts) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        require(line, "the FFI process stopped")
        kind, _, rest = line.rstrip("\n").partition("\t")
        if kind == "err":
            raise RuntimeError(rest)
        return kind, rest

    def close(self):
        if self.proc.poll() is not None:
            return
        try:
            self.proc.stdin.write("quit\n")
            self.proc.stdin.flush()
            self.proc.wait(timeout=10)
        except Exception:
            self.proc.kill()


def start_owner(args, root, relay_url):
    out = root / "owner"
    out.mkdir()
    env = {"LASTDB_RELAY_URL": relay_url, "LASTDB_DEV_LOCAL_RELAY": "1"}
    node = Node(args.daemon, args.revision, out, environment=env)
    try:
        node.start()
    except Exception:
        stop_node(node)
        raise
    return node


def publish_personal(owner):
    personal = json.loads((owner.home / "databases" / "registry.json").read_text())["default_id"]
    owner.call("/api/apps/register", {"app_api_version": v1.contract.APP_API_VERSION, "app": NAMESPACE, "access": {
        "read": [SCHEMA], "write": [SCHEMA], "extensions": ["databases"]}})
    schema = definition(SCHEMA, "Hash", ["id", "body"], description_prefix="Pairing phone ")
    schema.pop("source", None)
    declare(owner, personal, schema)
    v1.write_items(owner, [v1.create_item(
        SCHEMA, {"hash": KEY}, {"id": KEY, "body": BODY}, database=personal)])
    reply = owner.call(
        "/api/system/prepare-stop",
        {"upload": True, "deadline_ms": 60_000, "hold_ms": 60_000})[0]
    owner.call("/api/system/prepare-stop/cancel", method="POST")
    require(reply.get("detail") == "uploaded the spool", f"prepare-stop: {reply!r}")


def declare(owner, personal, schema):
    socket = Path(owner.socket).with_name("apps.sock")
    status, raw, *_ = send_unix_request(
        socket, "POST", "/app/x/databases",
        {"action": "declare_schema", "database": personal, "schema": schema},
        {"Content-Type": "application/json", "X-LastDB-App": NAMESPACE})
    require(status == 200, f"declare_schema: HTTP {status} {raw!r}")


def prove_import(args, owner, phone, root, origin, relay_url):
    home = fresh_home(root, "phone")
    kind, payload = phone.call("start", str(home))
    require(kind == "ok" and payload.startswith("LASTDB:JOIN1/"), "pairing_start did not return a code")
    kind, _rest = phone.call("poll", str(home), payload)
    require(kind == "waiting", "poll committed before the export")
    pair_json(args.cli, owner, origin, "export", payload)
    kind, rest = phone.call("poll", str(home), payload)
    require(kind == "ready", f"poll after export returned {kind}")
    fingerprint, name, names = rest.split("\t", 2)
    check_preview(args, owner, fingerprint, name, names)
    kind, rest = phone.call("commit", str(home), payload, fingerprint)
    require(kind == "ok", "commit failed")
    device_id, committed_fp, _names = plain_commit(rest)
    check_commit(owner, home, device_id, committed_fp, fingerprint)
    require(mailbox_get(origin, payload)[0] == 404, "commit left the mailbox object")
    require(not (home / "log-sync" / "pairing-session").exists(), "commit left the one-time key")
    kind, body = phone.call("read", str(home), relay_url, NAMESPACE, KEY)
    require(kind == "ok" and body == BODY, f"personal read returned {body!r}")
    require(not (home / "identity.key").exists(), "open wrote identity.key")


def prove_cancel(args, owner, phone, root, origin):
    home = fresh_home(root, "cancelled")
    kind, payload = phone.call("start", str(home))
    require(kind == "ok", "the cancelled session did not start")
    pair_json(args.cli, owner, origin, "export", payload)
    require(mailbox_get(origin, payload)[0] == 200, "the cancelled export was not stored")
    kind, _rest = phone.call("cancel", str(home))
    require(kind == "ok", "cancel failed")
    require(not (home / "log-sync" / "pairing-session").exists(), "cancel left the one-time key")
    require(not (home / "identity.key").exists(), "cancel wrote identity.key")
    require(mailbox_get(origin, payload)[0] == 404, "cancel left an importable object")
    try:
        phone.call("poll", str(home), payload)
    except RuntimeError as error:
        require("pairing code is not valid" in str(error), f"cancel poll: {error}")
        return
    raise RuntimeError("a cancelled session was still importable")


def prove_qr(args, owner, phone, root, origin, relay_url):
    env = os.environ.copy()
    env.pop("LASTDB_PAIRING", None)
    env["LASTDB_HOME"] = str(owner.home)
    env["LASTDB_DEV_LOCAL_MAILBOX"] = origin
    refused = subprocess.run(
        [args.cli, "--data-dir", str(owner.home), "pair", "qr", "--for", "2h", "--json"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env, timeout=30)
    require(refused.returncode != 0 and "--for" in refused.stderr,
            f"pair qr accepted a pairing time limit: {refused.returncode} {refused.stderr!r}")
    started = int(time.time() * 1000)
    cli = subprocess.Popen(
        [args.cli, "--data-dir", str(owner.home), "pair", "qr", "--json"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
    try:
        shown = json.loads(cli.stdout.readline() or "null")
        require(isinstance(shown, dict), f"pair qr printed no code: {cli.stderr.read() if cli.poll() is not None else ''}")
        require(set(shown) == {"qr", "address", "fingerprint", "exp_ms"},
                f"pair qr output carries more than the code: {sorted(shown)}")
        prefix, code = decode_code(shown["qr"])
        require(prefix == "LASTDB:PAIR1" and set(code) == {1, 2, 3, 4}, f"QR code shape {prefix}")
        require(all(ch in QR_ALPHANUMERIC for ch in shown["qr"]),
                "the QR code is not in the QR alphanumeric set")
        require(code[2].hex() == shown["address"] and code[4].hex() == shown["fingerprint"],
                "QR code fields")
        expires = int.from_bytes(code[3], "big")
        require(expires == shown["exp_ms"], "QR code expiry")
        require(0 < expires - started <= 5 * 60 * 1000 + 5000, "QR code lifetime")
        require(mailbox_get(origin, shown["address"])[0] == 200, "pair qr stored nothing")

        newer = "LASTDB:PAIR2/" + shown["qr"].split("/", 1)[1]
        try:
            phone.call("scan", str(fresh_home(root, "newer")), newer)
        except RuntimeError as error:
            require("update the app" in str(error), f"a newer QR code: {error}")
        else:
            raise RuntimeError("a QR code of a newer version was accepted")

        home = fresh_home(root, "scanned")
        kind, rest = phone.call("scan", str(home), shown["qr"])
        require(kind == "ok", "scan failed")
        payload, fingerprint = rest.split("\t", 1)
        require(fingerprint == shown["fingerprint"], "scan named another node")
        kind, rest = phone.call("poll", str(home), payload)
        require(kind == "ready", f"poll after scan returned {kind}")
        preview_fp, name, names = rest.split("\t", 2)
        require(preview_fp == fingerprint, "the scanned bundle is from another node")
        require(name == "personal" and "personal" in json.loads(names), f"scan preview {name} {names}")
        kind, rest = phone.call("commit", str(home), payload, fingerprint)
        require(kind == "ok", "commit after scan failed")
        device_id, committed_fp, _names = plain_commit(rest)
        check_commit(owner, home, device_id, committed_fp, fingerprint)

        done = json.loads(cli.stdout.readline() or "null")
        require(done == {"paired": True}, f"pair qr did not see the phone: {done!r}")
        require(cli.wait(timeout=30) == 0, "pair qr exited with an error")
    finally:
        if cli.poll() is None:
            cli.kill()
    require(mailbox_get(origin, shown["address"])[0] == 404, "the QR object is still stored")

    for attempt in ("first", "second"):
        kind, body = phone.call("read", str(home), relay_url, NAMESPACE, KEY)
        require(kind == "ok" and body == BODY, f"{attempt} paired read returned {body!r}")
        require(not (home / "identity.key").exists(), "open_with_seed wrote identity.key")
        require((home / "log-sync" / "device-id").read_text().strip() == device_id,
                f"the paired home changed after the {attempt} open")

    again = fresh_home(root, "rescanned")
    kind, rest = phone.call("scan", str(again), shown["qr"])
    require(kind == "ok", "a second scan of an unexpired code failed to parse")
    kind, _rest = phone.call("poll", str(again), rest.split("\t", 1)[0])
    require(kind == "waiting", "a used QR code opened a second time")
    phone.call("cancel", str(again))
    require(home.is_dir(), "the paired home was deleted")


def plain_commit(rest):
    """A commit reply is the device id, the fingerprint and the names: no end time."""
    fields = rest.split("\t")
    require(len(fields) == 3, f"commit reply carries more than a plain copy: {fields!r}")
    return fields


def fresh_home(root, name):
    home = root / name
    home.mkdir(mode=0o700)
    return home


def check_preview(args, owner, fingerprint, name, names):
    key = node_key(owner.socket)
    expect = hashlib.sha256(bytes.fromhex(key)).hexdigest()[:16]
    require(fingerprint == expect, f"preview fingerprint {fingerprint} != {expect}")
    require(name == "personal", f"preview name {name}")
    require("personal" in json.loads(names), f"preview databases {names}")
    require("seed" not in names, "preview included a seed field")


def check_commit(owner, home, device_id, committed_fp, fingerprint):
    # The bundle carries database rows, not the owner's registry file: the phone writes its
    # own registry from them, with the same databases.
    theirs = json.loads((owner.home / "databases" / "registry.json").read_text())
    ours = json.loads((home / "databases" / "registry.json").read_text())
    require(ours["default_id"] == theirs["default_id"]
            and {row["id"] for row in ours["databases"]} == {row["id"] for row in theirs["databases"]},
            "the paired registry does not hold the owner's databases")
    source = (owner.home / "log-sync" / "device-id").read_text().strip()
    require(len(device_id) == 64 and device_id != source, "commit reused A's device id")
    require(committed_fp == fingerprint, "commit fingerprint changed")
    require(not (home / "identity.key").exists(), "commit wrote identity.key")
    installed = (home / "log-sync" / "device-id").read_text().strip()
    require(installed == device_id, "the home device id is not the committed id")


if __name__ == "__main__":
    main()
