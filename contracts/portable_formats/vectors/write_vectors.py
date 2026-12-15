#!/usr/bin/env python3
"""Write vectors/formats.json: the sample values of the portable formats.

This is the second implementation of the pairing codes, the pairing bundle, the share link
and the recovery phrase (contracts/portable_formats). The `portable-format-vectors` program
checks the Rust crate against the file this writes, in the Contract documents job.

Run it again only when a format changes on purpose:

    python3.13 contracts/portable_formats/vectors/write_vectors.py [--wordlist <english.rs>]

The BIP-39 English word list comes from the `bip39` crate in the cargo registry (or
`--wordlist`). It needs the `cryptography` package for Ed25519.
"""

import argparse
import base64
import glob
import hashlib
import hmac
import json
import os
import re
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

OUT = Path(__file__).resolve().parent / "formats.json"


def b32(data):
    return base64.b32encode(data).decode().rstrip("=")


def tlv(params):
    out = b""
    for tag, value in params:
        out += bytes([tag, len(value)]) + value
    return out


def offer_text(secret, address, expires, fingerprint, extra=()):
    params = [(1, secret), (2, address), (3, expires.to_bytes(8, "big")), (4, fingerprint)]
    params += list(extra)
    params.sort(key=lambda p: p[0])
    return "LASTDB:PAIR1/" + b32(tlv(params))


def join_text(public_key, address, expires, extra=()):
    params = [(1, public_key), (2, address), (3, expires.to_bytes(8, "big"))]
    params += list(extra)
    params.sort(key=lambda p: p[0])
    return "LASTDB:JOIN1/" + b32(tlv(params))


def canonical(obj):
    # RFC 8785 for objects of ASCII strings and integers: sorted keys, no spaces.
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def link_text(obj, version=2):
    return f"lastdb-read-v{version}." + base64.urlsafe_b64encode(canonical(obj)).decode().rstrip("=")


def derive(key, label, context):
    """HKDF-SHA256(ikm = key, salt = empty, info = label || 0x00 || context), 32 bytes."""
    prk = hmac.new(b"\0" * 32, key, hashlib.sha256).digest()
    info = label.encode() + b"\0" + context
    return hmac.new(prk, info + b"\x01", hashlib.sha256).digest()


def node_key(seed):
    return Ed25519PrivateKey.from_private_bytes(seed).public_key().public_bytes_raw()


def wordlist(path):
    if path is None:
        home = os.environ.get("CARGO_HOME", str(Path.home() / ".cargo"))
        found = sorted(glob.glob(f"{home}/registry/src/*/bip39-2.*/src/language/english.rs"))
        if not found:
            raise SystemExit("no bip39 crate in the cargo registry; pass --wordlist")
        path = found[-1]
    words = re.findall(r'"([a-z]+)"', Path(path).read_text())
    if len(words) != 2048:
        raise SystemExit(f"{path} does not hold 2048 words")
    return words


def phrase(seed, words):
    checksum = hashlib.sha256(seed).digest()[0]
    bits = int.from_bytes(seed, "big") << 8 | checksum
    return " ".join(words[(bits >> (11 * (23 - i))) & 0x7FF] for i in range(24))


def filled(byte):
    return bytes([byte]) * 32


def pairing(document):
    secret = bytes(range(1, 33))
    address = bytes(range(0x40, 0x60))
    fingerprint = bytes.fromhex("0123456789abcdef")
    expires = 1_765_800_000_000
    public_key = bytes.fromhex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a")
    document["pairing_offer"] = [{
        "name": "offer",
        "secret": secret.hex(), "address": address.hex(), "expires_at_ms": expires,
        "fingerprint": fingerprint.hex(),
        "text": offer_text(secret, address, expires, fingerprint),
    }]
    document["join_request"] = [{
        "name": "join request",
        "public_key": public_key.hex(), "address": address.hex(), "expires_at_ms": expires,
        "text": join_text(public_key, address, expires),
    }]
    good = offer_text(secret, address, expires, fingerprint)
    body = good.split("/", 1)[1]
    document["pairing_offer_read"] = [
        {"name": "an unknown parameter is skipped", "expect": "ok",
         "text": offer_text(secret, address, expires, fingerprint, extra=[(9, b"later")])},
        {"name": "lower case reads", "expect": "ok", "text": good.lower()},
        {"name": "a newer version", "expect": "too_new", "too_new_version": 2,
         "text": "LASTDB:PAIR2/" + body},
        {"name": "version 0", "expect": "invalid", "text": "LASTDB:PAIR0/" + body},
        {"name": "a join request is not an offer", "expect": "invalid",
         "text": join_text(public_key, address, expires)},
        {"name": "a missing fingerprint", "expect": "invalid",
         "text": "LASTDB:PAIR1/" + b32(tlv([(1, secret), (2, address), (3, expires.to_bytes(8, "big"))]))},
        {"name": "tags out of order", "expect": "invalid",
         "text": "LASTDB:PAIR1/" + b32(tlv([(2, address), (1, secret), (3, expires.to_bytes(8, "big")), (4, fingerprint)]))},
        {"name": "a short secret", "expect": "invalid",
         "text": "LASTDB:PAIR1/" + b32(tlv([(1, secret[:31]), (2, address), (3, expires.to_bytes(8, "big")), (4, fingerprint)]))},
        {"name": "the old JSON code", "expect": "invalid",
         "text": json.dumps({"v": 2, "s": secret.hex(), "a": address.hex(), "exp": expires, "f": fingerprint.hex()})},
    ]
    document["join_request_read"] = [
        {"name": "an unknown parameter is skipped", "expect": "ok",
         "text": join_text(public_key, address, expires, extra=[(200, b"")])},
        {"name": "a newer version", "expect": "too_new", "too_new_version": 7,
         "text": "LASTDB:JOIN7/" + join_text(public_key, address, expires).split("/", 1)[1]},
        {"name": "a zero expiry", "expect": "invalid", "text": join_text(public_key, address, 0)},
    ]


def bundle(document):
    seed = filled(0x11)
    owner = node_key(seed)
    database = filled(0xD1)
    link = link_sample()[0]
    base = {
        "version": 1,
        "session": bytes(range(0x40, 0x60)).hex(),
        "recipient": "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a",
        "expires_at_ms": 1_765_800_000_000,
        "name": "personal",
        "fingerprint": "0123456789abcdef",
        "account": hashlib.sha256(owner).digest()[:16].hex(),
        "owner": owner.hex(),
        "seed": seed.hex(),
        "default_database": database.hex(),
        "databases": [
            {"id": database.hex(), "name": "personal", "read_key": {"source": "derived"}},
            {"id": filled(0xD2).hex(), "read_key": {
                "source": "given", "key": filled(0x77).hex(), "owner": filled(0x22).hex(),
                "link": link}, "relay": "https://relay.example"},
        ],
    }

    def variant(**changes):
        value = json.loads(json.dumps(base))
        value.update(changes)
        return json.dumps(value, sort_keys=True)

    unknown_source = json.loads(json.dumps(base))
    unknown_source["databases"][1]["read_key"] = {"source": "sealed", "box": "00"}
    unknown_member = json.loads(json.dumps(base))
    unknown_member["later"] = {"x": 1}
    unknown_member["databases"][0]["later"] = True
    document["pairing_bundle"] = [
        {"name": "bundle", "expect": "ok", "databases": 2, "json": json.dumps(base, sort_keys=True)},
        {"name": "unknown members are ignored", "expect": "ok", "databases": 2,
         "json": json.dumps(unknown_member, sort_keys=True)},
        {"name": "a newer version", "expect": "too_new", "too_new_version": 2, "json": variant(version=2)},
        {"name": "an unknown read key source", "expect": "too_new", "too_new_version": 1,
         "json": json.dumps(unknown_source, sort_keys=True)},
        {"name": "version 0", "expect": "invalid", "json": variant(version=0)},
    ]


def link_object(**changes):
    obj = {
        "relay": "https://relay.example",
        "database": filled(0xD2).hex(),
        "owner": filled(0x22).hex(),
        "stream": filled(0x33).hex(),
        "key_epoch": 0,
        "content_key": filled(0x77).hex(),
    }
    obj.update(changes)
    return obj


def link_sample():
    obj = link_object()
    return link_text(obj), obj


def share_link(document):
    text, obj = link_sample()
    loopback = link_object(relay="http://127.0.0.1:8787", key_epoch=3)
    document["share_link"] = [
        dict(name="link", text=text, **obj),
        dict(name="a loopback relay and a later key epoch", text=link_text(loopback), **loopback),
    ]
    noncanonical = "lastdb-read-v2." + base64.urlsafe_b64encode(
        json.dumps(obj, separators=(", ", ": ")).encode()).decode().rstrip("=")
    document["share_link_read"] = [
        {"name": "an unknown member is ignored", "expect": "ok",
         "text": link_text(link_object(later={"hint": "x"}))},
        {"name": "a newer version", "expect": "too_new", "too_new_version": 3,
         "text": link_text(obj, version=3)},
        {"name": "version 1", "expect": "invalid", "text": link_text(obj, version=1)},
        {"name": "bytes that are not the canonical form", "expect": "invalid", "text": noncanonical},
        {"name": "a plain http relay that is not loopback", "expect": "invalid",
         "text": link_text(link_object(relay="http://relay.example"))},
        {"name": "a zero read key", "expect": "invalid",
         "text": link_text(link_object(content_key="00" * 32))},
        {"name": "a missing key epoch", "expect": "invalid",
         "text": link_text({k: v for k, v in obj.items() if k != "key_epoch"})},
    ]


def recovery(document, words):
    out = []
    for name, seed in (("seed of 0x11", filled(0x11)), ("seed 0..31", bytes(range(32)))):
        key = node_key(seed)
        database = hashlib.sha256(b"sample database " + seed).digest()
        out.append({
            "name": name,
            "phrase": phrase(seed, words),
            "seed": seed.hex(),
            "node_key": key.hex(),
            "account_id": hashlib.sha256(key).digest()[:16].hex(),
            "database": database.hex(),
            "content_key": derive(seed, "key.read", database).hex(),
        })
    document["recovery"] = out
    document["recovery_read"] = [
        {"name": "upper case and extra spaces read", "expect": "ok", "seed": out[0]["seed"],
         "phrase": "  " + out[0]["phrase"].upper().replace(" ", "   ") + " "},
        {"name": "a wrong checksum word", "expect": "invalid",
         "phrase": " ".join(out[0]["phrase"].split()[:-1] + ["zoo" if out[0]["phrase"].split()[-1] != "zoo" else "abandon"])},
        {"name": "a 12-word phrase is another version", "expect": "invalid",
         "phrase": " ".join(["abandon"] * 11 + ["about"])},
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--wordlist")
    args = parser.parse_args()
    document = {
        "about": "Sample values of the portable formats (contracts/portable_formats). Written by "
                 "vectors/write_vectors.py; checked by the portable-format-vectors program.",
    }
    pairing(document)
    bundle(document)
    share_link(document)
    recovery(document, wordlist(args.wordlist))
    OUT.write_text(json.dumps(document, indent=2) + "\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
