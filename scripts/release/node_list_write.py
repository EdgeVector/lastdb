"""Sign and upload one list, then read it back and verify it. Used by node_list.py."""

from __future__ import annotations

import base64
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.parse

from node_list_read import (legacy_node_index, node_index, object_url, read_pair, read_verified,
                            signed_message, verify_pair)
from node_list_rules import (APP_API_KEY, NODE_LIST_KIND, REFRESH_BEFORE, VALID_FOR, ListError, canonical,
                             check_list, fmt, now_utc, parse_time)

SPKI_ED25519_PREFIX = bytes.fromhex("302a300506032b6570032100")


def aws(*args):
    try:
        done = subprocess.run(["aws", *args], check=True, capture_output=True, text=True, timeout=120)
    except subprocess.CalledProcessError as error:
        raise ListError(f"aws {args[0]} {args[1]} failed: {error.stderr.strip()[:500]}") from error
    return done.stdout.strip()


def kms_public_key(key_id, region):
    der = base64.b64decode(aws("kms", "get-public-key", "--key-id", key_id, "--region", region,
                               "--query", "PublicKey", "--output", "text"))
    if len(der) != 44 or not der.startswith(SPKI_ED25519_PREFIX):
        raise ListError("The KMS key is not an Ed25519 key")
    return der[12:]


def kms_sign(key_id, region, signed):
    with tempfile.TemporaryDirectory() as folder:
        message = Path(folder) / "message"
        message.write_bytes(signed)
        return aws("kms", "sign", "--key-id", key_id, "--region", region,
                   "--message", f"fileb://{message}", "--message-type", "RAW",
                   "--signing-algorithm", "ED25519_SHA_512", "--query", "Signature", "--output", "text")


def put_object(bucket, region, key, data):
    with tempfile.TemporaryDirectory() as folder:
        body = Path(folder) / "body"
        body.write_bytes(data)
        aws("s3api", "put-object", "--bucket", bucket, "--region", region, "--key", key,
            "--body", str(body), "--content-type", "application/json", "--cache-control", "max-age=60")


def list_bucket():
    """The registry bucket behind node_index, from the release environment's NODE_LIST_BUCKET.

    node_index is a LastDB public host, not the bucket host, so it no longer names the bucket."""
    bucket = os.environ.get("NODE_LIST_BUCKET", "")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ListError("NODE_LIST_BUCKET names no S3 bucket")
    return bucket


def write_one(args, index, channel, target, doc, keys, legacy=False):
    """Sign and upload one list, then read it back from the public URL and verify it."""
    bucket = list_bucket()
    prefix = urllib.parse.urlsplit(index).path.strip("/")
    region = args.region or os.environ.get("AWS_REGION")
    if not region:
        raise ListError("No AWS region: pass --region or set AWS_REGION")
    key_id = args.kms_key or f"alias/lastdb-node-release-{args.env}"
    check_list(doc, channel, target, legacy)
    raw = canonical(doc)
    public = kms_public_key(key_id, region)
    if public not in keys:
        raise ListError("The KMS signing key is not one of the pinned node_release_keys")
    envelope = {"alg": "ed25519", "key_id": hashlib.sha256(public).hexdigest(),
                "payload_sha256": hashlib.sha256(raw).hexdigest(),
                "sig": kms_sign(key_id, region, signed_message(raw, legacy))}
    sig_raw = canonical(envelope)
    verify_pair(raw, sig_raw, keys, channel, target, legacy)  # refuse to upload what would not verify
    put_object(bucket, region, object_url(prefix, channel, target, "nodeList"), raw)
    put_object(bucket, region, object_url(prefix, channel, target, "nodeListSig"), sig_raw)
    last = None
    for _ in range(5):
        got_raw, got_sig = read_pair(index, channel, target)
        if got_raw == raw and got_sig == sig_raw:
            verify_pair(got_raw, got_sig, keys, channel, target, legacy)
            return
        last = "the downloaded bytes differ from the uploaded bytes"
        time.sleep(2)
    raise ListError(f"{channel}/{target}: read-back failed: {last}")


def write_list(args, channel, target, doc, keys):
    """Write the list to its tree, then the same releases and seq to the legacy tree that released
    LastDB builds read. Retire the legacy write after move day."""
    write_one(args, node_index(args.env), channel, target, doc, keys)
    # A build that reads the legacy tree refuses a member it does not know, so its entries leave
    # out the app API version.
    releases = [{name: value for name, value in entry.items() if name != APP_API_KEY}
                for entry in doc["releases"]]
    legacy = {"list_version": 1, "kind": "lastdb-node", "channel": channel, "target": target,
              "generated_at": doc["generated_at"], "seq": doc["seq"], "releases": releases}
    write_one(args, legacy_node_index(args.env), channel, target, legacy, keys, legacy=True)


def next_doc(args, current, channel, target, releases):
    moment = now_utc()
    return {"kind": NODE_LIST_KIND, "channel": channel, "target": target, "generated_at": fmt(moment),
            "expires_at": fmt(moment + VALID_FOR), "environment": args.env,
            "seq": (current["seq"] if current else 0) + 1, "releases": releases}


def load_current(args, channel, target, keys):
    """The newest verified list of the two trees. The legacy tree seeds the current one the first
    time, and the seq of the next write is above both."""
    found = read_verified(node_index(args.env), channel, target, keys)
    legacy = read_verified(legacy_node_index(args.env), channel, target, keys, legacy=True)
    lists = [item[0] for item in (found, legacy) if item]
    if not lists:
        return None
    return max(lists, key=lambda doc: doc["seq"])


def needs_refresh(env, channel, target, keys):
    """True when the current tree has no list while the legacy tree has one, or its list expires
    within REFRESH_BEFORE."""
    found = read_verified(node_index(env), channel, target, keys)
    if found is None:
        return read_verified(legacy_node_index(env), channel, target, keys, legacy=True) is not None
    return parse_time(found[0]["expires_at"], "expires_at") - now_utc() < REFRESH_BEFORE


def commit(args, channel, target, current, releases, keys, what):
    doc = next_doc(args, current, channel, target, releases)
    if args.dry_run:
        print(f"[dry-run] {args.env} {channel}/{target}: {what}; would write seq {doc['seq']}")
        return
    write_list(args, channel, target, doc, keys)
    print(f"{args.env} {channel}/{target}: {what}; wrote seq {doc['seq']} and verified it")
