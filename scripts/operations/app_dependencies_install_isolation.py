"""Prove closed-contract catalogue decode: unknown fields refuse the whole list.

Called from `app_dependencies_install.py` inside CI's `log-sync-proofs` workflow
against a CI-built `lastdb` binary with the ephemeral catalog key pinned:

1. A clean v2 catalog installs and runs `iso-valid:1.0.0`.
2. An otherwise-valid entry carrying an unknown field (`publisher_proof_v2` or
   `display_badge`) refuses the entire catalog: neither `list` nor `install` succeeds.
3. A forged signature on a known-fields-only entry still fails closed on the entire
   catalog (neither `list` nor `install iso-valid` succeeds).
4. Installed-app dependency constraints still allow upgrading a dependency to a
   verified historical release when every catalogue entry uses only known fields.
"""
from datetime import datetime, timezone
import hashlib
import json

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from dev_session_quickstart import encode, json_bytes, require


def _write_v2_catalog(index_dir, op, seq, apps, releases):
    api = op.version["app_api_version"]
    payload = json_bytes({
        "list_version": 2,
        "channel": "next",
        "api_version": api,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "seq": seq,
        "apps": apps,
        "releases": releases,
    })
    target = index_dir / "next/api" / str(api) / "releases.signed.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(payload).hexdigest()
    public = op.catalog.public_key().public_bytes_raw()
    signature = {
        "alg": "ed25519",
        "key_id": hashlib.sha256(public).hexdigest(),
        "payload_sha256": digest,
        "sig": encode(op.catalog.sign(digest.encode("ascii"))),
    }
    target.write_bytes(json_bytes({"payload": encode(payload), "signature": signature}))


def _with_forged_sig(entry, other_key, extra=None):
    modified = {**entry, **(extra or {})}
    modified["publisher_sig"] = encode(other_key.sign(b"forged-or-future-payload"))
    return modified


def _refuse_catalog(op, index_dir, label):
    listed = op.app(
        "list", "--env", "prod", "--channel", "next", "--index", str(index_dir), "--json",
        succeeds=False,
    )
    combined = (listed.stdout + listed.stderr).lower()
    require(
        "invalid registry list" in combined or "unknown field" in combined,
        f"{label} list did not refuse unknown/closed fields: {listed.stderr}",
    )
    install = op.app(
        "install",
        "iso-valid",
        "--env",
        "prod",
        "--channel",
        "next",
        "--index",
        str(index_dir),
        "--accept-install",
        "--json",
        succeeds=False,
    )
    install_combined = (install.stdout + install.stderr).lower()
    require(
        "invalid registry list" in install_combined or "unknown field" in install_combined,
        f"{label} install did not refuse unknown/closed fields: {install.stderr}",
    )


def catalog_entry_isolation(op):
    valid_app, future_app, forged_app = "iso-valid", "iso-future", "iso-forged"
    other_key = Ed25519PrivateKey.generate()

    valid_10 = op.release(valid_app, "1.0.0")
    future_10 = op.release(future_app, "1.0.0")
    future_20_raw = op.release(future_app, "2.0.0")
    future_20 = _with_forged_sig(
        future_20_raw,
        other_key,
        {"publisher_proof_v2": {"alg": "future-ed448", "sig": "AAAA"}},
    )

    # 1. Clean catalog: valid app installs and runs.
    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_10],
        releases=[valid_10],
    )
    listed = json.loads(
        op.app("list", "--env", "prod", "--channel", "next", "--index", str(op.index), "--json").stdout
    )
    require([e["app_id"] for e in listed["apps"]] == [valid_app],
            f"clean v2 list returned unexpected apps: {listed['apps']}")
    op.install(valid_app, "--accept-install")
    op.run_app(valid_app, "1.0.0")

    # 2a. Unknown field on one entry refuses the whole catalogue.
    bad_index = op.root / "unknown-field-index"
    _write_v2_catalog(
        bad_index,
        op,
        1,
        apps=[valid_10, future_20],
        releases=[valid_10, future_10, future_20],
    )
    _refuse_catalog(op, bad_index, "publisher_proof_v2 catalog")

    # 2b. Harmless-looking unsigned unknown field also refuses the whole catalogue.
    badge_index = op.root / "display-badge-index"
    valid_11 = {**op.release(valid_app, "1.1.0"), "display_badge": "verified"}
    _write_v2_catalog(
        badge_index,
        op,
        1,
        apps=[valid_11],
        releases=[valid_10, valid_11],
    )
    _refuse_catalog(op, badge_index, "display_badge catalog")

    # 3. Known-fields-only forged entry still fails closed on the entire catalog.
    forged_dir = op.root / "forged-known-index"
    valid_12 = op.release(valid_app, "1.2.0")
    forged_entry = _with_forged_sig(
        op.release(forged_app, "1.0.0"),
        other_key,
        {"description": "known unsigned field must not bypass fail-closed"},
    )
    _write_v2_catalog(
        forged_dir,
        op,
        1,
        apps=[valid_12, forged_entry],
        releases=[valid_12, forged_entry],
    )
    forged_list = op.app(
        "list", "--env", "prod", "--channel", "next", "--index", str(forged_dir), "--json", succeeds=False
    )
    require("publisher signature does not verify" in (forged_list.stdout + forged_list.stderr).lower(),
            f"forged known-field list did not fail closed: {forged_list.stderr}")
    forged_install = op.app(
        "install",
        valid_app,
        "--env",
        "prod",
        "--channel",
        "next",
        "--index",
        str(forged_dir),
        "--accept-install",
        "--json",
        succeeds=False,
    )
    require("publisher signature does not verify" in (forged_install.stdout + forged_install.stderr).lower(),
            f"forged known-field install did not fail closed: {forged_install.stderr}")

    # 4. Installed dependent constraints allow historical 1.5.0 when every entry is closed.
    shared_dep = "iso-shared-dep"
    pin_app = "iso-pin"
    caller_app = "iso-caller"
    dep_10 = op.release(shared_dep, "1.0.0")
    dep_15 = op.release(shared_dep, "1.5.0")
    dep_20 = op.release(shared_dep, "2.0.0")
    pin_10 = op.release(pin_app, "1.0.0", dependencies={shared_dep: "<2.0.0"})
    caller_10 = op.release(caller_app, "1.0.0", dependencies={shared_dep: ">=1.5.0"})
    op.seq += 1
    _write_v2_catalog(
        op.index, op, op.seq, apps=[valid_12, pin_10, dep_10], releases=[valid_12, pin_10, dep_10]
    )
    op.install(pin_app, "--accept-install")
    op.run_app(shared_dep, "1.0.0")

    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_12, pin_10, caller_10, dep_15],
        releases=[valid_12, pin_10, caller_10, dep_10, dep_15, dep_20],
    )
    op.install(caller_app, "--accept-install")
    op.run_app(shared_dep, "1.5.0")
    op.run_app(caller_app, "1.0.0")

    print(
        "Closed catalogue isolation verified: clean install works, unknown fields refuse the "
        "whole list, forged known-field entries fail closed, and historical dependency "
        "constraints still resolve on closed catalogues."
    )
