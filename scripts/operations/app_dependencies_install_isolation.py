"""Prove end-to-end install/upgrade isolation of future-format v2 catalog entries.

Called from `app_dependencies_install.py` inside CI's `log-sync-proofs` workflow
against a CI-built `lastdb` binary with the ephemeral catalog key pinned:

1. Mixed v2 catalog with a valid app (`iso-valid`) alongside a future-proof app
   (`iso-future` 2.0.0 carrying `publisher_proof_v2` with an unrecognized signature,
   plus a verified historical `1.0.0` in `releases`):
   - `lastdb app list --json` succeeds and shows only `iso-valid`;
   - `lastdb app install iso-valid` succeeds and runs `iso-valid:1.0.0`;
   - `lastdb app install iso-future` fails cleanly asking for `lastdb upgrade` and
     does NOT install or silently downgrade to historical `1.0.0`.
2. A validly signed v2 entry with a harmless unsigned unknown field (`display_badge`)
   still installs and upgrades cleanly (`iso-valid:1.1.0`).
3. Background updater (`LASTDB_APP_REGISTRY_POLL=1 lastdb app upgrade --all`) when an
   installed app (`iso-future@1.0.0`) gets a newer incompatible catalog entry:
   - does NOT mark `iso-future` as `unlisted` (marks it `blocked` with upgrade message)
     and retains `iso-future:1.0.0`;
   - still upgrades unrelated `iso-valid` to `1.2.0` cleanly.
4. A signed v2 catalog where an entry with ONLY known fields (including `description`)
   has a forged signature STILL fails closed on the entire catalog: neither `list` nor
   `install iso-valid` succeeds.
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
    target = index_dir / "next/api" / str(api) / "releases.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    public = op.catalog.public_key().public_bytes_raw()
    signature = {
        "alg": "ed25519",
        "key_id": hashlib.sha256(public).hexdigest(),
        "payload_sha256": digest,
        "sig": encode(op.catalog.sign(digest.encode("ascii"))),
    }
    target.with_suffix(".json.sig").write_bytes(json_bytes(signature))
    target.with_suffix(".signed.json").write_bytes(
        json_bytes({"payload": encode(payload), "signature": signature})
    )


def _with_forged_sig(entry, other_key, extra=None):
    modified = {**entry, **(extra or {})}
    modified["publisher_sig"] = encode(other_key.sign(b"forged-or-future-payload"))
    return modified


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

    # 1. Mixed catalog: valid app installs cleanly; future app fails cleanly without downgrading to 1.0.0.
    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_10, future_20],
        releases=[valid_10, future_10, future_20],
    )
    listed = json.loads(
        op.app("list", "--env", "prod", "--channel", "next", "--index", str(op.index), "--json").stdout
    )
    require([e["app_id"] for e in listed["apps"]] == [valid_app],
            f"mixed v2 list returned unexpected apps: {listed['apps']}")
    op.install(valid_app, "--accept-install")
    op.run_app(valid_app, "1.0.0")

    before = op.snapshot()
    refusal = op.install(future_app, "--accept-install", succeeds=False)
    combined = refusal.stdout + refusal.stderr
    require("uses a newer registry format" in combined and "lastdb upgrade" in combined,
            f"future-format app install did not report upgrade guidance: {combined}")
    require(not (op.apps / future_app / "current").exists(),
            "future-format app silently downgraded to older historical release")
    op.unchanged(before, "failed future-format install changed active apps")

    # 1b. Transitive dependency whose current `apps` entry is quarantined must not silently
    #     downgrade to historical `1.0.0` when the parent's range (`>=1.0.0`) would match `2.0.0`.
    parent_app = "iso-parent"
    parent_10 = op.release(parent_app, "1.0.0", dependencies={future_app: ">=1.0.0"})
    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_10, parent_10, future_20],
        releases=[valid_10, parent_10, future_10, future_20],
    )
    before = op.snapshot()
    transitive_refusal = op.install(parent_app, "--accept-install", succeeds=False)
    transitive_combined = transitive_refusal.stdout + transitive_refusal.stderr
    require("uses a newer registry format" in transitive_combined and "lastdb upgrade" in transitive_combined,
            f"transitive quarantined dependency did not report upgrade guidance: {transitive_combined}")
    require(not (op.apps / future_app / "current").exists(),
            "transitive quarantined dependency silently downgraded to older historical release")
    op.unchanged(before, "failed transitive quarantined install changed active apps")

    # 2. Harmless unsigned unknown field on a validly signed v2 entry installs cleanly.
    valid_11 = {**op.release(valid_app, "1.1.0"), "display_badge": "verified"}
    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_11, future_20],
        releases=[valid_10, valid_11, future_10, future_20],
    )
    op.install(valid_app, "--accept-install")
    op.run_app(valid_app, "1.1.0")

    # 3. Install iso-future@1.0.0 from a compatible catalog, then upgrade catalog to future-format 2.0.0
    #    with NO verified release of iso-future left; background poll must NOT mark iso-future unlisted.
    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_11, future_10],
        releases=[valid_11, future_10],
    )
    op.install(future_app, "--accept-install")
    op.run_app(future_app, "1.0.0")

    valid_12 = op.release(valid_app, "1.2.0")
    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_12, future_20],
        releases=[valid_11, valid_12, future_20],
    )
    poll = op.app(
        "upgrade",
        "--all",
        "--accept-install",
        "--env",
        "prod",
        "--channel",
        "next",
        "--index",
        str(op.index),
        "--json",
        succeeds=False,
        extra_env={"LASTDB_APP_REGISTRY_POLL": "1"},
    )
    rows = {row["app"]: row for row in json.loads(poll.stdout)}
    require(rows.get(valid_app, {}).get("state") == "current",
            f"unrelated valid app did not upgrade during poll: {rows}")
    future_row = rows.get(future_app, {})
    require(
        future_row.get("state") == "blocked"
        and future_row.get("state") != "unlisted"
        and "uses a newer registry format" in str(future_row.get("error", "")),
        f"incompatible installed app was mishandled by poll updater: {future_row}",
    )
    op.run_app(valid_app, "1.2.0")
    op.run_app(future_app, "1.0.0")

    # 4. Known-fields-only forged entry STILL fails closed on the entire catalog (blocks even iso-valid).
    forged_dir = op.root / "forged-known-index"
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

    # 5. Installed app outside requested closure constraining a dependency `<2.0.0` allows
    #    upgrading that dependency to verified historical `1.5.0` even when `2.0.0` is quarantined.
    shared_dep = "iso-shared-dep"
    pin_app = "iso-pin"
    caller_app = "iso-caller"
    dep_10 = op.release(shared_dep, "1.0.0")
    dep_15 = op.release(shared_dep, "1.5.0")
    dep_20 = _with_forged_sig(
        op.release(shared_dep, "2.0.0"),
        other_key,
        {"publisher_proof_v2": {"alg": "future-ed448", "sig": "AAAA"}},
    )
    pin_10 = op.release(pin_app, "1.0.0", dependencies={shared_dep: "<2.0.0"})
    caller_10 = op.release(caller_app, "1.0.0", dependencies={shared_dep: ">=1.5.0"})
    op.seq += 1
    _write_v2_catalog(
        op.index, op, op.seq, apps=[valid_12, pin_10, dep_10], releases=[valid_12, pin_10, dep_10]
    )
    pin_prop = op.install(pin_app, "--accept-install", succeeds=False)
    pin_plan = json.loads(pin_prop.stdout).get("accept_dependency_plan")
    require(isinstance(pin_plan, str) and len(pin_plan) == 64, f"no plan for {pin_app}: {pin_prop.stdout}")
    op.install(pin_app, "--accept-install", "--accept-dependency-plan", pin_plan)
    op.run_app(shared_dep, "1.0.0")

    op.seq += 1
    _write_v2_catalog(
        op.index,
        op,
        op.seq,
        apps=[valid_12, pin_10, caller_10, dep_20],
        releases=[valid_12, pin_10, caller_10, dep_10, dep_15, dep_20],
    )
    caller_prop = op.install(caller_app, "--accept-install", succeeds=False)
    caller_plan = json.loads(caller_prop.stdout).get("accept_dependency_plan")
    require(
        isinstance(caller_plan, str) and len(caller_plan) == 64,
        f"installed dependent constraint did not permit historical upgrade: {caller_prop.stdout} {caller_prop.stderr}",
    )
    op.install(caller_app, "--accept-install", "--accept-dependency-plan", caller_plan)
    op.run_app(shared_dep, "1.5.0")
    op.run_app(caller_app, "1.0.0")

    print(
        "V2 catalog isolation verified end-to-end: valid app installed/upgraded alongside future-proof app, "
        "future-format app refused without downgrade or false unlisted state, harmless unknown field accepted, "
        "installed dependent constraints honored on quarantined upgrades, and known-field forged entry failed closed."
    )
