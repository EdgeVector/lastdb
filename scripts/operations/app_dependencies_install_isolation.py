"""Prove that a signed list skips a member it cannot read instead of refusing the whole list.

Called from `app_dependencies_install.py` inside CI's `log-sync-proofs` workflow
against a CI-built `lastdb` binary with the ephemeral catalog key pinned:

1. A clean list installs and runs `iso-valid:1.0.0`.
2. A release whose signed statement carries a member this build does not know is read: the
   signature covers the exact statement bytes, and the unknown member is ignored.
3. A row with an unknown unsigned member is read the same way.
4. A release whose signature does not verify is skipped: the list still lists and installs
   `iso-valid`, and the forged app is not installable.
5. Installed-app dependency constraints still allow upgrading a dependency to a verified
   historical release.
"""
import base64
import json

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from dev_session_quickstart import ListedRow, require, sign_labeled, write_catalog


def _write(index_dir, op, seq, apps, releases):
    write_catalog(index_dir, op.catalog, op.version["app_api_version"], seq, apps, releases)


def _listed_apps(op, index_dir):
    listed = json.loads(
        op.app("list", "--env", "prod", "--channel", "next", "--index", str(index_dir), "--json").stdout
    )
    return sorted(entry["app_id"] for entry in listed["apps"])


def _with_forged_sig(entry, other_key):
    payload = base64.b64decode(entry["statement"])
    forged = ListedRow(dict(entry), entry.statement)
    forged["publisher_sig"] = sign_labeled(other_key, entry.statement["kind"], payload)
    return forged


def catalog_entry_isolation(op):
    valid_app, future_app, forged_app = "iso-valid", "iso-future", "iso-forged"
    other_key = Ed25519PrivateKey.generate()

    valid_10 = op.release(valid_app, "1.0.0")

    # 1. Clean list: the valid app installs and runs.
    op.seq += 1
    _write(op.index, op, op.seq, apps=[valid_10], releases=[valid_10])
    require(_listed_apps(op, op.index) == [valid_app], "the clean list did not list exactly iso-valid")
    op.install(valid_app, "--accept-install")
    op.run_app(valid_app, "1.0.0")

    # 2. A signed statement with an unknown member is read; the member is ignored.
    future_index = op.root / "unknown-statement-member-index"
    future_10 = op.release(future_app, "1.0.0", extra_statement={"publisher_proof_v2": {"alg": "ed448"}})
    _write(future_index, op, 1, apps=[valid_10, future_10], releases=[valid_10, future_10])
    require(_listed_apps(op, future_index) == [future_app, valid_app],
            "a release whose statement carries an unknown member was not read")

    # 3. An unknown unsigned member on a row is ignored too.
    badge_index = op.root / "unknown-row-member-index"
    valid_11 = op.release(valid_app, "1.1.0")
    badged = ListedRow({**valid_11, "display_badge": "verified"}, valid_11.statement)
    _write(badge_index, op, 1, apps=[badged], releases=[valid_10, badged])
    require(_listed_apps(op, badge_index) == [valid_app], "a row with an unknown member was not read")

    # 4. A release whose signature does not verify is skipped; the rest of the list stays usable.
    forged_dir = op.root / "forged-entry-index"
    valid_12 = op.release(valid_app, "1.2.0")
    forged_entry = _with_forged_sig(op.release(forged_app, "1.0.0"), other_key)
    _write(forged_dir, op, 1, apps=[valid_12, forged_entry], releases=[valid_12, forged_entry])
    require(_listed_apps(op, forged_dir) == [valid_app], "the forged release was not skipped")
    op.app("install", forged_app, "--env", "prod", "--channel", "next", "--index", str(forged_dir),
           "--accept-install", "--json", succeeds=False)

    # 5. Installed dependent constraints allow the historical 1.5.0.
    shared_dep = "iso-shared-dep"
    pin_app = "iso-pin"
    caller_app = "iso-caller"
    dep_10 = op.release(shared_dep, "1.0.0")
    dep_15 = op.release(shared_dep, "1.5.0")
    dep_20 = op.release(shared_dep, "2.0.0")
    pin_10 = op.release(pin_app, "1.0.0", dependencies={shared_dep: "<2.0.0"})
    caller_10 = op.release(caller_app, "1.0.0", dependencies={shared_dep: ">=1.5.0"})
    op.seq += 1
    _write(op.index, op, op.seq, apps=[valid_12, pin_10, dep_10], releases=[valid_12, pin_10, dep_10])
    op.install(pin_app, "--accept-install")
    op.run_app(shared_dep, "1.0.0")

    op.seq += 1
    _write(op.index, op, op.seq, apps=[valid_12, pin_10, caller_10, dep_15],
           releases=[valid_12, pin_10, caller_10, dep_10, dep_15, dep_20])
    op.install(caller_app, "--accept-install")
    op.run_app(shared_dep, "1.5.0")
    op.run_app(caller_app, "1.0.0")

    print(
        "Signed list isolation verified: a clean list installs, unknown statement and row members "
        "are ignored, a forged release is skipped while the rest of the list stays usable, and "
        "historical dependency constraints still resolve."
    )
