"""Prove forward-compatible v2 catalog entry isolation without weakening fail-closed checks.

Called from `installed_apps_delegation.check` inside CI's `Installed apps proof` job
against the real CI-built `lastdb` binary:

1. A signed v2 catalog containing valid entries alongside entries with unknown future
   proof fields, unknown nested `publisher_delegation` fields, or a future structured
   `dependencies` field shape isolates only the incompatible entries:
   - `lastdb app list --json` succeeds with only the verified apps (valid JSON);
   - `lastdb app list` (text) lists verified apps on stdout and notes skipped apps on stderr;
   - `lastdb app list <valid>` succeeds;
   - `lastdb app list <future>` fails clearly asking for `lastdb upgrade` (never silently
     falls back to an older verified historical release in `releases`).
2. A signed v2 catalog where an entry with ONLY known fields (including unsigned
   `description`) has a forged signature or malformed known `publisher_delegation`
   STILL fails closed on the entire catalog (cannot list even the valid app).
3. Legacy v1 lists with unknown-field bad signatures STILL fail closed (no v1 quarantine).
4. A validly signed v2 entry carrying a harmless unsigned unknown field (`display_badge`)
   is STILL accepted normally.
5. Structural invariants (duplicate `app_id` in `apps`, unlisted `app_id` in `releases`)
   STILL fail closed even when an entry is quarantined.
"""
import base64
from datetime import datetime, timezone
import json


def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_v2(directory, list_key, channel, api_version, seq, apps, releases, helpers, tarballs=None, revocations=None):
    doc = {
        "list_version": 2,
        "channel": channel,
        "api_version": api_version,
        "generated_at": _now_iso(),
        "environment": "prod",
        "seq": seq,
        "apps": apps,
        "releases": releases,
    }
    if tarballs is not None:
        doc["tarballs"] = tarballs
    if revocations is not None:
        doc["revocations"] = revocations
    raw = helpers["_jcs"](doc)
    envelope = {
        "payload": base64.b64encode(raw).decode(),
        "signature": helpers["_sign_bytes"](list_key, raw),
    }
    target = directory / channel / "api" / str(api_version) / "releases.signed.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(envelope, separators=(",", ":")))


def _write_v1(directory, list_key, channel, api_version, seq, apps, helpers):
    doc = {
        "list_version": 1,
        "channel": channel,
        "api_version": api_version,
        "generated_at": _now_iso(),
        "seq": seq,
        "apps": apps,
    }
    raw = helpers["_jcs"](doc)
    target = directory / channel / "api" / f"{api_version}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(raw)
    target.with_suffix(".json.sig").write_text(json.dumps(helpers["_sign_bytes"](list_key, raw)))


def _sign_root_entry(base_entry, app_id, app_version, root_key, signer_key, helpers, extra=None):
    entry = dict(base_entry)
    entry.pop("publisher_delegation", None)
    entry["app_id"] = app_id
    entry["app_version"] = app_version
    entry["publisher_key"] = root_key["pub"]
    if extra:
        entry.update(extra)
    signed_fields = helpers["SIGNED_FIELDS"]
    statement = {k: entry[k] for k in signed_fields if entry.get(k) is not None}
    entry["publisher_sig"] = helpers["_sign"](signer_key, helpers["_jcs"](statement))
    return entry


def _run_list(home, index_dir, trust_pub, channel, name, timeout, app=None, as_json=True):
    args = ["list"]
    if app is not None:
        args.append(app)
    args += ["--index", str(index_dir), "--trust-key", trust_pub, "--channel", channel]
    if as_json:
        args.append("--json")
    code, out = home.lastdb(f"iso-{name}", args, timeout=timeout)
    err = home.tail(f"iso-{name}")
    return code, out, err


def check(home, app, channel, api_version, base_entry, keys, del1, entry1, scratch, timeout, helpers):
    """Run all catalog entry isolation operational checks and return any problems."""
    problems = []
    trust_pub = keys["list"]["pub"]
    future_proof = "iso-future-proof"
    future_del = "iso-future-del"
    future_deps = "iso-future-deps"
    forged_known = "iso-forged-known"

    # 1. Mixed v2 catalog: valid delegated entry + 3 future-format entries + valid historical release.
    hist_valid = _sign_root_entry(base_entry, future_proof, "1.0.0", keys["root"], keys["root"], helpers)
    future_proof_entry = _sign_root_entry(
        base_entry, future_proof, "2.0.0", keys["root"], keys["attacker"], helpers,
        extra={"publisher_proof_v2": {"alg": "future-ed448", "sig": "AAAA"}},
    )
    future_del_entry = _sign_root_entry(
        base_entry, future_del, "2.0.0", keys["root"], keys["del1"], helpers,
        extra={"publisher_delegation": {**del1, "app_id": future_del, "expires_at": "2029-01-01T00:00:00Z"}},
    )
    future_deps_entry = _sign_root_entry(
        base_entry, future_deps, "2.0.0", keys["root"], keys["root"], helpers,
        extra={"dependencies": {app: {"range": "^1.0.0", "optional": True}}},
    )

    mixed_dir = scratch / "iso-mixed-v2"
    _write_v2(
        mixed_dir, keys["list"], channel, api_version, 1,
        [entry1, future_proof_entry, future_del_entry, future_deps_entry],
        [entry1, hist_valid, future_proof_entry, future_del_entry, future_deps_entry],
        helpers,
    )

    code, out, err = _run_list(home, mixed_dir, trust_pub, channel, "mixed-json", timeout, as_json=True)
    listed = json.loads(out) if code == 0 and out.strip() else {}
    listed_ids = [e.get("app_id") for e in listed.get("apps", [])]
    if code != 0 or listed_ids != [app]:
        problems.append(f"isolated v2 list --json failed: exit={code}, apps={listed_ids}, err={err[:300]}")

    code, out, err = _run_list(home, mixed_dir, trust_pub, channel, "mixed-text", timeout, as_json=False)
    if (
        code != 0
        or f"{app}\t" not in out
        or future_proof in out
        or "requiring a newer LastDB version" not in err
    ):
        problems.append(f"isolated v2 list text failed: exit={code}, out={out[:200]}, err={err[:300]}")

    code, out, err = _run_list(home, mixed_dir, trust_pub, channel, "mixed-valid-app", timeout, app=app, as_json=True)
    listed_app = json.loads(out) if code == 0 and out.strip() else {}
    if code != 0 or listed_app.get("app_id") != app:
        problems.append(f"isolated v2 single valid app failed: exit={code}, err={err[:300]}")

    for label, target in (("proof", future_proof), ("delegation", future_del), ("deps", future_deps)):
        code, _, err = _run_list(
            home, mixed_dir, trust_pub, channel, f"mixed-future-{label}", timeout, app=target, as_json=True
        )
        if code == 0 or "uses a newer registry format" not in err or "lastdb upgrade" not in err:
            problems.append(
                f"isolated v2 future app ({target}) did not report newer-format error: exit={code}, err={err[:300]}"
            )

    _check_forged_and_v1(home, app, channel, api_version, base_entry, keys, entry1, scratch, timeout, helpers, problems)
    _check_display_and_structural(
        home, app, channel, api_version, base_entry, keys, entry1, future_proof_entry, scratch, timeout, helpers, problems
    )
    _check_tarballs_and_revocations(
        home, app, channel, api_version, base_entry, keys, del1, entry1, scratch, timeout, helpers, problems
    )
    print(
        f"{app}: v2 catalog entry isolation (future proof/delegation/deps/semantic/tarball/revocation quarantine, "
        f"known/display forged & garbage fail-closed, v1 strictness, display_* accepted, structural invariants): "
        f"{'ok' if not problems else 'FAILED'}",
        flush=True,
    )
    return problems


def _check_forged_and_v1(home, app, channel, api_version, base_entry, keys, entry1, scratch, timeout, helpers, problems):
    trust_pub, forged_known, future_proof = keys["list"]["pub"], "iso-forged-known", "iso-future-proof"
    forged_entry = _sign_root_entry(
        base_entry, forged_known, "1.0.0", keys["root"], keys["attacker"], helpers,
        extra={"description": "known unsigned metadata must not trigger quarantine"},
    )
    forged_dir = scratch / "iso-forged-known"
    _write_v2(forged_dir, keys["list"], channel, api_version, 1, [entry1, forged_entry], [entry1, forged_entry], helpers)
    for label, target in (("all", None), ("valid", app)):
        code, _, err = _run_list(
            home, forged_dir, trust_pub, channel, f"forged-known-{label}", timeout, app=target, as_json=True
        )
        if code == 0 or "publisher signature does not verify" not in err.lower():
            problems.append(f"forged known-field entry ({label}) did not fail closed: exit={code}, err={err[:300]}")

    bad_del_entry = _sign_root_entry(
        base_entry, forged_known, "1.0.0", keys["root"], keys["root"], helpers,
        extra={"publisher_delegation": {"delegate_key": keys["del1"]["pub"]}},
    )
    bad_del_dir = scratch / "iso-bad-del-known"
    _write_v2(bad_del_dir, keys["list"], channel, api_version, 1, [entry1, bad_del_entry], [entry1, bad_del_entry], helpers)
    code, _, err = _run_list(home, bad_del_dir, trust_pub, channel, "bad-del-known", timeout, as_json=True)
    if code == 0:
        problems.append(f"malformed known publisher_delegation did not fail closed: exit={code}, err={err[:300]}")

    v1_base = {k: v for k, v in base_entry.items() if k not in ("dependencies", "publisher_delegation")}
    v1_valid = _sign_root_entry(v1_base, app, "1.0.0", keys["root"], keys["root"], helpers)
    v1_future = _sign_root_entry(
        v1_base, future_proof, "2.0.0", keys["root"], keys["attacker"], helpers,
        extra={"publisher_proof_v2": {"alg": "future-ed448", "sig": "AAAA"}},
    )
    v1_bad_dir = scratch / "iso-v1-unknown-fail"
    _write_v1(v1_bad_dir, keys["list"], channel, api_version, 1, [v1_valid, v1_future], helpers)
    code, _, err = _run_list(home, v1_bad_dir, trust_pub, channel, "v1-unknown-fail", timeout, as_json=True)
    if code == 0 or "publisher signature does not verify" not in err.lower():
        problems.append(f"v1 unknown-field bad entry did not fail closed: exit={code}, err={err[:300]}")


def _check_display_and_structural(
    home, app, channel, api_version, base_entry, keys, entry1, future_proof_entry, scratch, timeout, helpers, problems
):
    trust_pub = keys["list"]["pub"]
    forged_known = "iso-forged-known"
    badge_entry = {**entry1, "display_badge": "verified"}
    badge_dir = scratch / "iso-harmless-unknown"
    _write_v2(badge_dir, keys["list"], channel, api_version, 1, [badge_entry], [badge_entry], helpers)
    code, out, err = _run_list(home, badge_dir, trust_pub, channel, "harmless-unknown", timeout, app=app, as_json=True)
    listed_badge = json.loads(out) if code == 0 and out.strip() else {}
    if code != 0 or listed_badge.get("app_id") != app:
        problems.append(f"harmless unknown field entry was not accepted: exit={code}, err={err[:300]}")

    policy_entry = {**entry1, "min_lastdb_version": "9.0.0"}
    policy_dir = scratch / "iso-semantic-unknown"
    _write_v2(policy_dir, keys["list"], channel, api_version, 1, [policy_entry], [policy_entry], helpers)
    code, _, err = _run_list(home, policy_dir, trust_pub, channel, "semantic-unknown", timeout, app=app, as_json=True)
    if code == 0 or "uses a newer registry format" not in err:
        problems.append(f"unrecognized semantic field was not quarantined: exit={code}, err={err[:300]}")

    forged_badge = _sign_root_entry(
        base_entry, forged_known, "1.0.0", keys["root"], keys["attacker"], helpers, extra={"display_badge": "verified"}
    )
    forged_badge_dir = scratch / "iso-forged-badge"
    _write_v2(forged_badge_dir, keys["list"], channel, api_version, 1, [entry1, forged_badge], [entry1, forged_badge], helpers)
    code, _, err = _run_list(home, forged_badge_dir, trust_pub, channel, "forged-badge", timeout, as_json=True)
    if code == 0 or "publisher signature does not verify" not in err.lower():
        problems.append(f"forged display_badge entry did not fail closed: exit={code}, err={err[:300]}")

    for label, bad_extra in (
        ("garbage-deps", {"dependencies": [123, False]}),
        ("garbage-outbox", {"outbox_format_version": ""}),
        ("garbage-access", {"access": {"read": {}, "write": 123, "extensions": []}}),
    ):
        bad_entry = _sign_root_entry(
            base_entry, forged_known, "1.0.0", keys["root"], keys["root"], helpers, extra=bad_extra
        )
        g_dir = scratch / f"iso-{label}"
        _write_v2(g_dir, keys["list"], channel, api_version, 1, [entry1, bad_entry], [entry1, bad_entry], helpers)
        code, _, err = _run_list(home, g_dir, trust_pub, channel, label, timeout, as_json=True)
        if code == 0:
            problems.append(f"{label} did not fail closed: exit={code}, err={err[:300]}")

    dup_dir = scratch / "iso-dup-quarantined"
    _write_v2(
        dup_dir, keys["list"], channel, api_version, 1,
        [entry1, future_proof_entry, future_proof_entry], [entry1, future_proof_entry], helpers,
    )
    code, _, err = _run_list(home, dup_dir, trust_pub, channel, "dup-quarantined", timeout, as_json=True)
    if code == 0 or "duplicate app entry" not in err.lower():
        problems.append(f"duplicate quarantined app_id did not fail closed: exit={code}, err={err[:300]}")

    unlisted_rel_dir = scratch / "iso-unlisted-rel"
    _write_v2(unlisted_rel_dir, keys["list"], channel, api_version, 1, [entry1], [entry1, future_proof_entry], helpers)
    code, _, err = _run_list(home, unlisted_rel_dir, trust_pub, channel, "unlisted-rel", timeout, as_json=True)
    if code == 0 or "unlisted app" not in err.lower():
        problems.append(f"quarantined unlisted release did not fail closed: exit={code}, err={err[:300]}")


def _check_tarballs_and_revocations(
    home, app, channel, api_version, base_entry, keys, del1, entry1, scratch, timeout, helpers, problems
):
    trust_pub = keys["list"]["pub"]
    future_tar_app = "iso-future-tar"
    tar_entry = _sign_root_entry(base_entry, future_tar_app, "1.0.0", keys["root"], keys["root"], helpers)
    tar_sha256 = "a" * 64
    tar_stmt = {
        "kind": "lastdb:app-tarball:v1", "app_id": future_tar_app,
        "sha": tar_entry["sha"], "tarball_sha256": tar_sha256, "size": 512,
    }
    tar_future_meta = {
        f"{future_tar_app}@{tar_entry['sha']}": {
            "sha256": tar_sha256, "size": 512, "publisher_key": keys["root"]["pub"],
            "publisher_sig": helpers["_sign"](keys["del1"], helpers["_jcs"](tar_stmt)),
            "publisher_delegation": {**del1, "app_id": future_tar_app, "expires_at": "2029-01-01T00:00:00Z"},
        }
    }
    tar_iso_dir = scratch / "iso-future-tar"
    _write_v2(
        tar_iso_dir, keys["list"], channel, api_version, 1,
        [entry1, tar_entry], [entry1, tar_entry], helpers, tarballs=tar_future_meta,
    )
    code, out, err = _run_list(home, tar_iso_dir, trust_pub, channel, "future-tar-list", timeout, as_json=True)
    tar_ids = [e.get("app_id") for e in (json.loads(out).get("apps", []) if code == 0 and out.strip() else [])]
    if code != 0 or tar_ids != [app]:
        problems.append(f"future tarball field did not quarantine single app: exit={code}, apps={tar_ids}, err={err[:300]}")

    tar_forged_meta = {
        f"{future_tar_app}@{tar_entry['sha']}": {
            "sha256": tar_sha256, "size": 512, "publisher_key": keys["root"]["pub"],
            "publisher_sig": helpers["_sign"](keys["attacker"], helpers["_jcs"](tar_stmt)),
        }
    }
    tar_forged_dir = scratch / "iso-forged-tar"
    _write_v2(
        tar_forged_dir, keys["list"], channel, api_version, 1,
        [entry1, tar_entry], [entry1, tar_entry], helpers, tarballs=tar_forged_meta,
    )
    code, _, err = _run_list(home, tar_forged_dir, trust_pub, channel, "forged-tar", timeout, as_json=True)
    if code == 0:
        problems.append(f"forged known tarball signature did not fail closed: exit={code}, err={err[:300]}")

    future_rev_app = "iso-future-rev"
    rev_entry = _sign_root_entry(base_entry, future_rev_app, "1.0.0", keys["root"], keys["root"], helpers)
    future_rev_stmt = {
        "kind": "lastdb:app-revocation:v2", "app_id": future_rev_app, "channel": channel,
        "api_version": api_version, "target": {"type": "capability_scope", "value": "mail"}, "revoked_at": _now_iso(),
    }
    valid_future_rev = [{
        "statement": future_rev_stmt, "signer_key": keys["root"]["pub"],
        "sig": helpers["_sign"](keys["root"], helpers["_jcs"](future_rev_stmt)),
    }]
    rev_iso_dir = scratch / "iso-future-rev"
    _write_v2(
        rev_iso_dir, keys["list"], channel, api_version, 1,
        [entry1, rev_entry], [entry1, rev_entry], helpers, revocations=valid_future_rev,
    )
    code, out, err = _run_list(home, rev_iso_dir, trust_pub, channel, "future-rev-list", timeout, as_json=True)
    rev_ids = [e.get("app_id") for e in (json.loads(out).get("apps", []) if code == 0 and out.strip() else [])]
    if code != 0 or rev_ids != [app]:
        problems.append(f"future revocation shape did not quarantine single app: exit={code}, apps={rev_ids}, err={err[:300]}")

    forged_future_rev = [{
        "statement": future_rev_stmt, "signer_key": keys["root"]["pub"],
        "sig": helpers["_sign"](keys["attacker"], helpers["_jcs"](future_rev_stmt)),
    }]
    rev_forged_dir = scratch / "iso-forged-rev"
    _write_v2(
        rev_forged_dir, keys["list"], channel, api_version, 1,
        [entry1, rev_entry], [entry1, rev_entry], helpers, revocations=forged_future_rev,
    )
    code, _, err = _run_list(home, rev_forged_dir, trust_pub, channel, "forged-rev", timeout, as_json=True)
    if code == 0:
        problems.append(f"forged future revocation signature did not fail closed: exit={code}, err={err[:300]}")
