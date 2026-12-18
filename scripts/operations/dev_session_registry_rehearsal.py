"""Rehearse a registry publisher and a recipient in disposable LastDB Dev homes."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from dev_session_quickstart import APP, commit, encode, require, run, sign_entry, write_catalog
from dev_session_security import sign_tarball_meta

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from local_sdk import use_local_sdk  # noqa: E402

SKILL = "release-note"
DESCRIPTION = "Create a synthetic note and check its readback."
NOTE = "Hello from the registry rehearsal"
SCHEMA = f"{APP}/Note"


def dev(session, *args):
    return ["lastdb", "dev", "--session", session, *args]


def on_node(session, *args):
    return dev(session, "exec", "owner", "--", "lastdb", *args)


def prepare_release(source, version, extensions=(), *, bad_prepare=False):
    path = source / "lastdb-app.json"
    manifest = json.loads(path.read_text())
    manifest["version"] = version
    manifest["access"]["extensions"] = list(extensions)
    skill_path = f"skills/{SKILL}/SKILL.md"
    manifest.setdefault("skills", {})[SKILL] = {"path": skill_path, "description": DESCRIPTION}
    if bad_prepare:
        manifest["install"]["prepare"] = [{"argv": ["/usr/bin/false"], "timeout_ms": 5_000}]
    path.write_text(json.dumps(manifest, indent=2) + "\n")
    markdown = (
        f"---\nname: {SKILL}\ndescription: {DESCRIPTION}\n---\n\n"
        f"# Verify a note with {APP} {version}\n\n"
        f"```sh\nlastdb app run {APP} {APP} roundtrip '{NOTE}'\n```\n"
    )
    path = source / skill_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(markdown)
    sha = commit(source, f"Rehearse {version}")
    return sha, markdown


def preview_archive(source, sha, channel):
    args = ["--manifest", "lastdb-app.json", "--channel", channel]
    result = json.loads(run(source, *on_node("publisher", "app", "publish", *args, "--dry-run", "--json")))
    listing = result["listing"]
    require(result["ok"] and result["node_checked"] and listing["sha"] == sha,
            "the publisher did not preview its committed source on the dev node")
    require(any(skill["name"] == SKILL for skill in result["skills"]), "the archive omitted its skill")
    archive = subprocess.check_output(["git", "archive", "--format=tar.gz", sha], cwd=source, timeout=60)
    require(result["tarball"] == {"size": len(archive), "tarball_sha256": hashlib.sha256(archive).hexdigest()},
            "the registrar archive must match the exact bytes previewed by the publisher")
    return listing, archive


def publish(source, index, catalog, publisher, sha, channel, entries):
    listing, archive = preview_archive(source, sha, channel)
    rows, tarballs = entries
    require(all(row["app_version"] != listing["app_version"] or row["sha"] == sha for row in rows),
            "the rehearsal may only reuse a version with its original committed source")
    release = sign_entry(listing, publisher)
    rows.append(release)
    tarballs.update(sign_tarball_meta(publisher, sha, archive))
    path = index / "tarballs" / APP / f"{sha}.tar.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(archive)
    write_catalog(index, catalog, listing["api_version"], len(rows), [release], rows,
                  tarballs=tarballs, channel=channel)
    return release


def verify_credential_free_preflight(source, publisher):
    result = json.loads(run(source, *on_node("publisher", "app", "publish"),
                            "--manifest", "lastdb-app.json", "--channel", "next", "--check", "--json",
                            "--key-file", "-", expected=None, input_text=encode(publisher.private_bytes_raw())))
    checks = {check["name"]: check["status"] for check in result["checks"]}
    require(not result["ok"] and result["sent"] is False and checks.get("source_tarball") == "pass"
            and checks.get("account") == "fail", "preflight accepted a publisher without a credential")


def app_command(recipient, *args, expected=0):
    return run(recipient, *on_node("recipient", "app", *args), expected=expected)


def approve(recipient, index, sha):
    """A first install pauses for the person, then installs with --accept-install."""
    args = ["install", APP, "--channel", "stable", "--index", str(index), "--json"]
    wait = json.loads(app_command(recipient, *args, expected=None))
    changes = wait["plan"]["changes"]
    require(wait["state"] == "needs_install_consent" and len(changes) == 1
            and changes[0]["sha"] == sha, "install did not pause for consent to the intended release")
    app_command(recipient, *args, "--accept-install")


def auto_upgrade(recipient, index, sha):
    """An installed app's upgrade applies on its own, even when its install steps change."""
    rows = json.loads(app_command(recipient, "upgrade", APP, "--channel", "stable", "--index", str(index), "--json"))["items"]
    require(len(rows) == 1 and rows[0]["state"] == "current" and rows[0]["receipt"]["sha"] == sha,
            f"the upgrade did not apply automatically: {rows}")


def active_revision(recipient):
    status = json.loads(app_command(recipient, "status", APP, "--check", "--json"))["items"][0]
    require(status["state"] == "current", "the recipient's installed app is unhealthy")
    return status["installed_release"]


def discover(recipient, release, expected_markdown):
    discovered = json.loads(app_command(recipient, "skills", "list", "--json"))["items"]
    app = next((row for row in discovered if row["app_id"] == APP), None)
    require(app is not None and app["sha"] == release["sha"]
            and app["app_version"] == release["app_version"], "discovery returned a different release")
    skill = next((item["name"] for item in app["skills"] if item["description"] == DESCRIPTION), None)
    require(skill is not None, "the recipient could not select the note workflow by its description")
    loaded = json.loads(app_command(recipient, "skills", "show", app["app_id"], skill, "--json"))
    require(loaded["sha"] == release["sha"] and loaded["markdown"] == expected_markdown,
            "the discovered instructions did not come from the active archive")


def read_on_node(recipient, read):
    """One contract read through `lastdb read`, the ReadRequest on stdin. The one result."""
    request = json.dumps({"reads": [read]})
    reply = json.loads(run(recipient, *on_node("recipient", "read", "-"), input_text=request))
    return reply["results"][0]


def read_note(recipient, key):
    record = read_on_node(recipient, {"kind": "key", "schema": SCHEMA, "key": {"hash": key}})["records"][0]["record"]
    return {field: value for field, value in record.items() if value is not None}


def rehearsal(directory, catalog):
    for key in ("LASTDB_CLOUD_API_KEY", "LASTDB_PUBLISH_KEY", "LASTDB_APP_REGISTRY_URL",
                "LASTDB_REGISTRY_INDEX", "LASTDB_REGISTRY_TRUST_KEY", "LASTDB_DEV_ENVIRONMENTS_JSON",
                "LASTDB_DEV_ENVIRONMENTS_FILE", "LASTDB_ENV", "XDG_STATE_HOME",
                "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS", "GIT_DIR", "GIT_WORK_TREE"):
        os.environ.pop(key, None)
    publisher = Ed25519PrivateKey.generate()
    run(directory, "lastdb", "dev", "init", APP)
    source, recipient, index = (directory / name for name in (APP, "recipient", "catalog"))
    recipient.mkdir()
    use_local_sdk(source)
    run(source, "bun", "install")
    try:
        publisher_state = json.loads(run(source, *dev("publisher", "up", "--json")))
        recipient_state = json.loads(run(recipient, *dev("recipient", "up", "--json")))
        require(publisher_state["nodes"][0]["home"] != recipient_state["nodes"][0]["home"],
                "the publisher and recipient must have different dev homes")
        require(all(state["relay"]["kind"] == "local" for state in (publisher_state, recipient_state)),
                "registry rehearsal requires local dev relays")
        run(source, *dev("publisher", "install", "owner", "."))
        roundtrip = dev("publisher", "exec", "--as-app", APP, "owner", "--", f"./bin/{APP}", "roundtrip")
        require(run(source, *roundtrip, NOTE) == NOTE, "the publisher could not use its starter")
        require(json.loads(run(source, "lastdb", "dev", "check", "--json"))["ok"], "developer check failed")
        first_sha, first_skill = prepare_release(source, "0.1.0")
        verify_credential_free_preflight(source, publisher)
        next_catalog = ([], {})
        first_next = publish(source, index, catalog, publisher, first_sha, "next", next_catalog)
        listed = json.loads(app_command(recipient, "list", APP, "--channel", "next", "--index", str(index), "--json"))
        require(listed["sha"] == first_next["sha"], "recipient could not see the publisher's signed next release")
        stable = ([], {})
        first = publish(source, index, catalog, publisher, first_sha, "stable", stable)
        require(next_catalog[1] == stable[1], "stable promotion changed the published archive")
        approve(recipient, index, first_sha)
        require(active_revision(recipient) == first_sha, "recipient installed another revision")
        discover(recipient, first, first_skill)
        require(app_command(recipient, "run", APP, APP, "roundtrip", NOTE) == NOTE, "note roundtrip failed")
        keys = read_on_node(recipient, {"kind": "key_list", "schema": SCHEMA, })["keys"]
        require(len(keys) == 1, "the recipient did not start with its own empty database")
        key = keys[0]["hash"]
        original = {"note_id": key, "note_text": NOTE}
        require(read_note(recipient, key) == original, "the recipient read a different note")

        next_sha, next_skill = prepare_release(source, "0.1.1", ["changes"])
        second = publish(source, index, catalog, publisher, next_sha, "stable", stable)
        require(active_revision(recipient) == first_sha, "publication alone changed the installed revision")
        auto_upgrade(recipient, index, next_sha)
        require(active_revision(recipient) == next_sha, "the automatic update did not activate")
        discover(recipient, second, next_skill)

        bad_sha, _ = prepare_release(source, "0.1.2", ["changes"], bad_prepare=True)
        publish(source, index, catalog, publisher, bad_sha, "stable", stable)
        failed = json.loads(app_command(recipient, "upgrade", APP, "--channel", "stable", "--index", str(index),
                                        "--json", expected=None))["items"]
        require(len(failed) == 1 and failed[0]["state"] == "red"
                and "install step /usr/bin/false exited" in failed[0]["error"],
                "the intentionally broken release did not reach its failing install step")
        require(active_revision(recipient) == next_sha and read_note(recipient, key) == original,
                "a failed update displaced the working release or changed the note")
        app_command(recipient, "rollback", APP, "--json")
        require(active_revision(recipient) == first_sha and read_note(recipient, key) == original,
                "rollback did not restore the original release with the same note")
        discover(recipient, first, first_skill)
        app_command(recipient, "remove", APP, "--json")
        require(read_note(recipient, key) == original, "rollback or removal changed the original note")
        found = json.loads(app_command(recipient, "skills", "list", "--json"))["items"]
        require(all(app["app_id"] != APP for app in found), "the removed app is still discoverable")
    finally:
        try:
            run(recipient, *dev("recipient", "down", "--delete"))
        finally:
            run(source, *dev("publisher", "down", "--delete"))

    print("Publisher: generated app, wrote and read a note, verified local archive and refused credential-free publishing.")
    print(f"Registrar: signed the same archive and commit {first_sha} in next and stable with disposable keys.")
    print("Recipient: approved the first install, discovered and used the signed skill, and the upgrade with widened access applied automatically.")
    print("Recovery: a failed upgrade left the prior release and note intact; rollback restored its skill and removal preserved the note.")
