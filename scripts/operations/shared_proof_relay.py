"""What the relay holds of a shared database, asked through its routes, for shared_database_proof.py.

The same questions run against the reference relay and a deployed relay (the LastDB Cloud DEV relay), whose
disk cannot be read. Each writer reads its own streams signed as itself (`log/streams`, `log/read`); the
publisher lists and downloads the stored files (`blob/list`, `blob/get`).

- `relay_bytes`: every entry each writer holds on the relay and every stored file, as bytes, so step 7 can
  check them for plain content the way it checks the reference relay's disk.
- `prove_cleaned`: step 9. The publisher snapshots each database it made and sweeps, the way the personal
  proof cleans up the DEV relay. The relay then holds exactly one snapshot, the entries after its positions
  and the files they name (`check_exact` of the personal proof), and nothing else of the run.
"""
from contextlib import contextmanager
import json
import subprocess
import time
import types

from frame_tool import as_bytes
from personal_proof_blobs import list_blobs
from personal_proof_deployed_trim import node_hex
from personal_proof_sweep import check_exact
from personal_proof_reconcile import get_blob, read_stream
from personal_proof_trim import relay_post
from record_runs import require


def signer(member, database):
    """The member as `relay_post` signs: its node key, its device id and the database the request names."""
    return types.SimpleNamespace(
        name=member.name, node=member.node, database=database,
        device_id=lambda: (member.node.home / "log-sync" / "device-id").read_text().strip())


def held_entries(relay, member, database):
    """Every entry the relay still holds of the streams `member` writes, and the segment blobs that hold them.

    The read follows the floor, so a trimmed prefix is absent. `relay_bytes` checks the bytes the relay
    still stores. `view_of` wants the one snapshot a sweep left, and `prove_cleaned` requires that
    snapshot to be the one just published.
    """
    device, node = signer(member, database), node_hex(member)
    status, answer = relay_post(relay, device, database, node, "/relay/v5/log/streams",
                                {"database_id": database, "signer": node})
    require(status == 200, f"{member.name}: log/streams of {database[:12]}: {status} {answer!r}")
    entries, segments = [], set()
    for item in answer["streams"]:
        _floor, held, _inline, named = read_stream(relay, device, database, node, item["stream"], item["head_seq"])
        entries += held
        segments |= named
    return entries, segments


def stream_head(relay, member, database):
    """The sequence number the relay holds this device's own stream of the database through. 0 for none."""
    device, node = signer(member, database), node_hex(member)
    status, answer = relay_post(relay, device, database, node, "/relay/v5/log/streams",
                                {"database_id": database, "signer": node})
    require(status == 200, f"{member.name}: log/streams of {database[:12]}: {status} {answer!r}")
    own = device.device_id()
    return next((item["head_seq"] for item in answer["streams"] if item["stream"] == own), 0)


def relay_bytes(relay, pub, writers, database):
    """(label, bytes) of every entry the writers hold on the relay and of every file it stores for the database."""
    found = []
    for member in writers:
        entries, _ = held_entries(relay, member, database)
        found += [(f"relay entry {member.name} seq {entry.get('seq')}",
                   as_bytes(entry["frame"])) for entry in entries]
    owner = signer(pub, database)
    for digest, length in sorted(list_blobs(relay, owner, node_hex(pub)).items()):
        found.append((f"relay file {digest[:12]}", get_blob(relay, owner, database, node_hex(pub), digest, length,
                                                           "a stored file")))
    require(found, f"the relay holds nothing of {database[:12]}")
    return found


def view_of(relay, pub, writers, database):
    """What the relay holds of the database, for `check_exact`: the one snapshot, its files, what entries name."""
    entries, segments = [], set()
    for member in writers:
        held, named = held_entries(relay, member, database)
        entries += held
        segments |= named
    snapshots = [entry for entry in entries if entry.get("kind") == "snapshot"]
    require(len(snapshots) == 1, f"{database[:12]}: the relay holds {len(snapshots)} snapshot entries, expected one")
    snapshot, owner, node = snapshots[0], signer(pub, database), node_hex(pub)
    manifest = json.loads(get_blob(relay, owner, database, node, snapshot["manifest_blob_id"],
                                   snapshot["manifest_bytes"], "the manifest"))["files"]
    return {"snapshot": snapshot, "manifest": manifest, "files": {file["blob_id"]: file["bytes"] for file in manifest},
            "named": {entry["file"]["blob_id"] for entry in entries if entry.get("file")} | segments,
            "entries": len(entries), "segments": segments, "blobs": list_blobs(relay, owner, node)}


def prove_cleaned(relay, pub, writers, databases, cli):
    """9. The publisher snapshots and sweeps every database of the run; the relay keeps exactly the newest snapshot."""
    cleaned = {}
    for name, database in databases.items():
        snapshot = cli(pub, "cloud", "snapshot", "--database", database, "--wait")
        reclaim = cli(pub, "cloud", "sweep", "--database", database, "--wait")
        view = view_of(relay, pub, writers if database == pub.db else (pub,), database)
        stored, sealed, _ = check_exact(f"{name} after the last sweep", view)
        taken = snapshot.get("seq")
        require(taken == view["snapshot"]["seq"],
                f"{name}: snapshot {taken} was trimmed; the relay holds {view['snapshot']['seq']}")
        cleaned[name] = {"seq": view["snapshot"]["seq"], "relay_files": len(view["blobs"]),
                         "relay_file_bytes": stored, "relay_entries": view["entries"], "files_named_by_entries": len(sealed),
                         "snapshot": snapshot, "sweep": reclaim}
        print(f"9. {name}: the last snapshot and sweep left the relay with snapshot {cleaned[name]['seq']}, "
              f"{len(view['blobs'])} files ({stored} bytes) and {view['entries']} entries after it, nothing else",
              flush=True)
    return cleaned


def require_dev_account_scope(url):
    """Only a trusted main DEV journey may exercise reversible account changes."""
    import os
    import re
    configured = json.loads(os.environ.get("LASTDB_DEV_ENVIRONMENTS_JSON", "{}"))
    origin = configured.get("environments", {}).get("dev", {}).get("cloud_api", "").rstrip("/")
    require(os.environ.get("GITHUB_ACTIONS") == "true"
            and os.environ.get("GITHUB_REF") == "refs/heads/main"
            and origin == url and re.fullmatch(r"https://[a-z0-9-]+(?:[.][a-z0-9-]+)*[.](?:execute-api[.]us-west-2[.]amazonaws[.]com|dev[.]lastdb[.]com)", origin),
            "account qualification requires the deployed DEV origin on trusted main")


def enroll_publisher(publisher, environment="dev", *, direct=False):
    """The local relay needs no cloud credentials. A deployed relay enrolls with its LastDB Cloud
    environment: DEV, or PROD for the move-day rehearsal (`home_move_proof.py --cloud prod`).
    Returns the `cloud connect --json` answer, or None on a local relay.
    Direct Sync uses the configured DEV endpoint without a relay override."""
    from urllib.parse import urlsplit
    from shared_proof_restore import cli
    if direct:
        require(environment == "dev", "direct enrollment requires DEV")
        require("LASTDB_RELAY_URL" not in publisher.node.environment,
                "direct enrollment cannot use a relay override")
    else:
        relay = publisher.node.environment["LASTDB_RELAY_URL"]
        if urlsplit(relay).hostname in ("127.0.0.1", "::1"):
            return None
    # Sync still uses the workflow-selected relay origin.
    where = ["--dev"] if environment == "dev" else ["--env", environment]
    result = cli(publisher, "cloud", "connect", *where, "--json")
    require(result.get("credentials_saved") is True, f"publisher {environment.upper()} enrollment failed")
    if direct and publisher.node.process is not None:
        wait_for_capture(publisher)
    return result


def wait_for_capture(publisher):
    """A daemon that ran without an account restarts in place, then captures its writes."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if publisher.node.call("/api/v2/status")[0]["status"]["cloud_sync"]["captures_accepted"]:
                return
        except Exception:  # noqa: BLE001 the socket is away during the restart
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{publisher.name}: writes are not captured after enrollment")

@contextmanager
def pending_owner_request(new, restored, new_ids, selected, url, report):
    """Run phrase recovery inside a reversible owner request on a fresh fixture."""
    def catalog(*args):
        return new.run(["--data-dir", str(new.node.home), "cloud", "databases", "--json", *args],
                       env={"LASTDB_RELAY_URL": url})["databases"]

    require({r["database_id"] for r in catalog()} == set(new_ids.values()), "owner directory mismatch")
    command = [str(new.cli), "--data-dir", str(new.node.home), "cloud", "databases"]
    env = {**new.cli_env(), "LASTDB_RELAY_URL": url}
    try:
        mismatch = subprocess.run([*command, "--delete", selected, "--confirm", new_ids["(default)"]],
                                  env=env, capture_output=True, timeout=30, check=False)
        require(mismatch.returncode != 0 and all(not r["delete_after_ms"] for r in catalog()),
                "mismatched deletion confirmation changed the account")
        start_ms = time.time_ns() // 1_000_000
        due = catalog("--delete", selected, "--confirm", selected)[0]["delete_after_ms"]
        day = 86_400_000
        require(start_ms - 120_000 <= due - 30 * day <= time.time_ns() // 1_000_000 + 120_000,
                "owner deadline is not 30 days from the request")
        require(catalog("--delete", selected, "--confirm", selected)[0]["delete_after_ms"] == due,
                "retry changed deletion deadline")
        pending = {r["database_id"]: r["delete_after_ms"] for r in catalog()}
        require(pending == {i: (due if i == selected else 0) for i in new_ids.values()},
                "scheduling one cloud deletion affected another database")
        visible = subprocess.run(command, env=env, capture_output=True, text=True, timeout=30, check=True)
        require(any(selected in line and "deletion scheduled" in line for line in visible.stdout.splitlines()),
                "the CLI hid a scheduled deletion")
        require(catalog("--cancel-delete", selected)[0]["delete_after_ms"] == 0, "cancellation failed")
        require(all(not row["delete_after_ms"] for row in catalog()), "pending deletion survived cancellation")
        # Keep one request open through phrase recovery. The owner can
        # still undo it after recovering to a different home.
        catalog("--delete", selected, "--confirm", selected)
        yield
        canceled = restored.run(["--data-dir", str(restored.node.home), "cloud", "databases", "--json",
                                 "--cancel-delete", selected], env={"LASTDB_RELAY_URL": url})
        require(canceled["databases"][0]["delete_after_ms"] == 0, "recovered owner could not cancel")
        require(all(not r["delete_after_ms"] for r in catalog()), "cancel not visible to the original owner")
        report["owner_recovery"] = {"window_days": 30, "personal_first": True,
                                    "only_selected_pending": True, "recovered_owner_canceled": True}
        print("Verified 30-day owner deadline, sibling isolation and cancellation after phrase restore", flush=True)
    finally:
        if "owner_recovery" not in report:
            # A lost response can follow a successful schedule. Cancel even then.
            catalog("--cancel-delete", selected)
