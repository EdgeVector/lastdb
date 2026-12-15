"""The LastDB Cloud PROD part of the move-day rehearsal (`home_move_proof.py --cloud prod`).

lastdb-infra `prod-move-rehearsal.yml` runs the move-day proof against LastDB Cloud PROD with synthetic data.
Two things differ from DEV and live here:

- `connect`: the new home connects to PROD as a fresh account (`lastdb cloud connect --env prod`). PROD takes
  writes only from a paid account, so the workflow's `--after-connect` command runs with the account id first
  (lastdb-infra gives the account a run-bound temporary subscription). The node then restarts so its uploads
  start again under the paid account.
- `erase_run`: step 8. Every node of the run stops, and the owner erases each database of the run from the
  relay with `database/reset` (entries, segments, heads and stored files), then reads back with `log/streams`
  and `blob/list` that the relay holds nothing of any of them. A DEV run sweeps instead and leaves one snapshot.

This module starts no relay and holds no format: it calls the relay's routes signed as the owner, the way
`personal_proof_trim.relay_post` signs them.
"""
import shlex
import subprocess

from personal_proof_deployed_trim import node_hex
from personal_proof_nodes import require
from personal_proof_trim import relay_post
from shared_proof_relay import enroll_publisher, signer

# A reset that the relay answers `done: false` is repeated; this many calls is the end (the node's own limit).
MAX_RESET_CALLS = 64


def connect(device, args):
    """Enroll `device` with the LastDB Cloud of `args.cloud`. On PROD, run `--after-connect` with the account
    id and restart the node. Returns what the report keeps."""
    connected = enroll_publisher(device, args.cloud)
    if args.cloud != "prod":
        return {}
    account = connected["account_id"]
    if args.after_connect:
        done = subprocess.run([*shlex.split(args.after_connect), account], capture_output=True, text=True, timeout=600)
        print(done.stdout + done.stderr, end="", flush=True)
        require(done.returncode == 0, f"--after-connect exited {done.returncode}")
    device.stop()
    device.start()
    print(f"5a. the new home connected to LastDB Cloud PROD as a fresh account {account[:12]} "
          f"(subscription {connected.get('subscription_status')!r} at connect)", flush=True)
    return {"account": account}


def nothing_held(status, answer):
    """The answer to a read of a database the relay holds nothing of: 403 `grant` with no owner of it."""
    return status == 403 and answer.get("field") == "grant" and (answer.get("grant") or {}).get("has_owner") is False


def erase(relay, owner, name, database):
    """Erase one database of `owner` from the relay and read back that nothing is left. Returns the counts."""
    node, device = node_hex(owner), signer(owner, database)
    streams = {"database_id": database, "signer": node}
    totals = {"database_id": database, "streams": 0, "calls": 0, "entries_deleted": 0, "blobs_deleted": 0,
              "released_bytes": 0}
    status, answer = relay_post(relay, device, database, node, "/relay/v5/log/streams", streams)
    if not nothing_held(status, answer):
        require(status == 200, f"log/streams of {name} {database[:12]}: {status} {answer!r}")
        heads = [{"stream": item["stream"], "seq": item["head_seq"]} for item in answer["streams"]]
        totals["streams"] = len(heads)
        while True:
            require(totals["calls"] < MAX_RESET_CALLS, f"database/reset of {name} did not finish in {MAX_RESET_CALLS} calls")
            status, done = relay_post(relay, device, database, node, "/relay/v5/database/reset",
                                      {"database_id": database, "heads": heads})
            require(status == 200, f"database/reset of {name} {database[:12]}: {status} {done!r}")
            totals["calls"] += 1
            for field in ("entries_deleted", "blobs_deleted", "released_bytes"):
                totals[field] += int(done.get(field) or 0)
            if done.get("done"):
                break
    status, answer = relay_post(relay, device, database, node, "/relay/v5/log/streams", streams)
    require(nothing_held(status, answer) or (status == 200 and not answer.get("streams")),
            f"after the reset the relay still lists streams of {name} {database[:12]}: {status} {answer!r}")
    status, answer = relay_post(relay, device, database, node, "/relay/v5/blob/list", {"database_id": database})
    require(nothing_held(status, answer) or (status == 200 and not answer.get("blobs")),
            f"after the reset the relay still lists files of {name} {database[:12]}: {status} {answer!r}")
    print(f"8. {name} {database[:12]}: database/reset erased {totals['entries_deleted']} entries and "
          f"{totals['blobs_deleted']} stored files ({totals['released_bytes']} bytes released) of {totals['streams']} "
          f"streams in {totals['calls']} calls; read back: the relay holds no stream and no file of it", flush=True)
    return totals


def erase_run(relay, made):
    """8. Stop every node of the run, then erase each database the new home made. Returns {name: counts}."""
    for device in made.get("devices", []):
        device.stop()
    if not made.get("owner"):
        return {}
    return {name: erase(relay, made["owner"], name, database) for name, database in made["new_ids"].items()}
