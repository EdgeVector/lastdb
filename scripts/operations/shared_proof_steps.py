"""Steps of shared_database_proof.py: sealed content, and a concurrent create on two publisher devices."""
import json
from pathlib import Path
import threading

from frame_tool import as_bytes, entries_in
from record_runs import held, require
import v1_records as v1


def log_entry_files(member):
    """The sealed files this node's spool holds for the shared database."""
    base = member.spool_files_dir()
    if base.is_dir():
        yield from (path for path in base.iterdir() if path.is_file())


def iter_entries(data):
    """The views of the signed entries in a relay file, a `log/read` answer or the bytes of a log segment.
    A store file yields none."""
    return entries_in(data)


def prove_sealed(members, relay_data, schema, relay_held=()):
    """Data and schema entries on disk and on the relay carry no plain content.

    `relay_data` is the reference relay's data dir, read from disk. `relay_held` is `(label, bytes)` of every
    entry and stored file, read through the relay's routes (`shared_proof_relay.relay_bytes`); a deployed
    relay, whose disk cannot be read, is checked through those alone.
    """
    # Distinctive cleartext that must never appear once payloads are sealed.
    secrets = [schema, '"note":"from-a"', '"note":"from-b"', '"note":"seed"',
               '"note":"from-pub1"', '"note":"from-pub2"', '"note":"from-pub2-replace"',
               '"note":"c1-pub1"', '"note":"c1-pub2"']
    paths = [path for member in members for path in log_entry_files(member)]
    if relay_data is not None:
        paths += [path for path in Path(relay_data).rglob("*") if path.is_file()]
    require(relay_data is not None or relay_held, "nothing the relay holds was checked for sealed content")
    held = [(str(path), path.read_bytes()) for path in paths] + list(relay_held)
    require(held, "no log or relay files to check for sealed content")
    sealed = 0
    for path, data in held:
        for secret in secrets:
            require(secret.encode() not in data,
                    f"{path} holds plaintext {secret!r}")
        for entry in iter_entries(data):
            # A relay stores a frame as text: the plain content is looked for in its bytes.
            frame = as_bytes(entry["frame"])
            for secret in secrets:
                require(secret.encode() not in frame, f"{path} holds plaintext {secret!r} in an entry")
            if entry["kind"] != "data":
                continue
            # A data frame has no plain form: its body after the flags is the sealed change.
            require(entry["sealed_bytes"] > 0, f"{path} holds a data entry with no sealed body")
            sealed += 1
    require(sealed > 0, "no sealed data entry was found")
    return {"files": len(paths), "relay_items": len(relay_held), "sealed_entries": sealed}


def prove_concurrent_create(pub, pub2, nodes, wait, schema):
    """Both publisher devices create `c1` at once. Every node ends with one c1 and one creator."""
    replies = {}

    def create(node, label):
        item = v1.create_item(schema, {"hash": "c1"}, {"id": "c1", "note": f"c1-{label}"},
                              database=pub.db)
        replies[label] = node.post("/app/write", v1.contract.write_request([item]))

    threads = [threading.Thread(target=create, args=pair) for pair in ((pub, "pub1"), (pub2, "pub2"))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    for label, (status, reply) in replies.items():
        require(status == 200, f"{label} concurrent create of c1: HTTP {status} {reply!r}")

    def agreed():
        rows = [node.row("c1") for node in nodes]
        if not all(rows):
            return None
        seen = {(held(row["record"]).get("note"), row.get("created_by"), row.get("updated_by"))
                for row in rows}
        return seen if len(seen) == 1 else None

    ((note, creator, updater),) = wait("every node to hold one c1 with one creator", agreed)
    require(note in ("c1-pub1", "c1-pub2"), f"c1 holds an unexpected note {note!r}")
    require((creator, updater) == (pub.key, pub.key), f"c1 authors are {(creator, updater)!r}")
    print(f"6b. both publisher devices created c1 at once; every node holds {note}, "
          f"created by the publisher key {str(creator)[:8]}", flush=True)
    return {"note": note, "created_by": creator}
