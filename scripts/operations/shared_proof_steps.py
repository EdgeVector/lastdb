"""Steps of shared_database_proof.py: sealed content, and a concurrent create on two publisher devices."""
import json
from pathlib import Path
import threading

from record_runs import held, require
import v1_records as v1


def log_entry_files(member):
    """authored.json and received.json for this member's shared database."""
    base = member.node.home / "log-sync" / str(member.db)
    for name in ("authored.json", "received.json"):
        path = base / name
        if path.is_file():
            yield path


def iter_entries(data):
    """Yield signed-entry objects from a log file or a single relay entry file."""
    try:
        loaded = json.loads(data)
    except ValueError:
        return
    if isinstance(loaded, dict):
        loaded = [loaded] if "kind" in loaded else loaded.get("entries", [])
    if isinstance(loaded, list):
        yield from (entry for entry in loaded if isinstance(entry, dict))


def prove_sealed(members, relay_data, schema):
    """Data and schema entries on disk and on the relay carry no plain content."""
    # Distinctive cleartext that must never appear once payloads are sealed.
    secrets = [schema, '"note":"from-a"', '"note":"from-b"', '"note":"seed"',
               '"note":"from-pub1"', '"note":"from-pub2"', '"note":"from-pub2-replace"',
               '"note":"c1-pub1"', '"note":"c1-pub2"']
    paths = [path for member in members for path in log_entry_files(member)]
    if relay_data is not None:
        paths += [path for path in Path(relay_data).rglob("*") if path.is_file()]
    require(paths, "no log or relay files to check for sealed content")
    sealed = 0
    for path in paths:
        data = path.read_bytes()
        for secret in secrets:
            require(secret.encode() not in data,
                    f"{path} holds plaintext {secret!r}")
        for entry in iter_entries(data):
            if entry.get("kind") not in ("data", "schema"):
                continue
            # SignedEntry flattens the body, so namespace sits on the entry.
            require(entry.get("namespace") == "sealed",
                    f"{path} holds a {entry.get('kind')} entry that is not sealed")
            sealed += 1
    require(sealed > 0, "no sealed data or schema entry was found")
    return {"files": len(paths), "sealed_entries": sealed}


def prove_concurrent_create(pub, pub2, nodes, wait, schema):
    """Both publisher devices create `c1` at once. Every node ends with one c1 and one creator."""
    replies = {}

    def create(node, label):
        item = v1.create_item(schema, {"hash": "c1"}, {"id": "c1", "note": f"c1-{label}"},
                              database=pub.db)
        replies[label] = node.post("/v1/write", {"mutations": [item]})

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
