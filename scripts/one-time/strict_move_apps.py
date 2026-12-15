"""The `apps` step of strict_move.py: the apps folder, which lies outside the home. Delete with it once no home runs a
pre-strict build. Standard library only.
"""
import fcntl
import json
import os
from pathlib import Path
import tempfile


PRIVATE_LISTS = "private-lists.json"
PRIVATE_LISTS_LOCK = "private-lists.lock"
PRIVATE_LISTS_KEPT = "private-lists.json.pre-strict"
RECEIPT = "lastdb-app-install.json"


def apps_root(given):
    """The apps folder the `lastdb` CLI uses: --apps-root, else $LASTDB_APPS_ROOT, else ~/.local/share/lastdb-apps."""
    return Path(given or os.environ.get("LASTDB_APPS_ROOT") or Path.home() / ".local" / "share" / "lastdb-apps")


def tidy_private_lists(lists):
    """(kept lists, dropped keys, problems) for the `lists` map of private-lists.json.

    A strict CLI reads only `<env>:<account>:<app>` keys. A pre-strict CLI also wrote an account-only
    `<env>:<account>` key beside them. One is dropped when a per-app key of the same account names the same
    list, so nothing is lost. One with no such twin is a problem: which app it served cannot be known here."""
    kept, dropped, problems = {}, [], []
    for key, prefix in sorted(lists.items()):
        parts = key.split(":")
        if len(parts) == 3:
            kept[key] = prefix
        elif len(parts) == 2:
            twins = [k for k, p in lists.items() if k.startswith(key + ":") and len(k.split(":")) == 3 and p == prefix]
            if twins:
                dropped.append(key)
            else:
                problems.append(f"{PRIVATE_LISTS}: the account-only entry {parts[0]}:<account> names a list no app entry "
                                "names; on the old build run `lastdb app show <app> --save` for each private app of that "
                                "account, then run this step again")
        else:
            problems.append(f"{PRIVATE_LISTS}: an entry key has {len(parts)} parts; a strict build reads only <env>:<account>:<app>")
    return kept, dropped, problems


def receipt_problems(root):
    """The install receipts a strict CLI cannot read. They are reported, not changed: reinstall the app after the swap."""
    problems = []
    for path in sorted(root.glob(f"*/current/{RECEIPT}")):
        app = path.parent.parent.name
        try:
            receipt = json.loads(path.read_text())
        except (OSError, ValueError) as error:
            problems.append(f"{app}: the receipt cannot be read: {error}")
            continue
        index = str(receipt.get("index") or "").strip()
        if index.startswith("lastsecrets://"):
            problems.append(f"{app}: the receipt names a retired lastsecrets:// index")
        elif index.startswith("private:") and len(index.split(":")) == 3:
            problems.append(f"{app}: the receipt names an account-only private list")
        elif index.endswith(".json") and not index.endswith("/releases.signed.json") and "/api/" in index:
            problems.append(f"{app}: the receipt names an unsigned list URL")
        if isinstance((receipt.get("listing") or {}).get("dependencies"), list):
            problems.append(f"{app}: the receipt lists its dependencies without versions")
    return problems


def write_private(path, data):
    """Replace `path` with `data`, 0600, through a temporary file in the same folder."""
    fd, temp = tempfile.mkstemp(prefix=".private-lists-", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, path)
    except BaseException:
        if os.path.exists(temp):
            os.unlink(temp)
        raise


def tidy_apps(args):
    """The apps folder lies outside the home, so the copy does not move it. Make what a strict CLI reads there readable:
    drop the account-only keys of private-lists.json that a per-app key repeats (the old file is kept beside it), and
    report receipts a strict CLI cannot read. With --id-map, also point the apps at the new database ids
    (strict_move_repoint.py). --check changes nothing."""
    root = apps_root(args.apps_root)
    report = {"apps_root": str(root), "dropped": [], "problems": receipt_problems(root) if root.is_dir() else []}
    path = root / PRIVATE_LISTS
    if path.exists():
        with open(root / PRIVATE_LISTS_LOCK, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            raw = path.read_bytes()
            stored = json.loads(raw)
            if stored.get("version") != 1 or set(stored) != {"version", "lists"}:
                report["problems"].append(f"{PRIVATE_LISTS}: not the version 1 form a strict build reads")
            else:
                kept, dropped, problems = tidy_private_lists(stored["lists"])
                report["dropped"], report["problems"] = dropped, report["problems"] + problems
                if dropped and not problems and not args.check:
                    write_private(root / PRIVATE_LISTS_KEPT, raw)
                    write_private(path, json.dumps({"version": 1, "lists": kept}, indent=2, sort_keys=True).encode() + b"\n")
                    report["kept_old_file"] = str(root / PRIVATE_LISTS_KEPT)
    print(json.dumps(report, sort_keys=True), flush=True)
    for line in report["problems"]:
        print(f"PROBLEM: {line}", flush=True)
    failed = bool(report["problems"])
    if getattr(args, "id_map", None):
        from strict_move_repoint import print_repoint, repoint_apps
        report["repoint"] = repoint_apps(args, root)
        print_repoint(report["repoint"])
        failed = failed or bool(report["repoint"]["problems"])
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=1, sort_keys=True))
    return 1 if failed else 0
