"""The `apps` step of strict_move.py: the apps folder, which lies outside the home. Delete with it once no home runs a
pre-strict build. Standard library only.
"""
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import tempfile


PRIVATE_LISTS = "private-lists.json"
PRIVATE_LISTS_LOCK = "private-lists.lock"
PRIVATE_LISTS_KEPT = "private-lists.json.pre-strict"
RECEIPT = "lastdb-app-install.json"
RECEIPT_KEPT = "lastdb-app-install.json.pre-strict"
RECEIPT_VERSION = 1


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


def rfc3339_ms(text):
    """Milliseconds since the epoch of an RFC 3339 time as chrono writes it (up to 9 fraction digits)."""
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)", text.strip())
    if not match:
        raise ValueError(f"not an RFC 3339 time: {text!r}")
    zone = "+00:00" if match.group(3) == "Z" else match.group(3)
    fraction = (match.group(2) or "0")[:6].ljust(6, "0")
    return int(datetime.fromisoformat(f"{match.group(1)}.{fraction}{zone}").timestamp() * 1000)


def trust_parts(label):
    """(trust, trust_key) of the old trust label, as portable_formats::install_receipt::InstallTrust::from_label."""
    if label == "local-checkout":
        return "local_checkout", None
    for prefix, trust in (("pinned:", "pinned"), ("env:LASTDB_REGISTRY_TRUST_KEY:", "env"), ("flag:", "flag")):
        if label.startswith(prefix):
            return trust, label[len(prefix):]
    return "unknown", None


def new_receipt(old):
    """The version 1 install receipt (portable_formats::install_receipt::InstallReceipt) of a pre-strict one."""
    trust, trust_key = trust_parts(str(old["trust"]))
    channel = old["channel"] if old["channel"] in ("stable", "next") else "unknown"
    receipt = {"version": RECEIPT_VERSION, "app_id": old["app_id"], "sha": old["sha"], "app_version": old["version"],
               "channel": channel, "index": old["index"], "trust": trust, "publisher": old["publisher"],
               "consent_hash": old["consent_hash"], "inactive": bool(old["inactive"]),
               "installed_at_ms": rfc3339_ms(old["installed_at"]), "listing": old["listing"]}
    if trust_key is not None:
        receipt["trust_key"] = trust_key
    return receipt


def rewrite_receipts(root, check):
    """(rewritten paths, problems): every pre-strict receipt of every kept version, in the version 1 form. The old
    file is kept beside it as lastdb-app-install.json.pre-strict. --check changes nothing."""
    rewritten, problems = [], []
    for path in sorted(root.glob(f"*/versions/*/{RECEIPT}")):
        try:
            old = json.loads(path.read_text())
            if isinstance(old.get("version"), int):
                continue
            receipt = new_receipt(old)
        except (OSError, ValueError, KeyError, TypeError) as error:
            problems.append(f"{path.parent.parent.parent.name}: the receipt {path.parent.name} cannot be rewritten: {error}")
            continue
        rewritten.append(str(path))
        if not check:
            os.replace(path, path.with_name(RECEIPT_KEPT))
            path.write_text(json.dumps(receipt, indent=2) + "\n")
    return rewritten, problems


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
    drop the account-only keys of private-lists.json that a per-app key repeats (the old file is kept beside it),
    report receipts a strict CLI cannot read, and rewrite every receipt in the version 1 install receipt form (the old
    file is kept beside it). --check changes nothing."""
    root = apps_root(args.apps_root)
    report = {"apps_root": str(root), "dropped": [], "problems": receipt_problems(root) if root.is_dir() else []}
    if root.is_dir():
        report["receipts"], problems = rewrite_receipts(root, args.check)
        report["problems"] += problems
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
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=1, sort_keys=True))
    print(json.dumps(report, sort_keys=True), flush=True)
    for line in report["problems"]:
        print(f"PROBLEM: {line}", flush=True)
    return 1 if report["problems"] else 0
