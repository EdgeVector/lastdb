#!/usr/bin/env python3
"""Advisory: which registry apps lose their listing when the app API version moves.

The registry files one signed list per channel and app API version at
`<index>/<channel>/api/<n>/releases.signed.json`. A node reads only the list of its own
`APP_API_VERSION` (contracts/lastdb_api/src/version.rs); there is no supported range. Nobody
republishes automatically, so a change of `APP_API_VERSION` leaves every app without a listing
at the new number until its owner republishes. This script prints that gap in the job summary.
It always exits 0.

The socket `API_VERSION` does not name a list. A change of only that number prints a note.

The public lists are read over HTTP. The signature is not verified here: the summary says so.
The app set comes from the lists. The index comes from lastdb_node/environments.json.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from lastdb_contract import SIGNED_OBJECTS  # noqa: E402

VERSION_FILE = "contracts/lastdb_api/src/version.rs"
ENVIRONMENTS_FILE = "lastdb_node/environments.json"
CHANNELS = ("next", "stable")
MAX_SPAN = 8  # never fetch more than this many versions per channel


def constants(text: str) -> dict[str, int]:
    out = {}
    for name in ("API_VERSION", "APP_API_VERSION"):
        # A literal (before 2026-12-15) or the one macro that writes the number.
        m = re.search(rf"^pub const {name}: u32 = (?:(\d+)|([a-z_]+)!\(\));", text, re.M)
        if m and m.group(2):
            m = re.search(rf"macro_rules! {m.group(2)} \{{\s*\(\) => \{{\s*(\d+)\s*\}};", text)
        if not m:
            raise SystemExit(f"{VERSION_FILE}: no constant {name}")
        out[name] = int(m.group(1))
    return out


def base_text(base: str) -> str | None:
    if not base or re.fullmatch(r"0+", base):
        return None
    r = subprocess.run(
        ["git", "show", f"{base}:{VERSION_FILE}"], capture_output=True, text=True, check=False
    )
    return r.stdout if r.returncode == 0 else None


def fetch_apps(index: str, channel: str, api: int) -> tuple[dict[str, dict] | None, str]:
    """Return ({app_id: entry}, note). None means the list could not be read."""
    _, key, expected = SIGNED_OBJECTS["registrySignedReleaseList"]
    url = f"{index}/{key.format(channel=channel, api_version=api)}"
    try:
        with urllib.request.urlopen(url, timeout=20) as resp:
            if resp.status != expected:
                return None, f"unexpected HTTP {resp.status}"
            doc = json.load(resp)
        payload = json.loads(base64.b64decode(doc["payload"]))
    except urllib.error.HTTPError as e:
        # The list bucket answers 403 for an object that does not exist.
        if e.code in (403, 404):
            return {}, "absent"
        return None, f"HTTP {e.code}"
    except (OSError, ValueError, KeyError) as e:
        return None, f"{type(e).__name__}: {e}"
    apps = {}
    for row in payload.get("apps", []):
        # Each row carries its signed release statement as base64 of the exact signed bytes.
        try:
            statement = json.loads(base64.b64decode(row["statement"]))
        except (KeyError, TypeError, ValueError):
            continue
        if isinstance(statement, dict) and "app_id" in statement:
            apps[statement["app_id"]] = statement
    return apps, "ok"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--base", default="", help="base commit; compare its version.rs with the working tree")
    ap.add_argument("--from-app-api", type=int, help="old APP_API_VERSION (no --base)")
    ap.add_argument("--to-app-api", type=int, help="new APP_API_VERSION (no --base)")
    ap.add_argument("--index", help="registry index URL (default: prod in environments.json)")
    args = ap.parse_args()

    with open(VERSION_FILE, encoding="utf-8") as f:
        head = constants(f.read())
    old_text = base_text(args.base)
    old = constants(old_text) if old_text else dict(head)
    old_api = args.from_app_api or old["APP_API_VERSION"]
    new_api = args.to_app_api or head["APP_API_VERSION"]
    old_min, new_min = old_api, new_api

    lines = ["### Registry listings across an app API version change", ""]
    if old["API_VERSION"] != head["API_VERSION"] and not args.to_app_api:
        lines.append(
            f"Socket API_VERSION {old['API_VERSION']} -> {head['API_VERSION']}. It names no registry "
            "list, so no listing moves."
        )
        lines.append("")
    if old_api == new_api:
        lines.append(f"APP_API_VERSION ({new_api}) is unchanged. Nothing to check.")
        return emit(lines)
    if new_api - old_min >= MAX_SPAN:
        lines.append(f"Version span {old_min}..{new_api} is over {MAX_SPAN}; not checked.")
        return emit(lines)

    index = args.index
    if not index:
        with open(ENVIRONMENTS_FILE, encoding="utf-8") as f:
            index = json.load(f)["environments"]["prod"]["registry_index"]
    index = index.rstrip("/")
    lines.append(
        f"App API version {old_api} -> {new_api}. "
        f"Lists read from `{index}` and not signature-verified (advisory)."
    )
    lines.append("")

    gaps = 0
    for channel in CHANNELS:
        lists: dict[int, dict[str, dict]] = {}
        errors = []
        for v in range(min(old_min, new_min), max(old_api, new_api) + 1):
            apps, note = fetch_apps(index, channel, v)
            if apps is None:
                errors.append(f"api/{v}: {note}")
            else:
                lists[v] = apps
        lines.append(f"#### `{channel}`")
        if errors:
            lines.append("Could not read: " + "; ".join(errors) + ". The result below is partial.")
        readable_old = {a for v in range(old_min, old_api + 1) for a in lists.get(v, {})}
        readable_new = {a for v in range(new_min, new_api + 1) for a in lists.get(v, {})}
        on_new = set(lists.get(new_api, {}))
        missing = sorted(readable_old - on_new)
        stranded = set(readable_old - readable_new)
        if not missing:
            lines += ["Every app listed for the current version also has a listing at the new version.", ""]
            continue
        gaps += len(missing)
        lines += [
            "| app | version | listed at | effect after the change | source |",
            "|---|---|---|---|---|",
        ]
        for app in missing:
            ent = next((lists[v][app] for v in sorted(lists, reverse=True) if app in lists.get(v, {})), {})
            at = ",".join(str(v) for v in sorted(lists) if app in lists[v])
            effect = "not installable" if app in stranded else f"no listing at {new_api}"
            lines.append(f"| {app} | {ent.get('app_version', '?')} | api/{at} | {effect} | {ent.get('source', '?')} |")
        lines.append("")
        lines.append(
            "Each owner republishes with a LastDB build that reports "
            f"app_api_version {new_api}: `lastdb app publish --manifest <checkout>/lastdb-app.json --env prod --channel {channel}`."
        )
        lines.append("")
    if gaps:
        lines.append("Advisory only: a deliberate bump can merge. Tell the owners before the release that carries it.")
    return emit(lines)


def emit(lines: list[str]) -> int:
    text = "\n".join(lines) + "\n"
    sys.stdout.write(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
