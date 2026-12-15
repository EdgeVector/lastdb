"""Select historical routes for an explicit migration or upgrade client only."""
import json
from pathlib import Path
import re

_RULE = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf-8"))
CURRENT = _RULE["current"]
FIRST_CURRENT = _RULE["first_current"]


def alias_form(path):
    """The unversioned form of a route path, which every build released so far serves.

    Route paths carry their contract version since 2026-12-15 (`/app/v6/read`, `/api/v2/status`).
    An earlier build serves only the unversioned form; a later build serves it as an alias until
    move day (contracts/lastdb_api/src/route/aliases.rs). A cross-build client sends this form.
    """
    if re.match(r"/api/v[0-9]+/health(\?|$)", path):
        return "/health" + path.partition("/health")[2]
    return re.sub(r"^/(app|api)/v[0-9]+/", r"/\1/", path)


def wire_path(path, version):
    path = alias_form(path)
    if not path.startswith(CURRENT):
        return path
    if type(version) is not int or version < 1:
        raise ValueError("read a valid daemon app version before using app routes")
    if version < FIRST_CURRENT:
        return _RULE["legacy"] + path[len(CURRENT):]
    return path
