"""Select historical routes for an explicit migration or upgrade client only."""
import json
from pathlib import Path

_RULE = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf-8"))
CURRENT = _RULE["current"]
FIRST_CURRENT = _RULE["first_current"]


def wire_path(path, version):
    if not path.startswith(CURRENT):
        return path
    if type(version) is not int or version < 1:
        raise ValueError("read a valid daemon app version before using app routes")
    if version < FIRST_CURRENT:
        return _RULE["legacy"] + path[len(CURRENT):]
    return path
