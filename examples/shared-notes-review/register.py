import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(os.environ["REVIEW_SCRIPTS"])))
from dev.processes import socket_request

app = "sharednotes"
data = Path(os.environ["LASTDB_APPS_ROOT"]) / app / "data"
data.mkdir(mode=0o700, parents=True, exist_ok=True)
socket_request(Path(os.environ["LASTDB_SOCKET_PATH"]), "/api/apps/register", {
    "app": app, "data": str(data), "access": {
        "read": ["sharednotes/Note"], "write": ["sharednotes/Note"], "extensions": ["databases"]}})
