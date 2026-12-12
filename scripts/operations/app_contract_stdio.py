"""Managed lifecycle stdio of a core-owned local sample, with no app or registry dependency."""

import json
from pathlib import Path
import subprocess
import sys

from v1_records import contract

APP = "contract-stdio"
MARK = "managed-stdio-metadata-ok"
STEP = """\
import os, stat, sys
from pathlib import Path
log, sibling = map(Path, sys.argv[1:3])
first, second = os.fstat(1), os.fstat(2)
if not stat.S_ISREG(first.st_mode) or not stat.S_ISREG(second.st_mode):
    # The initial foreground install inherits the CLI's pipes. Only the
    # later quiet status operation can produce the required log receipt.
    print("managed-stdio-foreground")
    raise SystemExit(0)
named = log.stat()
assert (first.st_dev, first.st_ino) == (second.st_dev, second.st_ino) == (named.st_dev, named.st_ino)
if sys.platform == "darwin":
    try:
        log.unlink()
    except PermissionError:
        pass
    else:
        raise RuntimeError("the app could replace its managed log")
    for path in (log, sibling):
        try:
            with path.open("rb") as source:
                source.read(1)
        except PermissionError:
            pass
        else:
            raise RuntimeError("managed log contents were readable")
    try:
        sibling.stat()
    except PermissionError:
        pass
    else:
        raise RuntimeError("another app's log metadata was readable")
os.write(1, b"managed-stdio-stdout\\n")
os.write(2, b"managed-stdio-stderr\\n")
print("managed-stdio-metadata-ok")
"""


def run_command(node, environment, *args):
    return subprocess.run([str(node.binaries / "lastdb"), "--data-dir", str(node.home), *args],
                          env=environment, capture_output=True, text=True, timeout=90, check=False)


def command(node, environment, *args):
    done = run_command(node, environment, *args)
    if done.returncode:
        raise RuntimeError(f"managed-step stdio operation failed: {done.stderr[-1000:]}")
    return json.loads(done.stdout)


def exercise(app):
    node = app.node
    apps_root = node.root / "managed-apps"
    log = apps_root / APP / "last-steps.log"
    sibling = apps_root / "contract-stdio-other" / "last-steps.log"
    environment = dict(node.environment, LASTDB_APPS_ROOT=str(apps_root))
    before = log.read_text().count(MARK) if log.exists() else 0
    if not getattr(app, "managed_stdio_installed", False):
        bin_dir = Path(environment["HOME"]) / ".local" / "bin"
        bin_dir.mkdir(parents=True)
        (bin_dir / "lastdb").symlink_to(node.binaries / "lastdb")
        source = node.root / "managed-stdio-source"
        (source / "bin").mkdir(parents=True)
        sibling.parent.mkdir(parents=True)
        sibling.write_text("other app diagnostic contents\n")
        launcher = source / "bin" / APP
        launcher.write_text("#!" + sys.executable + "\n" + STEP)
        launcher.chmod(0o755)
        step = {"argv": ["./bin/" + APP, str(log), str(sibling)], "timeout_s": 15}
        schema = APP + "/Output"
        extensions = node.call("/api/version").get("extensions")
        if not isinstance(extensions, list) or not extensions or "mailbox" not in extensions:
            raise RuntimeError("the node does not advertise its app API extensions")
        manifest = {
            "app_id": APP, "version": "0.0.1", "app_api_version": contract.APP_API_VERSION,
            "metadata": {"display_name": "Contract stdio", "description": "Managed stdio conformance app."},
            "access": {"read": [schema], "write": [schema], "extensions": extensions},
            "schemas": [{"name": schema, "schema_type": "Hash",
                         "record_keys": {"primary": {"kind": "hash"}, "alternates": {}},
                         "fields": ["output_id"], "field_types": {"output_id": "String"},
                         "field_descriptions": {"output_id": "Identifier of sample output."}}],
            "install": {"links": [{"source": "bin/" + APP, "command": APP}], "probe": [step]},
        }
        contract.validate("AppManifest", manifest)
        (source / "lastdb-app.json").write_text(json.dumps(manifest) + "\n")
        command(node, environment, "app", "install", "--from-checkout", str(source),
                "--accept-install", "--json")
        app.managed_stdio_installed = True
    status = command(node, environment, "app", "status", APP, "--check", "--json")
    if not isinstance(status, list) or len(status) != 1 or status[0].get("state") != "current":
        raise RuntimeError(f"the managed sample did not pass its lifecycle probe: {status!r}")
    contents = log.read_text()
    if (contents.count(MARK) <= before or "managed-stdio-stdout" not in contents
            or "managed-stdio-stderr" not in contents):
        raise RuntimeError("the actual managed lifecycle step did not inspect and write both inherited log descriptors")
