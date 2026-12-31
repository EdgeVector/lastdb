"""Where the Direct Sync proof runs: the configured DEV service, or a relay of this machine."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from urllib.parse import urlsplit

from record_runs import require

ENVIRONMENTS = Path(__file__).resolve().parents[2] / "lastdb_node" / "environments.json"


def dev_configuration():
    """Read the same runtime DEV configuration sources as the daemon."""
    raw = os.environ.get("LASTDB_DEV_ENVIRONMENTS_JSON")
    if raw is None:
        explicit = os.environ.get("LASTDB_DEV_ENVIRONMENTS_FILE")
        if explicit is not None:
            path = Path(explicit).expanduser() if explicit else None
        else:
            base = os.environ.get("XDG_CONFIG_HOME")
            path = (Path(base) if base else Path.home() / ".config") / "lastdb" / "dev-environments.json"
        raw = path.read_text() if path is not None and path.is_file() else ""
    runtime = {}
    if raw.strip():
        try:
            value = json.loads(raw)
        except ValueError:
            raise RuntimeError("DEV configuration is not valid JSON") from None
        require(isinstance(value, dict), "DEV configuration is not an object")
        runtime = value.get("environments", {}).get("dev") if "environments" in value else value
        runtime = runtime or {}
        require(isinstance(runtime, dict), "DEV configuration is not an object")
    compiled = json.loads(ENVIRONMENTS.read_text())["environments"]
    defaults = compiled.get("dev") or {}
    return {**defaults, **{k: v for k, v in runtime.items() if v}}, compiled


def https_origin(value, label):
    require(isinstance(value, str) and bool(value), f"{label} is not configured")
    parsed = urlsplit(value)
    require(parsed.scheme == "https" and bool(parsed.hostname) and not parsed.username
            and not parsed.password and not parsed.query and not parsed.fragment,
            f"{label} must be an HTTPS URL without credentials, query, or fragment")
    return value.rstrip("/")


def start_relay(args):
    """Start the local relay, which is the admission address and the read origin at once."""
    root = args.output / "relay"
    root.mkdir(mode=0o700)
    address = root / "address"
    with address.open("w") as out, (root / "relay.log").open("w") as log:
        process = subprocess.Popen(
            [str(args.reference_relay.resolve()), "--listen", "127.0.0.1:0", "--data-dir", str(root / "data")],
            stdin=subprocess.DEVNULL, stdout=out, stderr=log)
    deadline = time.monotonic() + 30
    while not address.read_text().endswith("\n"):
        require(process.poll() is None and time.monotonic() < deadline, "the local relay did not start")
        time.sleep(0.05)
    args.relay_url = args.read_origin = "http://" + address.read_text().split()[0]
    return process


def configure(args):
    for name in ("daemon", "cli"):
        value = getattr(args, name)
        found = shutil.which(value) if os.sep not in value else value
        path = Path(found or value).resolve()
        require(path.is_file() and os.access(path, os.X_OK), f"--{name} is not an executable file")
        setattr(args, name, str(path))
    if args.reference_relay is not None:
        require(args.relay_url is None and args.read_origin is None,
                "--reference-relay takes no --relay-url or --read-origin")
        return start_relay(args)
    dev, compiled = dev_configuration()
    args.relay_url = https_origin(args.relay_url, "--relay-url")
    configured = https_origin(dev.get("cloud_api"), "configured DEV cloud API")
    require(args.relay_url == configured, "--relay-url differs from the configured DEV cloud API")
    expected_read = dev.get("direct_r2_read_origin")
    selected = args.read_origin if args.read_origin is not None else expected_read
    args.read_origin = https_origin(selected, "--read-origin")
    require(urlsplit(args.read_origin).path in ("", "/"), "--read-origin must not have a path")
    # An explicit --read-origin overrides the DEV default for every generated node.
    production = compiled.get("prod") or {}
    prod_hosts = {urlsplit(v).hostname for v in production.values()
                  if isinstance(v, str) and v.startswith("https://")}
    require(urlsplit(args.relay_url).hostname not in prod_hosts
            and urlsplit(args.read_origin).hostname not in prod_hosts,
            "the proof cannot use a production endpoint")
    require(urlsplit(args.read_origin).hostname != urlsplit(args.relay_url).hostname,
            "the R2 read origin must be separate from the relay")
    return None
