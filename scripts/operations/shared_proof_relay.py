"""Connect the publisher of a DEV proof to LastDB Cloud DEV (`direct_sync_dev_nodes.py`)."""
import json
import subprocess
import time

from record_runs import require


def cli(device, *arguments):
    """Run `lastdb` against the running daemon of `device`. Returns the JSON it printed."""
    result = subprocess.run([str(device.cli), "--data-dir", str(device.node.home), *arguments], capture_output=True,
                            text=True, timeout=600, check=False, env=device.direct_cli_environment())
    require(result.returncode == 0,
            f"{device.name}: lastdb {' '.join(arguments[:2])} failed: {result.stderr[-1500:]}")
    return json.loads(result.stdout[result.stdout.index("{"):])


def enroll_publisher(publisher, environment="dev", *, direct=True):
    """Connect the account of the home to the configured DEV endpoint, with no relay override. Returns the
    `cloud connect --json` answer."""
    require(direct and environment == "dev", "direct enrollment requires DEV")
    require("LASTDB_RELAY_URL" not in publisher.node.environment, "direct enrollment cannot use a relay override")
    # repo-layer-check-ok: Only the protected DEV workflow of lastdb-infra gets here. CI uses the local relay.
    result = cli(publisher, "cloud", "connect", "--dev", "--json")
    require(result.get("credentials_saved") is True, "publisher DEV enrollment failed")
    if publisher.node.process is not None:
        wait_for_capture(publisher)
    return result


def wait_for_capture(publisher):
    """A daemon that ran without an account restarts in place, then captures its writes."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if publisher.node.call("/api/v2/status")[0]["status"]["cloud_sync"]["captures_accepted"]:
                return
        except Exception:  # noqa: BLE001 the socket is away during the restart
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{publisher.name}: writes are not captured after enrollment")
