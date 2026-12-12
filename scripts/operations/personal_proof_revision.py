"""The relay's contract revision: a node reads it from each relay answer and reports it.

Every answer of a relay names the contract revision it serves in `X-LastDB-Relay-Revision`, as `1.<n>`. A node
keeps the revision of its relay's last answer in a sync turn and reports it: the object `cloud_sync.relay` of
/api/status, which is `{revision}` only, and one line of `lastdb status`:

    Relay contract: 1.2

The proof asks the relay itself what it announces (an unsigned request, which a relay refuses with the header)
and requires the node to report the same revision, against the reference relay and against a deployed relay.
"""
import urllib.error
import urllib.request

from personal_proof_nodes import require, wait
from personal_proof_status import status_lines

HEADER = "X-LastDB-Relay-Revision"
PROTOCOL = "1"
# Any protocol route: an unsigned request is refused, and every answer of a route names the revision.
PROBE_ROUTE = "/relay/v1/log/streams"


def announced(url):
    """The revision the relay at `url` names on an answer: n of `1.<n>`. A relay must name one."""
    request = urllib.request.Request(url + PROBE_ROUTE, data=b"{}", method="POST",
                                     headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            value = response.headers.get(HEADER)
    except urllib.error.HTTPError as error:
        value = error.headers.get(HEADER)
    require(value is not None, f"the relay at {url} names no {HEADER}")
    protocol, _, revision = value.strip().partition(".")
    require(protocol == PROTOCOL and revision.isdigit(), f"the relay names revision {value!r}")
    return int(revision)


def reported(device, revision, label):
    """Wait until `device` reports `revision` for its relay, then check the status line."""
    def probe():
        relay = device.sync_status().get("relay")
        return relay if isinstance(relay, dict) and relay.get("revision") == revision else None
    relay = wait(f"{device.name} to report relay contract {PROTOCOL}.{revision} ({label})", probe, seconds=120)
    require(set(relay) == {"revision"}, f"{device.name}: the relay status is not {{revision}}: {relay!r}")
    line = f"Relay contract: {PROTOCOL}.{revision}"
    lines = status_lines(device)
    require(line in lines, f"{device.name}: `lastdb status` has no {line!r}: {lines!r}")
    return {"revision": f"{PROTOCOL}.{revision}"}


def prove_revision(relay, device):
    """Against the reference relay: the node reports the revision the relay names."""
    report = reported(device, announced(relay.url), "the reference relay")
    print(f"5r. {device.name} reports relay contract {report['revision']}, the revision the relay names",
          flush=True)
    return report


def shows_revision(relay, device):
    """Against a deployed relay: the node reports the revision that relay names."""
    report = reported(device, announced(relay.url), "the deployed relay")
    print(f"the node reports relay contract {report['revision']} of the deployed relay", flush=True)
    return report
