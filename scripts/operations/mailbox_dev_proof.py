#!/usr/bin/env python3
"""Probe the DEV mailbox public host.

Prints BLOCKED and exits 0 when mailbox.dev.lastdb.com does not answer
(DNS, TCP, or TLS). Once reachable, requires HTTP 200 or 404 with no
redirects (exiting 1 otherwise). This probe does not upload and does not
start a mailbox client. Setting LASTDB_MAILBOX is unnecessary; `1` is harmless.
"""

from __future__ import annotations

import http.client
import socket
import ssl
import sys

HOST = "mailbox.dev.lastdb.com"
PATH = "/m/" + ("11" * 32)
TIMEOUT_SECONDS = 10


def blocked(reason: str) -> int:
    print(f"BLOCKED {HOST} is not attached ({reason})")
    return 0


def main() -> int:
    conn = http.client.HTTPSConnection(
        HOST,
        timeout=TIMEOUT_SECONDS,
        context=ssl.create_default_context(),
    )
    try:
        conn.request("GET", PATH)
        resp = conn.getresponse()
        status = resp.status
        location = resp.getheader("Location")
        resp.read(1024)
    except (socket.timeout, TimeoutError, ConnectionError, ssl.SSLError, OSError) as err:
        return blocked(type(err).__name__)
    finally:
        conn.close()
    if 300 <= status < 400 or location is not None:
        print(f"FAIL {HOST} returned redirect HTTP {status}", file=sys.stderr)
        return 1
    if status not in (200, 404):
        print(f"FAIL {HOST} returned unexpected HTTP {status}", file=sys.stderr)
        return 1
    print(f"ATTACHED {HOST} HTTP {status}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
