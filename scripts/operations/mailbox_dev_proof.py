#!/usr/bin/env python3
"""Probe the DEV mailbox public host.

Prints BLOCKED and exits 0 when mailbox.dev.lastdb.com does not answer
(DNS, TCP, or TLS). An HTTP status means the name is attached. This probe
does not upload and does not turn on LASTDB_MAILBOX.
"""

from __future__ import annotations

import http.client
import socket
import ssl
import sys
from urllib.parse import urlparse

HOST = "mailbox.dev.lastdb.com"
PATH = "/m/" + ("11" * 32)
TIMEOUT_SECONDS = 10


def blocked(reason: str) -> int:
    print(f"BLOCKED {HOST} is not attached ({reason})")
    return 0


def main() -> int:
    try:
        conn = http.client.HTTPSConnection(
            HOST,
            timeout=TIMEOUT_SECONDS,
            context=ssl.create_default_context(),
        )
        conn.request("GET", PATH)
        resp = conn.getresponse()
        status = resp.status
        location = resp.getheader("Location")
    except (socket.timeout, TimeoutError, ConnectionError, ssl.SSLError, OSError) as err:
        return blocked(type(err).__name__)
    if status in (301, 302, 303, 307, 308):
        loc_host = urlparse(location or "").hostname
        if loc_host != HOST:
            return blocked("redirect")
    print(f"ATTACHED {HOST} HTTP {status}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
