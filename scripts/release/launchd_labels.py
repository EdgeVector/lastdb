"""The LaunchAgent labels that `lastdb setup` gives a home (macOS), for proofs that look the jobs up.

Mirrors lastdb_node/src/bin/lastdb/launchd_labels.rs: the default home, ~/.lastdb, keeps the plain
label; any other home gets `-` and the first 8 hex digits of the SHA-256 of its resolved path.
"""
import hashlib
import os

DAEMON = "com.edgevector.lastdbd"
REGISTRY = "com.edgevector.lastdb-app-registry"


def label_for(base, home):
    real = os.path.realpath(home)
    if real == os.path.realpath(os.path.join(os.environ["HOME"], ".lastdb")):
        return base
    return f"{base}-{hashlib.sha256(real.encode()).hexdigest()[:8]}"
