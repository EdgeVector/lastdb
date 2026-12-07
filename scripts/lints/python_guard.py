"""Fail cleanly before importing Python 3.11+ stdlib modules on older interpreters."""

import os
import shutil
import sys


def require_python_311(script_path):
    """Exit with a single-paragraph explanation when running below Python 3.11."""
    if sys.version_info >= (3, 11):
        return
    running_version = sys.version.split()[0]
    candidates = (
        "/opt/homebrew/bin/python3",
        "/opt/homebrew/bin/python3.13",
        "/opt/homebrew/bin/python3.12",
        shutil.which("python3.13"),
        shutil.which("python3.12"),
        shutil.which("python3.11"),
    )
    suggested = None
    for candidate in candidates:
        if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            suggested = candidate
            break
    if suggested:
        action = "Re-run with `%s %s`." % (suggested, script_path)
    else:
        action = "Install Python 3.11+ (for example `/opt/homebrew/bin/python3` or `python3.13`) and re-run."
    raise SystemExit(
        "%s requires Python 3.11+ (for the stdlib `tomllib` module), "
        "but is currently running under Python %s at %s. %s"
        % (os.path.basename(script_path), running_version, sys.executable, action)
    )
