"""Bounded Git ref access; write credentials never enter REST, argv, URLs or files."""

import base64
import os
from pathlib import Path
import re
import subprocess

SHA = re.compile(r"[0-9a-f]{40}\Z")


def remote(repository):
    if not re.fullmatch(r"EdgeVector/[A-Za-z0-9][A-Za-z0-9_.-]*", repository):
        raise ValueError("Git repository is outside EdgeVector")
    return f"https://github.com/{repository}.git"


def git(command, *, cwd=None, token_name=None, input_bytes=None):
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("GIT_CONFIG_", "GIT_TRACE", "GIT_CURL_VERBOSE"))
           and key not in ("GIT_ASKPASS", "SSH_ASKPASS")}
    env.update(GIT_TERMINAL_PROMPT="0", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    settings = [("credential.helper", ""), ("core.askPass", ""), ("http.followRedirects", "false")]
    if token_name:
        token = os.environ.get(token_name, "").strip()
        if not token or any(char.isspace() for char in token):
            raise ValueError(f"{token_name} must contain a Git write credential")
        encoded = base64.b64encode(("x-access-token:" + token).encode()).decode()
        settings.extend([("http.https://github.com/.extraHeader", ""),
                         ("http.https://github.com/.extraHeader", "AUTHORIZATION: basic " + encoded)])
    env["GIT_CONFIG_COUNT"] = str(len(settings))
    for index, (key, value) in enumerate(settings):
        env[f"GIT_CONFIG_KEY_{index}"] = key
        env[f"GIT_CONFIG_VALUE_{index}"] = value
    try:
        result = subprocess.run(["git", *command], cwd=cwd, env=env, input=input_bytes,
                                capture_output=True, timeout=120, check=False)
    except subprocess.TimeoutExpired:
        raise RuntimeError("Git release operation exceeded its deadline") from None
    if len(result.stdout) > 4 * 1024 * 1024 or len(result.stderr) > 64 * 1024:
        raise RuntimeError("Git release output exceeded its bound")
    return result


def checked(command, *, cwd=None, token_name=None):
    result = git(command, cwd=cwd, token_name=token_name)
    if result.returncode:
        raise RuntimeError(f"Git release operation failed (exit {result.returncode}); child output withheld")
    return result.stdout.decode("utf-8")


def validate_ref(ref):
    if not ref.startswith(("refs/tags/", "refs/heads/")) or git(["check-ref-format", ref]).returncode:
        raise ValueError("Release ref is not a full valid branch or tag ref")


def read_ref(repository, ref):
    validate_ref(ref)
    raw = checked(["ls-remote", remote(repository), ref, ref + "^{}"])
    found = {}
    for line in raw.splitlines():
        parts = line.split("\t")
        if len(parts) != 2 or not SHA.fullmatch(parts[0]) or parts[1] not in (ref, ref + "^{}"):
            raise ValueError("Git returned an unexpected release ref")
        if parts[1] in found:
            raise ValueError("Git returned a duplicate release ref")
        found[parts[1]] = parts[0]
    return found.get(ref + "^{}", found.get(ref))


def create_ref(repository, ref, source, token_name, *, cwd=None):
    """Create an immutable ref, or confirm an identical concurrent creation."""
    if not SHA.fullmatch(source):
        raise ValueError("Release source is not a full commit id")
    current = read_ref(repository, ref)
    if current == source:
        return
    if current is not None:
        raise ValueError("The immutable release ref names another source")
    result = git(["push", "--porcelain", "--force-with-lease=" + ref + ":",
                  remote(repository), source + ":" + ref], cwd=cwd, token_name=token_name)
    # GitHub may accept a push whose reply is lost. Re-read without replacing a ref.
    if read_ref(repository, ref) != source:
        raise RuntimeError(f"Git did not confirm the immutable release ref (exit {result.returncode})")


def clone(repository, folder):
    folder = Path(folder)
    checked(["clone", "--filter=blob:none", "--no-tags", "--branch", "main", remote(repository), str(folder)])
    return checked(["rev-parse", "HEAD"], cwd=folder).strip()
