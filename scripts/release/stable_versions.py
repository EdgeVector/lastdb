"""Reserve new stable versions without replacing a failed immutable publication."""

from pathlib import Path
import re

from git_refs import SHA, checked, read_ref, remote
from nightly_plan import REPOSITORY
from stable_tap import TAP

VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"


def refs(repository, *patterns):
    if not patterns:
        raise ValueError("At least one ref pattern is required")
    raw = checked(["ls-remote", "--refs", remote(repository), *patterns])
    result = {}
    for line in raw.splitlines():
        fields = line.split("\t")
        if len(fields) != 2 or not SHA.fullmatch(fields[0]) or fields[1] in result:
            raise ValueError("The stable version reservation refs are invalid")
        result[fields[1]] = fields[0]
    return result


def reserved_tap_versions():
    versions = set()
    for ref in refs(TAP, "refs/tags/v*", "refs/heads/stable/*"):
        match = (re.fullmatch(r"refs/tags/v(" + VERSION + ")", ref)
                 or re.fullmatch(r"refs/heads/stable/(" + VERSION + ")", ref))
        if match:
            versions.add(tuple(map(int, match[1].split("."))))
    return versions


def source_floor(root):
    """The workspace version of the source at `root`: the oldest version it may be released as.

    Every signed change says which LastDB wrote it and which LastDB it needs
    (`contracts/mutation_log/src/versions.rs`), and a build never says it is older than its source.
    A stable release therefore never takes a number below the workspace version."""
    match = re.search(r'(?ms)^\[workspace\.package\]\s*\n(?:(?!\[)[^\n]*\n)*?version\s*=\s*"([^"\n]+)"',
                      (Path(root) / "Cargo.toml").read_text())
    if match is None or not re.fullmatch(VERSION, match[1]):
        raise ValueError("The workspace version is not a numeric release core")
    return tuple(map(int, match[1].split(".")))


def choose(current, source, run_id, floor=None):
    if (not re.fullmatch(VERSION, current) or not SHA.fullmatch(source)
            or not re.fullmatch(r"[1-9][0-9]*", run_id)):
        raise ValueError("The stable version reservation context is invalid")
    # A retry of the same run keeps its exact original candidate and formula
    # identity, even if another immutable version has since been reserved.
    suffix = f'-{source[:9]}-{run_id}'
    owned = refs(REPOSITORY, "refs/tags/stable-candidate-*" + suffix)
    if len(owned) > 1:
        raise ValueError("The stable run has ambiguous immutable version reservations")
    if owned:
        ref = next(iter(owned))
        match = re.fullmatch(r"refs/tags/stable-candidate-(" + VERSION + ")" + suffix, ref)
        if match is None or read_ref(REPOSITORY, ref) != source:
            raise ValueError("The stable reservation differs from this exact source and run")
        return match[1]
    # Tags and formula branches survive rejected/closed formula PRs or partial pushes.
    # Both reserve their version; choosing only from the accepted formula would collide.
    version = tuple(map(int, current.split(".")))
    if floor is not None and floor > version:
        # The first release at or above the source's own version takes exactly that version.
        version = (floor[0], floor[1], floor[2] - 1)
    patches = [version[2]]
    for reserved in reserved_tap_versions():
        if reserved[:2] == version[:2]:
            patches.append(reserved[2])
    return f"{version[0]}.{version[1]}.{max(patches) + 1}"
