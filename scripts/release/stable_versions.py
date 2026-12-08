"""Reserve new stable versions without replacing a failed immutable publication."""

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


def choose(current, source, run_id):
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
    patches = [version[2]]
    for reserved in reserved_tap_versions():
        if reserved[:2] == version[:2]:
            patches.append(reserved[2])
    return f"{version[0]}.{version[1]}.{max(patches) + 1}"
