#!/usr/bin/env python3
"""Readable release notes for a stable LastDB release, from the PRs merged since the previous stable.

A PR is a breaking change when its body has a line `Breaking: <what changes>` (anything but
none/no/n/a). The PR template carries that line. Reads use GraphQL only (public data).
Release publication adds the notes to the release body; the "Stable release notes" workflow
prints them for a chosen range without editing a release.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys

from nightly_plan import _capture

OWNER, REPO, TAP_REPO = "EdgeVector", "lastdb", "homebrew-lastdb"
START, END = "<!-- lastdb-notes:start -->", "<!-- lastdb-notes:end -->"
MAX_COMMITS = 1000
PAGE = 50
BREAKING = re.compile(r"^[ \t>*-]*breaking:[ \t]*(.*?)[ \t]*$", re.I | re.M)
NONE = {"", "none", "no", "n/a", "na", "-", "false", "<what changes for users or apps, or none>"}
FIX = re.compile(r"^(fix(es|ed)?|bugfix|hotfix)\b|^[a-z]+(\([^)]*\))?!?: *fix\b", re.I)
CHORE = re.compile(r"^(chore|ci|deps?|docs?|refactor|build|style|perf)(\([^)]*\))?!?:", re.I)
MARKER = re.compile(r"<!-- lastdb-stable:v1 source=([0-9a-f]{40}) version=(\d+\.\d+\.\d+) -->")

RELEASES = """query($o:String!,$r:String!){repository(owner:$o,name:$r){
  releases(first:100,orderBy:{field:CREATED_AT,direction:DESC}){nodes{tagName isDraft isPrerelease description}}}}"""
HISTORY = """query($o:String!,$r:String!,$oid:GitObjectID!,$after:String){repository(owner:$o,name:$r){
  object(oid:$oid){... on Commit{history(first:%d,after:$after){pageInfo{hasNextPage endCursor}
  nodes{oid messageHeadline associatedPullRequests(first:2){nodes{number title url body mergedAt
  labels(first:20){nodes{name}}}}}}}}}}""" % PAGE


def graphql(query, **variables):
    body = json.dumps({"query": query, "variables": variables}).encode()
    reply = json.loads(_capture(["gh", "api", "graphql", "--input", "-"], body, timeout=60))
    if reply.get("errors"):
        raise RuntimeError("GitHub GraphQL error: " + json.dumps(reply["errors"])[:300])
    return reply["data"]["repository"]


def published_stables():
    """(version tuple, source, tag, finalized) of each tap release, newest first."""
    rows = graphql(RELEASES, o=OWNER, r=TAP_REPO)["releases"]["nodes"]
    result = []
    for row in rows:
        match = MARKER.search(row.get("description") or "")
        if match and not row["isDraft"]:
            result.append((tuple(map(int, match[2].split("."))), match[1], row["tagName"],
                           not row["isPrerelease"]))
    return result


def previous_stable(version):
    """The newest finalized stable below `version`: what a stable user runs now."""
    below = [row for row in published_stables() if row[3] and row[0] < tuple(map(int, version.split(".")))]
    return max(below, default=None)


def breaking_text(body):
    for match in BREAKING.finditer(body or ""):
        text = match[1].strip()
        if text.lower().rstrip(".") not in NONE:
            return text
    return None


def merged_prs(source, previous_source):
    """Merged PRs on the path from `source` back to (not including) `previous_source`, newest first."""
    seen, found, after, count = set(), [], None, 0
    while count < MAX_COMMITS:
        page = graphql(HISTORY, o=OWNER, r=REPO, oid=source, after=after)["object"]["history"]
        for commit in page["nodes"]:
            count += 1
            if commit["oid"] == previous_source:
                return found
            pulls = [p for p in commit["associatedPullRequests"]["nodes"] if p["mergedAt"]]
            pull = pulls[0] if pulls else {"number": 0, "title": commit["messageHeadline"], "url": "",
                                           "body": "", "labels": {"nodes": []}}
            if pull["number"] not in seen or not pull["number"]:
                seen.add(pull["number"])
                found.append(pull)
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    if previous_source:
        raise RuntimeError(f"The previous stable source was not found in the last {count} commits")
    return found


def classify(pull):
    labels = {row["name"] for row in pull["labels"]["nodes"]}
    title = pull["title"]
    if breaking_text(pull["body"]):
        return "breaking"
    if "bug" in labels or FIX.search(title):
        return "fixes"
    if CHORE.search(title) or labels & {"dependencies", "github_actions"}:
        return "maintenance"
    return "new"


def line(pull, note=None):
    ref = f"[#{pull['number']}]({pull['url']})" if pull["number"] else "direct commit"
    text = re.sub(r"\s*\(#\d+\)$", "", pull["title"]).strip()
    return f"- {text} ({ref})" + (f"\n  - {note}" if note else "")


def render(pulls, version, previous_version):
    groups = {"breaking": [], "new": [], "fixes": [], "maintenance": []}
    for pull in pulls:
        kind = classify(pull)
        groups[kind].append(line(pull, breaking_text(pull["body"]) if kind == "breaking" else None))
    since = f"since {previous_version}" if previous_version else "(first stable release with notes)"
    out = [f"## What changed in {version}", "", f"Merged pull requests {since}.", ""]
    for key, title in (("breaking", "Breaking changes"), ("new", "New"), ("fixes", "Fixes"),
                       ("maintenance", "Maintenance")):
        if groups[key]:
            out += [f"### {title}", "", *groups[key], ""]
        elif key != "maintenance":
            out += [f"### {title}", "", "None.", ""]
    return "\n".join(out).rstrip() + "\n"


def notes_for(version, source):
    previous = previous_stable(version)
    pulls = merged_prs(source, previous[1] if previous else None)
    return render(pulls, version, ".".join(map(str, previous[0])) if previous else None), previous


def put_in_body(body, notes):
    """Insert or replace the notes block, right after the publisher marker line."""
    block = f"{START}\n{notes.rstrip()}\n{END}"
    if START in body and END in body:
        return re.sub(re.escape(START) + ".*?" + re.escape(END), lambda _: block, body, flags=re.S)
    head, _, rest = body.partition("\n")
    return f"{head}\n\n{block}\n{rest}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--to-tag", help="stable tag to describe, for example v0.23.101")
    parser.add_argument("--latest-tag", action="store_true", help="print the newest finalized stable tag and exit")
    parser.add_argument("--from-tag", help="previous stable tag; default: the newest finalized stable below it")
    args = parser.parse_args()
    rows = {row[2]: row for row in published_stables()}
    if args.latest_tag:
        print(max(row for row in rows.values() if row[3])[2])
        return
    if not args.to_tag:
        parser.error("--to-tag is required")
    target = rows.get(args.to_tag)
    if target is None:
        raise SystemExit(f"{args.to_tag} is not a stable release with a publisher marker")
    version = ".".join(map(str, target[0]))
    if args.from_tag:
        base = rows.get(args.from_tag)
        if base is None:
            raise SystemExit(f"{args.from_tag} is not a stable release with a publisher marker")
        text = render(merged_prs(target[1], base[1]), version, ".".join(map(str, base[0])))
    else:
        text, _ = notes_for(version, target[1])
    sys.stdout.write(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as stream:
            stream.write(text)


if __name__ == "__main__":
    main()
