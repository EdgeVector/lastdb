"""Eligibility and manifest rules for the active app fleet, before any install."""

import json
from pathlib import Path

POLICY = Path(__file__).with_name("installed_apps_covered.json")


def excluded_apps():
    """Retirements and deliberate pauses are policy data, not runnable inactive apps."""
    excluded = json.loads(POLICY.read_text())["excluded"]
    if not isinstance(excluded, dict) or any(not isinstance(reason, str) or not reason for reason in excluded.values()):
        raise ValueError("app fleet exclusions must map app ids to explicit reasons")
    return excluded


def exclusion_arguments():
    """Let native resolution enforce the policy for every historical/transitive selection."""
    return [part for app in sorted(excluded_apps()) for part in ("--exclude-app", app)]


def requirements_problem(value):
    if not isinstance(value, dict):
        return "dependencies must be an npm range object, including {} when empty"
    if any(not isinstance(app, str) or not app or not isinstance(version, str) or not version.strip()
           for app, version in value.items()):
        return "dependencies must map app ids to nonempty npm range strings"
    return None


def select(found):
    """Never install excluded roots or an active root requiring an excluded app."""
    excluded = excluded_apps()
    active, skipped, problems = {}, {}, []
    for app, (source, entry) in found.items():
        if app in excluded:
            skipped[app] = {"list": source, "reason": excluded[app]}
            continue
        active[app] = (source, entry)
        value = entry.get("dependencies")
        problem = requirements_problem(value)
        if problem:
            problems.append(f"{app}: signed listing {problem}")
        dependencies = value.keys() if isinstance(value, dict) else value if isinstance(value, list) else []
        blocked = sorted(set(dependencies) & excluded.keys())
        if blocked:
            problems.append(f"{app}: requires excluded app(s): {', '.join(blocked)}")
    return active, skipped, problems


def manifest_problem(app, manifest, listing):
    """The installed source and its signed declaration must retain the same map."""
    dependencies = manifest.get("dependencies")
    problem = requirements_problem(dependencies)
    if problem:
        return f"{app}: source manifest {problem}"
    if dependencies != listing.get("dependencies"):
        return f"{app}: source and signed dependency maps differ"
    return None
