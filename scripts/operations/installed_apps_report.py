"""What the installed apps proof concludes from its rows: coverage and the report.

installed_apps_covered.json names the apps the proof covered on its last
accepted run. One of them not covered now fails the run.
"""
import json
import os
from pathlib import Path

from harness import append_step_summary

BASELINE = Path(__file__).with_name("installed_apps_covered.json")
FORK_PRIVATE_SKIP_NOTE = (
    "Skipping private catalog coverage on external fork PR without "
    "APP_REGISTRY_PRIVATE_INDEX_PROD; verifying all public covered apps"
)


def is_fork_pr_without_private_index():
    """True only on external fork pull_request runs when private catalog secrets are withheld."""
    event_name = os.environ.get("GITHUB_EVENT_NAME", "").strip()
    is_fork_pr = os.environ.get("IS_FORK_PR", "").strip().lower() == "true"
    private_index = (
        os.environ.get("APP_PRIVATE_INDEX", "").strip()
        or os.environ.get("APP_REGISTRY_PRIVATE_INDEX_PROD", "").strip()
    )
    return event_name == "pull_request" and is_fork_pr and not private_index


def load_baseline(channel):
    """The apps of the `next` lists the proof covered before. Another channel has no baseline."""
    if channel != "next":
        return {}
    covered = json.loads(BASELINE.read_text())["covered"]
    if is_fork_pr_without_private_index():
        return {app: source for app, source in covered.items() if source == "public"}
    return covered


def coverage(rows, private, baseline):
    """Apps the baseline names that this run did not cover, each with its reason."""
    missing = {}
    skip_private = not private and is_fork_pr_without_private_index()
    for app, source in sorted(baseline.items()):
        if source == "private" and skip_private:
            continue
        row = rows.get(app)
        if row is not None and row.get("covered"):
            continue
        if row is not None:
            missing[app] = row.get("install_error") or "it was installed and no check ran"
        elif source == "private" and not private:
            missing[app] = "it is on a private list and this run has no private list address (APP_PRIVATE_INDEX)"
        else:
            missing[app] = f"it is no longer in the PROD {source} list"
    return missing


def table(rows, inactive):
    lines = ["| App | List | Version | Install | Schemas | Alternate keys read | Commands | Result |",
             "|---|---|---|---|---|---|---|---|"]
    for app, row in sorted(rows.items()):
        made = row.get("generic", {})
        mode = "not installed" if row.get("install_error") else "inactive" if app in inactive else "active"
        result = "FAIL" if row["failures"] or row.get("install_error") else "pass"
        lines.append(f"| {app} | {row['list']} | {row.get('version', '-')} `{row.get('sha', '')[:9]}` | "
                     f"{mode}, {row.get('install_seconds', '-')}s | {made.get('schemas', 0)} | "
                     f"{made.get('alternate_keys', 0)} | {len(row.get('commands', []))} | {result} |")
    return lines


def report(rows, problems, missing, baseline, channel, seconds, inactive, excluded):
    """Write the job summary and print each failure. Returns the failures."""
    failures = [f"{app}: {text}" for app, row in sorted(rows.items())
                for text in ([row["install_error"]] if row.get("install_error") else [])
                + [f"{name}: {error}" for name, error in row["failures"]]]
    failures += problems + [f"{app}: covered before, not covered now: {why}" for app, why in missing.items()]
    notes = [f"- {FORK_PRIVATE_SKIP_NOTE}."] if is_fork_pr_without_private_index() else []
    notes += [f"- {app}: installed inactive, so the registry ran no probe and no post_install step: {why}."
              for app, why in sorted(inactive.items()) if app in rows]
    notes += [f"- {app}: new in the list and not in the baseline. Add it to `{BASELINE.name}`."
              for app, row in sorted(rows.items()) if baseline and app not in baseline and row.get("covered")]
    notes += [f"- {app}: excluded before any installation or command: {entry['reason']}"
              for app, entry in sorted(excluded.items())]
    lines = [f"## Active installed apps on this build (PROD `{channel}` lists)", "", *table(rows, inactive),
             "", f"{len(rows)} apps, {seconds:.0f} seconds."]
    if notes:
        lines += ["", "### Notes", *notes]
    if failures:
        lines += ["", "### Failures", *(f"- {text}" for text in failures)]
    append_step_summary("\n".join(lines) + "\n")
    for text in failures:
        print("FAIL " + text, flush=True)
    return failures
