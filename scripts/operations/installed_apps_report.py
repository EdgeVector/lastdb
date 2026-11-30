"""What the installed apps proof concludes from its rows: coverage, known failures, the report.

Two committed files hold what was accepted before:

- installed_apps_covered.json names the apps the proof covered. One of them
  not covered now fails the run.
- installed_apps_known_failures.json names failures that were accepted for one
  exact listed commit of an app, with the reason. Such a failure is reported
  and does not fail the run. It holds for that commit only: a new listed
  version of the app must pass every check. `--strict` ignores the file.
"""
import json
from pathlib import Path

from harness import append_step_summary

BASELINE = Path(__file__).with_name("installed_apps_covered.json")
KNOWN = Path(__file__).with_name("installed_apps_known_failures.json")


def load_policy(channel, strict=False):
    """The baseline of the `next` lists and the known failures. Another channel has no baseline."""
    known = {} if strict else json.loads(KNOWN.read_text())
    covered = json.loads(BASELINE.read_text())["covered"] if channel == "next" else {}
    return {"covered": covered, "known": known.get("apps", {}), "reason": known.get("reason", "")}


def coverage(rows, private, baseline):
    """Apps the baseline names that this run did not cover, each with its reason."""
    missing = {}
    for app, source in sorted(baseline.items()):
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


def split_known(rows, known):
    """Move each failure accepted for the app's exact commit out of `failures` into `known_failures`."""
    stale = []
    for app, row in sorted(rows.items()):
        accepted = set(known.get(app, {}).get(row.get("sha", ""), []))
        row["known_failures"] = [pair for pair in row["failures"] if pair[0] in accepted]
        row["failures"] = [pair for pair in row["failures"] if pair[0] not in accepted]
        seen = {pair[0] for pair in row["known_failures"]}
        stale += [f"{app}: `{name}` passes now. Remove it from `{KNOWN.name}`." for name in sorted(accepted - seen)]
    return stale


def table(rows, inactive):
    lines = ["| App | List | Version | Install | Schemas | Alternate keys read | Commands | Result |",
             "|---|---|---|---|---|---|---|---|"]
    for app, row in sorted(rows.items()):
        made = row.get("generic", {})
        mode = "not installed" if row.get("install_error") else "inactive" if app in inactive else "active"
        result = ("FAIL" if row["failures"] or row.get("install_error")
                  else f"known failures: {len(row['known_failures'])}" if row.get("known_failures") else "pass")
        lines.append(f"| {app} | {row['list']} | {row.get('version', '-')} `{row.get('sha', '')[:9]}` | "
                     f"{mode}, {row.get('install_seconds', '-')}s | {made.get('schemas', 0)} | "
                     f"{made.get('alternate_keys', 0)} | {len(row.get('commands', []))} | {result} |")
    return lines


def report(rows, problems, missing, policy, channel, seconds, inactive):
    """Write the job summary and print each failure. Returns the failures that fail the run."""
    stale = split_known(rows, policy["known"])
    failures = [f"{app}: {text}" for app, row in sorted(rows.items())
                for text in ([row["install_error"]] if row.get("install_error") else [])
                + [f"{name}: {error}" for name, error in row["failures"]]]
    failures += problems + [f"{app}: covered before, not covered now: {why}" for app, why in missing.items()]
    known = [f"{app}: {name}: {error}" for app, row in sorted(rows.items())
             for name, error in row.get("known_failures", [])]
    notes = [f"- {app}: installed inactive, so the registry ran no probe and no post_install step: {why}."
             for app, why in sorted(inactive.items()) if app in rows]
    notes += [f"- {app}: new in the list and not in the baseline. Add it to `{BASELINE.name}`."
              for app, row in sorted(rows.items())
              if policy["covered"] and app not in policy["covered"] and row.get("covered")]
    notes += [f"- {text}" for text in stale]
    lines = [f"## Installed apps on this build (PROD `{channel}` lists)", "", *table(rows, inactive),
             "", f"{len(rows)} apps, {seconds:.0f} seconds."]
    if notes:
        lines += ["", "### Notes", *notes]
    if failures:
        lines += ["", "### Failures", *(f"- {text}" for text in failures)]
    if known:
        lines += ["", f"### Known failures ({len(known)}): reported, they do not fail this run", "",
                  policy["reason"], "", *(f"- {text}" for text in known)]
    append_step_summary("\n".join(lines) + "\n")
    for text in known:
        print("KNOWN " + text, flush=True)
    for text in failures:
        print("FAIL " + text, flush=True)
    return failures
