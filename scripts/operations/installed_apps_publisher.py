"""An installed app keeps its publisher key unless the owner accepts the new one.

Runs inside the installed apps proof, on one app it installed from the public
PROD list. No listing is published or changed. The receipt of that app in the
generated apps root is rewritten to record another publisher key, which is what
an installed app looks like after the publisher key of its listing changed.
Then `lastdb app upgrade <app>` must:

1. refuse without the flag, and name the listing key and `--accept-publisher`;
2. refuse `--accept-publisher` with a key that is not the listing key;
3. accept `--accept-publisher <listing key>` and record that key in the receipt;
4. pass again with no flag.

Limit: the two keys differ because the receipt was changed, not because a
registry listing was signed by a second key.
"""
import base64
import json
import subprocess

import installed_apps_delegation as delegation

RECEIPT = "lastdb-app-install.json"
OLD_KEY = base64.b64encode(bytes([1]) * 32).decode()
WRONG_KEY = base64.b64encode(bytes([2]) * 32).decode()


def _source_public(home, app):
    """True when the app's git source is readable without source-access credentials."""
    path = home.apps / app / "current" / RECEIPT
    try:
        source = (json.loads(path.read_text()).get("listing") or {}).get("source", "")
    except (OSError, ValueError):
        return False
    if not isinstance(source, str) or not source.startswith("https://"):
        return False
    env = {**home.environment, "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_NOSYSTEM": "1"}
    try:
        result = subprocess.run(
            ["git", "-c", "credential.helper=", "ls-remote", "--quiet", source, "HEAD"],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def _pick_public_app(home, ready):
    """Return the fastest active public-list app whose git source needs no credentials."""
    skipped = []
    for _, app in sorted(ready):
        if _source_public(home, app):
            return app, skipped
        skipped.append(app)
    return None, skipped


def _upgrade(home, app, channel, name, flags, timeout):
    """One upgrade of one app. Returns (exit code, the error it reported or '')."""
    arguments = ["upgrade", app, "--env", "prod", "--channel", channel, "--accept-install", "--json", *flags]
    code, out = home.lastdb(f"{app}-publisher-{name}", arguments, timeout=timeout)
    try:
        error = str(json.loads(out)[0].get("error") or "")
    except (ValueError, IndexError, AttributeError):
        error = ""
    return code, error or home.tail(f"{app}-publisher-{name}")


def _check_upgrade_output(home, app, channel, timeout):
    """Verify human vs --json upgrade output and poll log truncation."""
    base = ["upgrade", app, "--env", "prod", "--channel", channel, "--accept-install"]
    code, out = home.lastdb(f"{app}-upgrade-human", base, timeout=timeout)
    err = home.tail(f"{app}-upgrade-human")
    if code != 0 or "is already current" not in out or '"receipt"' in out or '"receipts"' in out or err:
        return [f"human app upgrade output check failed for {app}: exit={code}, out={out[:200]}, err={err[:200]}"]
    code, out = home.lastdb(f"{app}-upgrade-json", [*base, "--json"], timeout=timeout)
    err = home.tail(f"{app}-upgrade-json")
    try:
        rows = json.loads(out)
    except ValueError:
        return [f"json app upgrade emitted invalid JSON for {app}: {out[:200]}"]
    if (
        code != 0
        or len(rows) != 1
        or rows[0].get("app") != app
        or rows[0].get("state") != "current"
        or "receipt" not in rows[0]
        or "receipts" in rows[0]
        or err
    ):
        return [f"json app upgrade output check failed for {app}: exit={code}, row={rows}, err={err[:200]}"]
    poll_dir = home.os_home / ".local/state/lastdb-app-registry"
    poll_dir.mkdir(parents=True, exist_ok=True)
    poll_err = poll_dir / "upgrade.err"
    poll_err.write_bytes(b"x" * (1024 * 1024 + 4096))
    poll = subprocess.run(
        [str(home.cli), "--data-dir", str(home.node.home), "app", *base],
        env={**home.environment, "LASTDB_APP_REGISTRY_POLL": "1"},
        stdin=subprocess.DEVNULL,
        text=True,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    if poll.returncode != 0 or poll.stdout.strip() or poll_err.stat().st_size != 0:
        return [f"poll log hygiene failed for {app}: exit={poll.returncode}, size={poll_err.stat().st_size}, out={poll.stdout[:200]}"]
    return []


def check(home, rows, channel, inactive, timeout):
    """The four steps on the fastest public-source app. Returns the problems."""
    ready = [(row["install_seconds"], app) for app, row in rows.items()
             if row["list"] == "public" and not row.get("install_error") and app not in inactive]
    if not ready:
        return ["publisher key change: no active app from the public list is installed"]
    app, skipped = _pick_public_app(home, ready)
    if app is None:
        return ["publisher key change: no active app from the public list has a publicly readable source "
                f"(skipped: {', '.join(skipped)})"]
    if skipped:
        print(f"publisher key change: skipped {', '.join(skipped)} "
              f"(source requires credentials or is unreachable); using {app}", flush=True)
    path = home.apps / app / "current" / RECEIPT
    receipt = json.loads(path.read_text())
    listed = receipt["publisher"]
    path.write_text(json.dumps({**receipt, "publisher": OLD_KEY}, indent=2))
    problems = []

    def expect(name, flags, passes, words=()):
        code, error = _upgrade(home, app, channel, name, flags, timeout)
        recorded = json.loads((home.apps / app / "current" / RECEIPT).read_text())["publisher"]
        want = listed if passes else OLD_KEY
        missing = [word for word in words if word not in error]
        if (code == 0) != passes or recorded != want or missing:
            problems.append(f"publisher key change, {app}, {name}: exit {code}, the receipt records "
                            f"{'the listing key' if recorded == listed else 'the old key'}, "
                            f"missing from the refusal: {missing}: {error[:400]}")
        return not problems

    done = (expect("no-flag", [], False, ("publisher key", listed, f"upgrade {app} --accept-publisher {listed}"))
            and expect("wrong-key", ["--accept-publisher", WRONG_KEY], False, ("--accept-publisher", WRONG_KEY, listed))
            and expect("accepted", ["--accept-publisher", listed], True)
            and expect("after", [], True))
    print(f"{app}: publisher key change: refused with no flag, refused with another key, accepted with the "
          f"listing key, next upgrade needs no flag: {'ok' if done else 'FAILED'}", flush=True)
    if done:
        problems += _check_upgrade_output(home, app, channel, timeout)
        problems += delegation.check(home, app, channel, timeout)
    return problems
