#!/usr/bin/env python3
"""An outside developer's first hour on the stable release, run on a clean Mac.

Install from the public Homebrew tap, run `lastdb setup`, then follow the commands of
docs/develop-app.md as written: create the starter, install its dependencies, start a dev
session, install the app, run the round trip, run `dev check`, and run the publish dry run
against a Git checkout with an HTTPS origin, then the documented publish check against PROD,
which must stop at the `account` stage (no account is created and nothing is sent). Each step asserts its real output.
Stdlib only. Run it on a runner that has Homebrew, Python 3 and Bun and no LastDB.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

GUIDE = Path(__file__).resolve().parents[2] / "docs/develop-app.md"
APP = "notes-demo"
ORIGIN = "https://github.com/example/notes-demo.git"
TAP_FORMULA = "edgevector/lastdb/lastdb"
steps = []


def run(argv, cwd=None, expected=0, timeout=900, env=None):
    # Output goes to files, not pipes: `lastdb dev up` leaves a daemon that would hold a pipe open.
    with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
        result = subprocess.run(argv, cwd=cwd, text=True, stdout=out, stderr=err, timeout=timeout, env=env)
        out.seek(0)
        err.seek(0)
        stdout, stderr = out.read(), err.read()
    if result.returncode != expected:
        raise RuntimeError(f"{' '.join(argv)} exited {result.returncode}, expected {expected}\n"
                           f"stdout: {stdout[-3000:]}\nstderr: {stderr[-3000:]}")
    return stdout.strip()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def step(name, detail):
    print(f"PASS {name}: {detail}", flush=True)
    steps.append(f"- {name}: {detail}")


def guide_commands(heading, index=0):
    """The lines of one fenced sh block under a heading of the guide, joined across `\\` breaks."""
    section = GUIDE.read_text().split(heading + "\n", 1)[1].split("\n##", 1)[0]
    blocks = re.findall(r"^[ \t]*```sh\n(.*?)^[ \t]*```$", section, re.M | re.S)
    lines = re.sub(r"\\\n\s*", " ", "\n".join(re.sub(r"^[ \t]+", "", b, flags=re.M) for b in blocks[index:index + 1]))
    return [line for line in lines.splitlines() if line.strip()]


def guide_line(heading, needle):
    """The one command line of a heading's sh blocks that holds `needle`."""
    found = [line for index in range(8) for line in guide_commands(heading, index) if needle in line]
    require(len(found) == 1, f"the guide has {len(found)} commands with {needle!r}, expected one")
    return found[0]


def install_and_setup(expected_version):
    run(["brew", "install", TAP_FORMULA], timeout=900)
    formula = json.loads(run(["brew", "info", "--json=v2", TAP_FORMULA]))["formulae"][0]
    version = formula["versions"]["stable"]
    require(not expected_version or version == expected_version, f"the tap serves {version}, expected {expected_version}")
    reported = run(["lastdb", "--version"])
    require(version in reported, f"`lastdb --version` printed {reported!r}, not {version}")
    step("brew install", f"{TAP_FORMULA} {version}")
    setup = json.loads(run(["lastdb", "setup", "--non-interactive", "--json"], timeout=600))
    require(setup.get("ready") is True and setup["database"]["state"] == "ready",
            f"lastdb setup is not ready: {json.dumps(setup)[:1500]}")
    daemon = json.loads(run(["lastdb", "status", "--json"]))["daemon_build"]
    require(daemon == version, f"the running daemon is build {daemon}, not {version}")
    step("lastdb setup", f"ready: true, running daemon build {daemon}")
    return version


def quickstart(workdir):
    cwd = workdir
    outputs = []
    for line in guide_commands("## Create an app and write a record"):
        if line.startswith("cd "):
            cwd = cwd / line[3:].strip()
            continue
        out = run(["bash", "-eu", "-o", "pipefail", "-c", line], cwd=cwd)
        outputs.append((line, out))
        print(f"$ {line}\n{out[-600:]}", flush=True)
    source = workdir / APP
    require(cwd == source and (source / "lastdb-app.json").is_file(), "the starter was not created")
    require((source / "bun.lock").is_file(), "bun install wrote no bun.lock")
    step("dev init and bun install", f"{APP}/lastdb-app.json and bun.lock exist")
    require(any(line.startswith("lastdb dev up") for line, _ in outputs), "the guide has no `lastdb dev up` step")
    step("dev up", "session started")
    roundtrip = outputs[-1]
    require(roundtrip[0].startswith("lastdb dev exec --as-app") and roundtrip[1].splitlines()[-1] == "Hello LastDB",
            f"the round trip printed {roundtrip[1][-400:]!r}, not 'Hello LastDB'")
    step("dev install and round trip", "the app printed exactly `Hello LastDB`")
    return source


def check_and_preview(source):
    report = json.loads(run(["lastdb", "dev", "check", "--json"], cwd=source))
    require(report.get("ok") is True, f"dev check failed: {json.dumps(report)[:1500]}")
    step("dev check", "ok: true")
    git = ["git", "-c", "user.name=Outside Developer", "-c", "user.email=dev@example.invalid"]
    run(["git", "init", "-q", "-b", "main"], cwd=source)
    run([*git, "add", "-A"], cwd=source)
    run([*git, "commit", "-q", "-m", "First commit"], cwd=source)
    run(["git", "remote", "add", "origin", ORIGIN], cwd=source)
    head = run(["git", "rev-parse", "HEAD"], cwd=source)
    publish = [line for line in guide_commands("## Publish a release") if "--dry-run" in line]
    require(len(publish) == 1, "the guide has no single publish dry-run command")
    out = run(["bash", "-eu", "-o", "pipefail", "-c", publish[0]], cwd=source)
    result = json.loads(out)
    require(result.get("ok") is True and result["listing"]["sha"] == head,
            f"the dry run did not name the commit {head}: {out[:1500]}")
    require(result["listing"].get("app_id") == APP or APP in json.dumps(result["listing"]),
            "the dry run listing does not name the app")
    step("app publish --dry-run", f"ok: true, listing names commit {head[:12]}")
    check_prod_publish(source)


def check_prod_publish(source):
    """The documented `app publish --check`, aimed at PROD from a home that has no account.

    No account is made and nothing is sent. Every local stage passes. The `account` stage is
    the first and only failure: that is the gate an outside developer meets before signing up.
    """
    line = guide_line("## Publish a release", "app publish --manifest lastdb-app.json --channel next --check") + " --env prod"
    out = run(["bash", "-eu", "-o", "pipefail", "-c", line], cwd=source, expected=1)
    report = json.loads(out)
    stages = {check["name"]: check for check in report["checks"]}
    failed = sorted(name for name, check in stages.items() if check["status"] == "fail")
    require(report.get("ok") is False and report.get("sent") is False and failed == ["account"],
            f"the PROD publish check should stop only at `account`; failed: {failed}: {out[:1500]}")
    passed = sorted(name for name, check in stages.items() if check["status"] == "pass")
    for name in ("registry_target", "publisher_key", "signature", "source_tarball"):
        require(name in passed, f"the PROD publish check did not pass `{name}`: {out[:1500]}")
    step("app publish --check --env prod", f"passed {', '.join(passed)}; stopped at account: "
         f"{stages['account']['detail'][:120]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--expect-version", default="", help="the stable version the tap must serve")
    args = parser.parse_args()
    require(os.environ.get("GITHUB_ACTIONS") == "true", "Run this on a clean runner in GitHub Actions.")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    failure = None
    workdir = Path(tempfile.mkdtemp(prefix="first-hour-", dir=os.environ.get("RUNNER_TEMP")))
    try:
        version = install_and_setup(args.expect_version)
        source = quickstart(workdir)
        check_and_preview(source)
    except Exception as error:  # noqa: BLE001 printed with its evidence, then the exit status is set
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
    finally:
        if (workdir / APP).is_dir():
            subprocess.run(["lastdb", "dev", "down", "--delete"], cwd=workdir / APP, check=False, timeout=300)
    if summary:
        with open(summary, "a") as stream:
            stream.write("## The first hour of an outside developer on the stable release\n"
                         + "\n".join(steps) + (f"\n\nFAILED: {failure}\n" if failure else "\n"))
    if failure:
        raise SystemExit(1)
    print(f"First hour passed on stable {version}")


if __name__ == "__main__":
    main()
