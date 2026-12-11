"""Run each example app in `examples/` the way its README says, with the real CLI, on isolated nodes.

Each example pins `@lastdb/app-sdk`. When npm does not serve that version yet (the pull request that
raises the SDK, and main until the SDK release publishes it), the example installs the SDK of this
checkout, packed at the same version, so the proof covers the SDK the examples are written against.

For every example: `lastdb dev up`, `lastdb dev install`, the app's own round trip, `lastdb dev check`
and `lastdb app publish --dry-run` on a clean git checkout of the example. The shared list also needs
a People checkout for the `org` preset (`--people-source`). Without it the shared list is skipped: LastDB's
CI checks out no app repository, and the People repository runs this script with its own checkout.
"""

import argparse
import functools
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"
SDK = EXAMPLES.parent / "lastdb_app_sdk"
SDK_NAME = "@lastdb/app-sdk"
ORIGIN = "https://github.com/example/{}.git"


def run(directory, *argv, expected=0, timeout=600):
    result = subprocess.run(argv, cwd=directory, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if (expected == 0) != (result.returncode == 0):
        raise RuntimeError(f"{' '.join(argv)} exited {result.returncode}, expected {expected}:\n{result.stdout}\n{result.stderr}")
    return result.stdout.strip(), result.stderr.strip()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


@functools.cache
def sdk_tarball(base, pin):
    """None when npm serves `pin`. Otherwise the SDK of this checkout packed into `base`; its version must be `pin`."""
    published = subprocess.run(["npm", "view", f"{SDK_NAME}@{pin}", "version"], text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=120)
    if published.returncode == 0 and published.stdout.strip() == pin:
        return None
    local = json.loads((SDK / "package.json").read_text())["version"]
    require(local == pin, f"the examples pin {SDK_NAME} {pin}, npm does not serve it, and this checkout's SDK is {local}")
    run(SDK, "npm", "ci", "--no-audit", "--no-fund")
    packed = run(SDK, "npm", "pack", "--pack-destination", str(base))[0].splitlines()[-1]
    print(f"{SDK_NAME} {pin} is not on npm yet: the examples install the SDK of this checkout", flush=True)
    return base / packed


def use_unpublished_sdk(base, source):
    """Point the example at the packed SDK of this checkout when npm does not serve its pin, and lock it."""
    package = json.loads((source / "package.json").read_text())
    tarball = sdk_tarball(base, package["dependencies"][SDK_NAME])
    if tarball is None:
        return
    package["dependencies"][SDK_NAME] = f"file:{tarball}"
    (source / "package.json").write_text(json.dumps(package, indent=2) + "\n")
    (source / "bun.lock").unlink()
    run(source, "bun", "install")


def checkout(base, name):
    """A clean git checkout of one example, with the HTTPS origin that publishing needs."""
    source = base / name
    shutil.copytree(EXAMPLES / name, source, ignore=shutil.ignore_patterns("node_modules"))
    use_unpublished_sdk(base, source)
    run(source, "git", "init", "-q")
    run(source, "git", "remote", "add", "origin", ORIGIN.format(manifest_id(source)))
    run(source, "git", "add", ".")
    run(source, "git", "-c", "user.name=LastDB CI", "-c", "user.email=ci@example.invalid", "commit", "-qm", "Example")
    return source, run(source, "git", "rev-parse", "HEAD")[0]


def manifest_id(source):
    return json.loads((source / "lastdb-app.json").read_text())["app_id"]


def verify_manifest(source, revision):
    """`dev check` runs the manifest's prepare, install and probe steps. The dry run validates the listing."""
    checked = json.loads(run(source, "lastdb", "dev", "check", "--json")[0])
    require(checked.get("ok"), f"dev check failed: {checked}")
    report = json.loads(run(source, "lastdb", "dev", "exec", "owner", "--", "lastdb", "app", "publish",
                            "--manifest", "lastdb-app.json", "--channel", "next", "--dry-run", "--json")[0])
    require(report["ok"] and report["listing"]["sha"] == revision, f"the dry run named another source: {report}")
    require(report["install"]["links"][0]["command"] == manifest_id(source), "the dry run lost the launcher")


def notes_with_files(base):
    source, revision = checkout(base, "notes-with-files")
    app = manifest_id(source)
    run(source, "bun", "install", "--frozen-lockfile")
    try:
        run(source, "lastdb", "dev", "up")
        run(source, "lastdb", "dev", "install", "owner", ".")
        out, _ = run(source, "lastdb", "dev", "exec", "--as-app", app, "owner", "--", f"./bin/{app}", "roundtrip")
        print(out)
        require(out.endswith("notes-with-files round trip ok"), "the notes round trip did not finish")
        for expected in ("wrote 4 notes in one request", "tag ideas-", "same SHA-256"):
            require(expected in out, f"the round trip did not report: {expected}")
        # The same commands from the README, one at a time: add with a file, list, download.
        sample = base / "sample.txt"
        sample.write_text("hello from the README\n")
        cli = ["lastdb", "dev", "exec", "--as-app", app, "owner", "--", f"./bin/{app}"]
        key = run(source, *cli, "add", "readme-notebook", "First note", "--tag", "readme", "--file", str(sample))[0]
        notebook, note = key.split("/", 1)
        require("[file sample.txt, 22 bytes]" in run(source, *cli, "list", notebook)[0], "list did not show the file")
        require(note in run(source, *cli, "tagged", "readme")[0], "the tag did not find the note")
        copy = run(source, *cli, "download", notebook, note, str(base / "downloaded"))[0]
        require(Path(copy).read_bytes() == sample.read_bytes(), "the downloaded file differs")
        verify_manifest(source, revision)
    finally:
        run(source, "lastdb", "dev", "down", "--delete")
    return "notes-with-files: round trip, README commands, dev check and publish dry run passed"


def shared_list(base, people):
    source, revision = checkout(base, "shared-list")
    app = manifest_id(source)
    run(source, "bun", "install", "--frozen-lockfile")

    def person(role, *args, expected=0):
        return run(source, "lastdb", "dev", "exec", role, "--", f"./bin/{app}", *args, expected=expected)

    try:
        run(source, "lastdb", "dev", "up", "--preset", "org", "--people-source", str(people))
        run(source, "lastdb", "dev", "install", "owner", ".")
        require("write=true" in person("owner", "whoami")[0], "the owner cannot write to the shared database")
        person("owner", "declare")
        milk = person("owner", "add", "Milk")[0]
        person("owner", "add", "Eggs")
        seen = person("reader", "list", "--min", "2", "--wait", "120")[0]
        require("Milk" in seen and "Eggs" in seen, f"the reader does not see the owner's items: {seen}")
        require("write=false" in person("reader", "whoami")[0], "the reader may write")
        _, refusal = person("reader", "add", "Bread", expected=1)
        require("permission_denied" in refusal, f"the reader's write was not refused for permission: {refusal}")
        person("writer", "list", "--min", "2", "--wait", "120")
        person("writer", "add", "Butter")
        require("Butter" in person("owner", "list", "--min", "3", "--wait", "120")[0], "the owner did not receive the writer's item")
        person("owner", "done", milk)
        done = person("reader", "list", "--state", "done", "--min", "1", "--wait", "120")[0]
        require("Milk" in done and "Eggs" not in done, f"the alternate key did not find only the done item: {done}")
        verify_manifest(source, revision)
    finally:
        run(source, "lastdb", "dev", "down", "--delete")
    return "shared-list: owner, writer and reader on one shared database, a refused read-only write, dev check and publish dry run passed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", type=Path, required=True)
    parser.add_argument("--people-source", type=Path,
                        help="People checkout for the shared list on the org preset; without it the shared list is skipped")
    args = parser.parse_args()
    cli = args.cli.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="ldb-", dir="/tmp") as temporary:
        base = Path(temporary).resolve()
        home = base / "h"
        (home / ".local/bin").mkdir(parents=True)
        (home / ".local/bin/lastdb").symlink_to(cli)
        os.environ.update(HOME=str(home), GIT_CONFIG_GLOBAL=str(home / ".gitconfig"), GIT_CONFIG_NOSYSTEM="1",
                          PATH=str(cli.parent) + os.pathsep + os.environ["PATH"])
        results = [notes_with_files(base)]
        if args.people_source:
            results.append(shared_list(base, args.people_source.resolve(strict=True)))
        else:
            results.append("shared-list: skipped (no --people-source); People's CI runs it with its own checkout")
    print("\n".join(results))


if __name__ == "__main__":
    main()
