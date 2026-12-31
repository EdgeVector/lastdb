#!/usr/bin/env python3
"""A home written by the previous published build continues on the build under test, and then syncs.

Every future upgrade of an installed node is this: the home that the PREVIOUS build made and wrote
goes on with the NEW build. The other proofs start from an empty home made by the build under
test, so none of them reads a file that an older build wrote. This one does.

The previous build is the newest published, non-draft `nightly-*` release of EdgeVector/lastdb
that has `lastdb-aarch64-apple-darwin.tar.gz` and was not built from the commit under test. Apple
silicon is the supported release target, so the proof runs on a macOS arm64 runner.
Its tarball is checked against `SHA256SUMS.txt` and its binaries against the manifest. The tag,
its source commit and its version are printed and go to the job summary. Real processes only:
the two builds' `lastdbd` and `lastdb`, and the `reference_relay` built from the source under test.

1. The previous build initializes a fresh home and runs with no relay: a published build cannot do
   Direct Sync on a local relay. It writes records in three schemas (single writes, batches,
   replaces, deletes, an alternate key, a file), and the daemon stops cleanly.
   If the previous build keeps its spool in `data/disk-run/accepted-v1/`, the one manual upgrade
   step follows: its state shows nothing left to send, and the folder is moved out of the home. The
   build under test refuses a home that still has it.
2. Build under test: a daemon on the SAME home, enrolled on the local relay. It starts, publishes
   what the previous build wrote, and every record reads back equal by key and by alternate key; the
   file matches; new writes are counted once each and reach the relay.
3. Build under test: a restore from the recovery phrase into a fresh home equals the upgraded home
   key by key.
4. Build under test: after more writes a second restore equals the upgraded home as well.

A step that the previous build cannot run fails the proof. It never skips.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tarfile

_OPS = Path(__file__).resolve().parent
sys.path[:0] = [str(_OPS), str(_OPS.parent)]
from harness import append_step_summary  # noqa: E402
from personal_proof_cleanup import cleanup_owned  # noqa: E402
from existing_home_proof import join_relay, leave_relay, write_after, write_before  # noqa: E402
from personal_proof_nodes import ALPHA, MARK, Device, Relay, converged, create, delete, expect, replace, wait  # noqa: E402
from personal_proof_steps import gamma_view  # noqa: E402
from previous_build import previous_build  # noqa: E402
from record_runs import require  # noqa: E402
import upgrade_cross_format  # noqa: E402
from upgrade_stable import fetch_stable  # noqa: E402

REPOSITORY = "EdgeVector/lastdb"
TARGET = "aarch64-apple-darwin"
ASSET = f"lastdb-{TARGET}.tar.gz"
CANDIDATES = 60


def gh(*arguments):
    result = subprocess.run(["gh", *arguments], capture_output=True, text=True, check=False, timeout=600)
    require(result.returncode == 0, f"gh {' '.join(arguments[:3])} failed: {result.stderr[-800:]}")
    return result.stdout


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def listed_sums(path):
    """`SHA256SUMS.txt`: file name -> digest."""
    found = {}
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) == 2:
            found[parts[1].lstrip("*")] = parts[0]
    return found


def check_sum(folder, sums, name):
    require(name in sums, f"SHA256SUMS.txt does not list {name}")
    require(sha256(folder / name) == sums[name], f"{name} does not match SHA256SUMS.txt")


def fetch_release(work, tag, excluded=()):
    """The binaries of one published nightly, checked against its sums and its manifest.

    None when the nightly was built from a commit in `excluded`.
    """
    folder = work / tag
    folder.mkdir(mode=0o700, parents=True)
    for name in ("nightly.json", "SHA256SUMS.txt"):
        gh("release", "download", tag, "-R", REPOSITORY, "-p", name, "-D", str(folder))
    sums = listed_sums(folder / "SHA256SUMS.txt")
    check_sum(folder, sums, "nightly.json")
    manifest = json.loads((folder / "nightly.json").read_text())["platforms"][TARGET]["manifest"]
    if manifest["source_git_oid"] in excluded:
        return None
    gh("release", "download", tag, "-R", REPOSITORY, "-p", ASSET, "-D", str(folder))
    check_sum(folder, sums, ASSET)
    binaries = folder / "bin"
    binaries.mkdir(mode=0o700)
    wanted = {entry["name"]: entry for entry in manifest["binaries"]}
    with tarfile.open(folder / ASSET, "r:gz") as archive:
        for member in archive.getmembers():
            name = Path(member.name).name
            if member.isfile() and name in ("lastdb", "lastdbd"):
                (binaries / name).write_bytes(archive.extractfile(member).read())
                (binaries / name).chmod(0o755)
    for name in ("lastdb", "lastdbd"):
        require((binaries / name).is_file(), f"{ASSET} of {tag} holds no {name}")
        require(sha256(binaries / name) == wanted[name]["sha256"], f"{name} of {tag} does not match its manifest")
    return {"tag": tag, "source_git_oid": manifest["source_git_oid"], "version": manifest["version"],
            "daemon": binaries / "lastdbd", "cli": binaries / "lastdb"}


def fetch_previous(work, excluded):
    """The newest published nightly that is not the commit under test: its binaries, tag, commit and version."""
    releases = json.loads(gh("release", "list", "-R", REPOSITORY, "--limit", str(CANDIDATES),
                             "--json", "tagName,isDraft"))
    skipped = []
    for release in releases:
        tag = release["tagName"]
        if release["isDraft"] or not tag.startswith("nightly-"):
            continue
        names = {asset["name"] for asset in json.loads(gh("release", "view", tag, "-R", REPOSITORY,
                                                          "--json", "assets"))["assets"]}
        if not {ASSET, "nightly.json", "SHA256SUMS.txt"} <= names:
            skipped.append(f"{tag} (no {ASSET})")
            continue
        found = fetch_release(work, tag, excluded)
        if found is None:
            skipped.append(f"{tag} (is the commit under test)")
            continue
        return {**found, "skipped": skipped}
    raise RuntimeError(f"no published nightly of {REPOSITORY} among the newest {CANDIDATES} releases has {ASSET} "
                       f"and a commit other than the one under test; skipped: {skipped}")


def heads(device):
    state = device.spool_state()
    return state["head"], state["acked"]


def leave_old_spool(device, out):
    """The manual upgrade step: nothing is left to send in the stopped previous build, so its spool folder goes."""
    folder = device.old_spool_dir()
    if not folder.exists():
        return False
    # With no relay the previous build may never have captured a write: the folder then holds no state.
    state = device.spool_state()
    require(state is None and not (folder / "state.json").exists()
            or state is not None and state["head"] == state["acked"] and not state["pending"],
            f"the stopped previous build left a spool that is not fully sent: {state!r}")
    folder.rename(out / "previous-build-spool")
    return True


def prove(previous, devices, out, summary):
    old, upgraded, first, second = devices
    folder, source = out / "file-dir", out / "source-files"
    folder.mkdir(mode=0o700)
    source.mkdir(mode=0o700)
    state = {}

    # 1. The previous build has no relay.
    leave_relay(old)
    phrase = old.init()
    old.start()
    keys, gamma = write_before(old, folder, source, state)
    write_after(old, keys, state)
    require(old.snapshot() == state and gamma_view(old, folder) == gamma,
            "the previous build does not hold what it was given")
    old.stop()
    moved = leave_old_spool(old, out)
    print(f"1. {previous['tag']} (commit {previous['source_git_oid'][:9]}) made a home of {len(state)} records with no relay"
          + ("; its spool folder was moved out of the home (the manual upgrade step)" if moved else ""),
          flush=True)
    summary.append(f"The previous build wrote {len(state)} records in two schemas, and a third with a file and an "
                   "alternate key.")

    # 2. The build under test continues on the same home, now with the relay.
    upgraded.node.home = old.node.home
    join_relay(upgraded)
    upgraded.start()
    require(upgraded.database == old.database, "the build under test opened another database")
    wait("the upgraded home to publish what it held", upgraded.published, seconds=300)
    wait("the home to read what it held", lambda: converged((upgraded,), state))
    view = upgraded.out / "file-dir"
    view.mkdir(mode=0o700)
    require(gamma_view(upgraded, view) == gamma, "the upgraded home differs in alternate keys or file")
    before, _ = heads(upgraded)
    fresh = [f"up{n}" for n in range(6)]
    upgraded.write([create(ALPHA, key, "after") for key in fresh])
    for key in fresh:
        expect(state, ALPHA, key, "after")
    upgraded.change([replace(ALPHA, fresh[0], "after-two")])
    expect(state, ALPHA, fresh[0], "after-two")
    upgraded.change([delete(ALPHA, fresh[1])])
    state.pop((ALPHA, f"{MARK}-key-{fresh[1]}"))
    wait("the upgraded home to upload", upgraded.synced_up)
    after, acked = heads(upgraded)
    require(after == before + 8 and acked == after, f"after 8 writes the spool holds head {after}, acknowledged {acked}")
    require(upgraded.snapshot() == state, "the upgraded home does not read its old and new records")
    print(f"2. the build under test started on the same home and published it; every record read by key and alternate "
          f"key; 8 new writes took head {before} to {after}, all acknowledged", flush=True)

    # 3. A restore reads what both builds wrote.
    restore_and_compare(first, phrase, upgraded, state, gamma)
    first.stop()
    print("3. a restore from the phrase equals the upgraded home key by key", flush=True)

    # 4. More writes, and another restore.
    for key in fresh[2:5]:
        upgraded.change([replace(ALPHA, key, "tail")])
        expect(state, ALPHA, key, "tail")
    wait("the upgraded home to upload its tail", upgraded.synced_up)
    restore_and_compare(second, phrase, upgraded, state, gamma)
    print("4. after 3 more writes a second restore equals the upgraded home", flush=True)
    summary.append("The build under test continued on the home, published it to a relay, acknowledged new writes, "
                   "and two restores from the recovery phrase equal it.")


def restore_and_compare(device, phrase, upgraded, state, gamma):
    report = device.restore(phrase)
    require(report["snapshot"] is not None, f"{device.name}: the restore found no snapshot: {report!r}")
    device.start()
    wait(f"{device.name} to equal the upgraded home", lambda: converged((device,), state))
    require(device.snapshot() == upgraded.snapshot(), f"{device.name} differs from the upgraded home key by key")
    folder = device.out / "file-dir"
    folder.mkdir(mode=0o700)
    require(gamma_view(device, folder) == gamma, f"{device.name} differs in alternate keys or file")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("daemon", "cli", "relay-bin", "revision"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--previous", choices=("nightly", "stable"), default="nightly",
                        help="the previous build: the newest published nightly, or the stable release of the Homebrew tap")
    parser.add_argument("--exclude-oid", action="append", default=[],
                        help="a commit that a nightly must not be built from: the commit under test")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    previous = (fetch_stable(args.output / "previous-builds") if args.previous == "stable"
                else fetch_previous(args.output / "previous-builds", {args.revision, *args.exclude_oid}))
    print(f"previous build: {previous['tag']}, commit {previous['source_git_oid']}, version {previous['version']}"
          + (f" (skipped {previous['skipped']})" if previous["skipped"] else ""), flush=True)
    header = (f"## A home from the previous {args.previous} continues on the build under test\n"
              f"Previous build: `{previous['tag']}`, source commit `{previous['source_git_oid']}`, "
              f"version `{previous['version']}`. Build under test: `{args.revision}`.\n")
    if previous["skipped"]:
        header += f"Newer nightlies skipped: {', '.join(previous['skipped'])}.\n"
    append_step_summary(header + "\n")
    if upgrade_cross_format.needs_cross_format_refuse(Path(previous["daemon"]), Path(args.daemon)):
        summary, failure = [], None
        try:
            upgrade_cross_format.prove_cross_format(None, previous, args, summary)
        except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
            failure = error
            print(f"FAILED: {error}", file=sys.stderr)
            summary.append(f"FAILED: {error}")
        append_step_summary("\n".join(summary) + "\n")
        if failure is not None:
            raise SystemExit(1)
        return
    relay = Relay(Path(args.relay_bin), args.output)
    relay.start()
    old_args = argparse.Namespace(daemon=str(previous["daemon"]), cli=str(previous["cli"]),
                                  revision=previous["source_git_oid"])
    old = previous_build(Device("previous-build", old_args, args.output, relay))
    old.node.version_marker = previous["version"]
    upgraded = Device("upgraded-home", args, args.output, relay)
    first = Device("restored-first", args, args.output, relay)
    second = Device("restored-second", args, args.output, relay)
    devices = (old, upgraded, first, second)
    summary, failure = [], None
    try:
        prove(previous, devices, args.output, summary)
    except Exception as error:  # noqa: BLE001 the failure is printed with its evidence, then raised
        failure = error
        print(f"FAILED: {error}", file=sys.stderr)
        for device in devices:
            print(f"--- {device.name}: {device.entries()}", file=sys.stderr)
            print("\n".join(line[:400] for line in device.warnings()), file=sys.stderr)
        summary.append(f"FAILED: {error}")
    finally:
        # The upgraded node shares the home of the previous one: its root is removed first, the home last.
        cleanup_owned((second, first, upgraded, old), (relay,))
    append_step_summary("\n".join(summary) + "\n")
    if failure is not None:
        raise SystemExit(1)
    print("Upgrade proof passed", flush=True)


if __name__ == "__main__":
    main()
