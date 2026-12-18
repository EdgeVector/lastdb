"""The home-copy proof's copy step: `lastdb home` for a strict source, the one-time script for a pre-strict one.

The proof seeds the pinned nightly, then copies that home onto the build under test. A strict source
(API `STRICT_API` or later) is read by the build's own `lastdb home`. A pre-strict source (the owner's
format-16 build, API 55) cannot be read by the strict `lastdb home`; the owner moves it with
`scripts/one-time/strict_move.py`, so that is what this step runs, with the same assertions: every record
copied, verify equal, a second copy writes nothing, equal after a restart of the target. The apps folder
step of that script runs on a synthetic apps folder and its result must be what a strict CLI reads.
A skip is never a pass: a source that neither path can copy fails the proof.
"""
import json
import os
from pathlib import Path
import subprocess
import sys

ONE_TIME = Path(__file__).resolve().parents[1] / "one-time"
sys.path.insert(0, str(ONE_TIME))
import strict_move  # noqa: E402
import strict_move_apps  # noqa: E402
import strict_move_reads  # noqa: E402

STRICT_API = strict_move.STRICT_API
# Synthetic values in the shapes the strict CLI checks (account [A-Za-z0-9_-]{1,64}, prefix 32 lowercase hex).
ACCOUNT, PREFIX, OTHER_PREFIX = "proofaccount01", "0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"


def pre_strict(node):
    """A build of the old protocol. The owner API was reset to 1 on 2026-12-15, so a low number
    alone does not mean pre-strict: a unified build serves its versioned owner routes."""
    if not isinstance(node.api_version, int):
        return False
    return not strict_move_reads.unified(node.socket, {"api_version": node.api_version})


def old_declare_form(node, schema):
    """A pre-strict node takes the old list form (`schema_type`, a `fields` list and per-member maps such as
    `field_types`) and requires `record_keys.alternates`; the strict contract sends a `fields` map and neither."""
    if not pre_strict(node):
        return schema
    from previous_build import old_list_form
    old = old_list_form(schema)
    return {**old, "record_keys": {**old["record_keys"], "alternates": {}}}


def one_time_copy(source, target, mode, files, report):
    """`strict_move.py <mode>` from the pre-strict source to the target, as the owner runs it."""
    command = [sys.executable, str(ONE_TIME / "strict_move.py"), mode, "--source-socket", str(source.socket),
               "--target-socket", str(target.socket), "--report", str(report)]
    if mode == "copy":
        command += ["--files-dir", str(files), "--id-map", str(report.with_name(report.stem + ".id-map.json"))]
    done = subprocess.run(command, capture_output=True, text=True, timeout=3000)
    print(done.stdout, done.stderr, flush=True)
    from record_runs import require
    require(done.returncode == 0, f"strict_move.py {mode} exited {done.returncode}")
    return json.loads(report.read_text())


def prove_apps_step(work):
    """The apps step drops an account-only private-list key that a per-app key repeats, keeps the old file, and stops
    without a change when an account-only key has no twin. The result is in the form the strict CLI reads."""
    from record_runs import require

    def run(root, *extra):
        done = subprocess.run([sys.executable, str(ONE_TIME / "strict_move.py"), "apps", "--apps-root", str(root), *extra],
                              capture_output=True, text=True, timeout=60)
        print(done.stdout, done.stderr, flush=True)
        return done.returncode

    def place(root, lists):
        root.mkdir(mode=0o700, parents=True)
        path = root / strict_move_apps.PRIVATE_LISTS
        path.write_text(json.dumps({"version": 1, "lists": lists}))
        os.chmod(path, 0o600)
        return path

    twin = place(work / "apps-twin", {f"prod:{ACCOUNT}": PREFIX, f"prod:{ACCOUNT}:remote": PREFIX})
    before = twin.read_bytes()
    require(run(twin.parent, "--check") == 0 and twin.read_bytes() == before, "apps --check changed the file")
    require(run(twin.parent) == 0, "apps refused a file whose account-only key has a per-app twin")
    stored = json.loads(twin.read_text())
    require(stored == {"version": 1, "lists": {f"prod:{ACCOUNT}:remote": PREFIX}}, f"apps left {stored!r}")
    require(all(len(k.split(":")) == 3 for k in stored["lists"]), "a key the strict CLI refuses is left")
    require(os.stat(twin).st_mode & 0o777 == 0o600, "the tidied file is not 0600")
    kept = twin.parent / strict_move_apps.PRIVATE_LISTS_KEPT
    require(kept.read_bytes() == before and os.stat(kept).st_mode & 0o777 == 0o600, "the old file was not kept, 0600")
    require(run(twin.parent) == 0 and json.loads(twin.read_text()) == stored, "a second apps run changed the file")

    lone = place(work / "apps-lone", {f"prod:{ACCOUNT}": OTHER_PREFIX, f"prod:{ACCOUNT}:remote": PREFIX})
    before = lone.read_bytes()
    require(run(lone.parent) == 1 and lone.read_bytes() == before, "apps changed a file whose account-only key has no twin")
    require(not (lone.parent / strict_move_apps.PRIVATE_LISTS_KEPT).exists(), "apps kept a copy of a file it did not change")
    return ("The apps step of the one-time script: an account-only private-list key with a per-app twin is dropped "
            "(old file kept, 0600, a second run writes nothing); one with no twin stops the step with the file unchanged.\n")


def seed_and_copy(source, target, args, previous, media, files, work):
    """Seed the pinned nightly and copy it onto the build under test. Returns the summary line and whether the
    old-client cloud start should still run."""
    import home_copy_proof as proof
    from record_runs import require

    old = pre_strict(source)
    if old:
        def copy(mode, report):
            return one_time_copy(source, target, mode, files, report)
        how = "scripts/one-time/strict_move.py"
    else:
        def copy(mode, report):
            return proof.copy(args.cli, source, target, mode, files, report)
        how = "lastdb home"
    records = proof.seed(source, media)
    extra = proof.seed_extra(source, media)
    records += extra
    print(f"1. the source ({previous['version']}, API {source.api_version}) holds {records} records; copy with {how}", flush=True)
    target.start()
    first = copy("copy", work / "copy.json")
    require(first["records_copied"] == records, f"copied {first['records_copied']} of {records}")
    require(not first.get("problems"), f"the copy reported problems: {first.get('problems')}")
    check = copy("verify", work / "verify.json")
    require(not check.get("problems"), f"verify reported problems: {check.get('problems')}")
    extra_seen = proof.check_extra(source, target)
    print(f"1b. the second owned database {proof.EXTRA!r} on the target equals the source: {json.dumps(extra_seen)}",
          flush=True)
    again = copy("copy", work / "again.json")
    require(again["records_copied"] == 0, "a second copy wrote records")
    target.stop()
    target.start()
    copy("verify", work / "verify2.json")
    proof.check_extra(source, target)
    line = (f"Home copy with {how} from {previous['version']} (API {first['source_api']}) to the build under test "
            f"(API {first['target_api']}): {records} records in {len(first['schemas'])} schemas, copied in "
            f"{first['seconds']} s ({first.get('records_per_second')} records/s), including the owned database {proof.EXTRA!r} "
            f"({extra} records, schemas and sample values equal). Verify equal, second copy wrote "
            f"nothing, equal after a restart ({check['seconds']} s to verify).\n")
    if old:
        line += prove_apps_step(work)
    print(line, flush=True)
    # The old-client cloud start drives the source with the strict client; a pre-strict source cannot answer it.
    return line, not old
