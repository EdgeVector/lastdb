"""Old-client writes against a previous nightly, skipped when the strict contract breaks them.

The home-copy proof seeds the previous nightly through `/api/apps/declare-schema`, then copies
that home onto the build under test. A nightly whose API is below the candidate's
`api_version` still requires `alternates` on that body, and this contract no longer sends it.
That break is on purpose, so those writes are not a required-gate failure. A nightly on this
API still runs every write and every assertion.
"""
import json
from pathlib import Path

SURFACE = Path(__file__).resolve().parents[2] / "contracts" / "snapshots" / "lastdb-api-surface.json"


def candidate_api():
    """The api_version of the contract under test."""
    return json.loads(SURFACE.read_text())["api_version"]


def strict_break(previous_api):
    """The log line when `previous_api` is an older contract, else None.

    Same-version and newer nightlies return None so their writes stay required.
    """
    candidate = candidate_api()
    if isinstance(previous_api, int) and previous_api < candidate:
        return (f"previous nightly speaks API {previous_api} < {candidate}; "
                "strict contract intentionally breaks old clients")
    return None


def seed_and_copy(source, target, args, previous, media, files, work):
    """Seed the previous nightly and copy it, or skip when `strict_break` applies.

    Returns the summary line and whether the old-client cloud start should still run.
    """
    import home_copy_proof as proof
    from record_runs import require

    reason = strict_break(source.api_version)
    if reason is not None:
        print(reason, flush=True)
        return reason + "\n", False
    records = proof.seed(source, media)
    extra = proof.seed_extra(source, media)
    records += extra
    print(f"1. the source ({previous['version']}, API {source.api_version}) holds {records} records", flush=True)
    target.start()
    first = proof.copy(args.cli, source, target, "copy", files, work / "copy.json")
    require(first["records_copied"] == records, f"copied {first['records_copied']} of {records}")
    check = proof.copy(args.cli, source, target, "verify", files, work / "verify.json")
    extra_seen = proof.check_extra(source, target)
    print(f"1b. the second owned database {proof.EXTRA!r} on the target equals the source: {json.dumps(extra_seen)}",
          flush=True)
    again = proof.copy(args.cli, source, target, "copy", files, work / "again.json")
    require(again["records_copied"] == 0, "a second copy wrote records")
    target.stop()
    target.start()
    proof.copy(args.cli, source, target, "verify", files, work / "verify2.json")
    proof.check_extra(source, target)
    line = (f"Home copy from {previous['version']} (API {first['source_api']}) to the build under test "
            f"(API {first['target_api']}): {records} records in {len(first['schemas'])} schemas, copied in "
            f"{first['seconds']} s ({first.get('records_per_second')} records/s), including the owned database {proof.EXTRA!r} "
            f"({extra} records, schemas and sample values equal). Verify equal, second copy wrote "
            f"nothing, equal after a restart ({check['seconds']} s to verify).\n")
    print(line, flush=True)
    return line, True
