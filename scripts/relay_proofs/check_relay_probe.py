#!/usr/bin/env python3
"""Check the last stdout line of relay_probe.

Usage: check_relay_probe.py STDOUT_FILE [LABEL] [--expect-streams] [--expect-blob-file BYTES]
                            [--expect-cleanup] [--expect-trim] [--expect-slow-download]

--expect-streams also requires every log.streams step to be reported;
--expect-blob-file BYTES requires the large-file blob step for that size;
--expect-cleanup requires the run to have deleted every blob it uploaded
(blobs_dropped == blobs, released_bytes == bytes_uploaded) and the read-back to
show them gone, and prints one `cleanup:` line;
--expect-trim requires the shared trim step (a reference_relay of the probe's own);
--expect-slow-download requires the slow download and the slow upload step (reference relays of
the probe's own that slow their transfers): a slow download connection was replaced and the
download continued at its offset, a store that ignores Range still gave the right file, and a slow
link paid one replacement only; an upload connection that was slow from its start was replaced and
the blob sent again, and a slow uplink paid one replacement and then none.

Fails unless the bin printed a JSON object as its last line with ok=true,
grant_end_ok=true, ended_http_status=403, nongrantee_http_status=403, the grant checks
(tampered_grant_refused, grant_without_end_refused, renew_until_ms_accepted),
forged_entry_refused=true, the admission table (every caller of ADMISSION_CALLERS tried every
operation of ADMISSION_OPERATIONS, and the relay answered HTTP 403 exactly where
`mutation_log::admit` refuses), the union of grants (every case of UNION_CASES admitted or refused
as the grants in force give, a renewal that continues the member's stream, a member's schema and
bundle entries and the retired kinds refused), upload_seconds / restore_seconds both under the limit, one download
report per blob (`blob_gets`), and a `Range` request on a presigned GET answered with HTTP 206 and
exactly the bytes asked for (`range_get`).
The limit is the `limit_seconds` the bin reports (its LASTDB_RELAY_PROBE_LIMIT_SECONDS),
else 60. Prints a one-line verdict.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

DEFAULT_LIMIT_SECONDS = 60.0
STREAMS_STEPS = [
    "streams_empty_writer",
    "streams_two_devices",
    "streams_granted_callers_list",
    "streams_head_advances",
    "streams_contiguous_head",
    "streams_nongrantee_refused",
    "streams_ended_refused",
]


def last_json(path: Path) -> dict:
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not lines:
        raise SystemExit(f"{path}: no stdout from relay_probe")
    try:
        report = json.loads(lines[-1])
    except json.JSONDecodeError as err:
        raise SystemExit(f"{path}: last stdout line is not JSON: {err}") from err
    if not isinstance(report, dict):
        raise SystemExit(f"{path}: last stdout line is not a JSON object")
    return report


def cleanup_problems(report: dict) -> list[str]:
    cleanup = report.get("cleanup")
    if not isinstance(cleanup, dict):
        return [f"cleanup is {cleanup!r}, expected the cleanup report"]
    if cleanup.get("ok") is not True:
        return [f"cleanup failed: {cleanup.get('error')}"]
    found: list[str] = []
    # The admitted `blob.put` calls of the admission table and of the grant union store blobs too.
    blobs, uploaded = report.get("blobs") or 0, report.get("bytes_uploaded") or 0
    for step in ("admission", "grant_union"):
        own = report.get(step) if isinstance(report.get(step), dict) else {}
        blobs += own.get("blobs") or 0
        uploaded += own.get("bytes") or 0
    if cleanup.get("blobs_dropped") != blobs:
        found.append(f"cleanup dropped {cleanup.get('blobs_dropped')!r} blobs, the run uploaded {blobs!r}")
    if cleanup.get("released_bytes") != uploaded:
        found.append(f"cleanup released {cleanup.get('released_bytes')!r} bytes, the run uploaded {uploaded!r}")
    for db in cleanup.get("databases") or []:
        back = db.get("readback") or {}
        listed = db.get("blobs_listed")
        if back.get("blob_list_after") != 0 or back.get("object_gone") != listed:
            found.append(f"cleanup read-back of {db.get('database_id')} is {back!r} for {listed!r} blobs")
    return found


def cleanup_line(report: dict) -> str:
    cleanup = report.get("cleanup")
    if not isinstance(cleanup, dict):
        return "cleanup: not run"
    if cleanup.get("ok") is not True:
        dropped = ", ".join(
            f"{db.get('database_id')}: dropped {db.get('blobs_dropped')} blobs ({db.get('released_bytes')} bytes)"
            for db in cleanup.get("databases") or []
        )
        return f"cleanup: FAILED: {cleanup.get('error')} [{dropped}]"
    parts = []
    for db in cleanup.get("databases") or []:
        back = db.get("readback") or {}
        parts.append(
            f"database {db.get('database_id')}: dropped {db.get('blobs_dropped')} blobs "
            f"({db.get('released_bytes')} bytes) in {db.get('drop_calls')} blob/drop calls; "
            f"read-back: blob/list lists {back.get('blob_list_after')}, "
            f"blob/get 404 for {back.get('blob_get_not_found')}, "
            f"presigned object GET refused for {back.get('object_gone')} "
            f"(answers {', '.join(back.get('object_answers') or [])}); "
            f"publisher log entries kept: {db.get('publisher_log_entries_kept')}"
        )
    total = f"{cleanup.get('blobs_dropped')} blobs, {cleanup.get('released_bytes')} bytes"
    return f"cleanup: deleted {total}. " + " | ".join(parts)


def blob_lines(report: dict) -> list[str]:
    """One `blob:` line per blob put: begin, the presigned PUT with each try, commit."""
    lines = []
    if report.get("blobs_seconds") is not None:
        lines.append(f"blob: all blobs in {report['blobs_seconds']:.3f}s")
    for put in report.get("blob_puts") or []:
        tries = "; ".join(
            f"{a.get('outcome')} after {a.get('seconds', 0):.3f}s with {a.get('sent_bytes')} bytes sent"
            + (f", replaced: {a.get('replaced')}" if a.get("replaced") else "")
            for a in put.get("attempts") or []
        )
        lines.append(
            f"blob: blob {put.get('index')}: {put.get('bytes')} bytes, begin {put.get('begin_seconds', 0):.3f}s, "
            f"put {put.get('put_seconds', 0):.3f}s [{tries or 'relay already held it'}], "
            f"commit {put.get('commit_seconds', 0):.3f}s"
        )
    return lines


def download_lines(report: dict) -> list[str]:
    """One `blob:` line per blob download: blob.get, the presigned GET with each connection."""
    lines = []
    if report.get("blob_gets_seconds") is not None:
        lines.append(f"blob: all downloads in {report['blob_gets_seconds']:.3f}s")
    for get in report.get("blob_gets") or []:
        lines.append(
            f"blob: download {get.get('index')}: {get.get('bytes')} bytes, blob.get {get.get('get_seconds', 0):.3f}s, "
            f"download {get.get('download_seconds', 0):.3f}s [{connections(get.get('attempts'))}]"
        )
    slow = report.get("slow_download")
    if isinstance(slow, dict):
        for case in SLOW_CASES:
            ran = slow.get(case) or {}
            lines.append(
                f"blob: slow download, case {case}: {ran.get('bytes')} bytes in "
                f"{ran.get('download_seconds', 0):.3f}s [{connections(ran.get('attempts'))}]"
            )
    slow_up = report.get("slow_upload")
    if isinstance(slow_up, dict):
        for case in SLOW_UPLOAD_CASES:
            tries = "; ".join(
                f"{a.get('outcome')} after {a.get('seconds', 0):.3f}s with {a.get('sent_bytes')} bytes sent"
                for a in (slow_up.get(case) or {}).get("attempts") or []
            )
            lines.append(f"blob: slow upload, case {case}: {(slow_up.get(case) or {}).get('bytes')} bytes [{tries}]")
    return lines


def connections(attempts) -> str:
    return "; ".join(
        f"{a.get('outcome')} after {a.get('seconds', 0):.3f}s with {a.get('received_bytes')} bytes from byte "
        f"{a.get('offset')}" + (f", replaced: {a.get('replaced')}" if a.get("replaced") else "")
        for a in attempts or []
    )


def download_problems(report: dict) -> list[str]:
    found: list[str] = []
    gets = report.get("blob_gets")
    if not isinstance(gets, list) or len(gets) != report.get("blobs"):
        found.append(f"blob_gets reports {len(gets) if isinstance(gets, list) else gets!r} downloads for {report.get('blobs')!r} blobs")
    elif any(not get.get("attempts") for get in gets):
        found.append("a blob download reports no connection")
    ranged = report.get("range_get")
    if not isinstance(ranged, dict):
        found.append(f"range_get is {ranged!r}, expected the answer to a Range request")
    elif (
        ranged.get("status") != 206
        or ranged.get("bytes") != ranged.get("expected_bytes")
        or ranged.get("content_range") != ranged.get("expected_content_range")
    ):
        found.append(f"a Range request on a presigned GET was not answered with HTTP 206 and the bytes asked for: {ranged!r}")
    return found


SLOW_CASES = ("replaced", "range_ignored", "slow_link")
SLOW_UPLOAD_CASES = ("replaced", "slow_link", "slow_link_remembered")


def slow_download_problems(report: dict) -> list[str]:
    slow = report.get("slow_download")
    if not isinstance(slow, dict):
        return [f"slow_download is {slow!r}, expected the slow download report"]
    found: list[str] = []
    for case in SLOW_CASES:
        attempts = (slow.get(case) or {}).get("attempts") or []
        if len(attempts) != 2 or not attempts[0].get("replaced") or attempts[1].get("replaced"):
            found.append(f"slow_download case {case}: expected one replaced connection and one that finished, got {attempts!r}")
        elif attempts[1].get("offset") != attempts[0].get("received_bytes") or not attempts[1].get("offset"):
            found.append(f"slow_download case {case}: the second connection did not continue at the offset of the first: {attempts!r}")
    up = report.get("slow_upload")
    if not isinstance(up, dict):
        return found + [f"slow_upload is {up!r}, expected the slow upload report"]
    for case in ("replaced", "slow_link"):
        attempts = (up.get(case) or {}).get("attempts") or []
        if len(attempts) != 2 or not attempts[0].get("replaced") or attempts[1].get("outcome") != "HTTP 200":
            found.append(f"slow_upload case {case}: expected one replaced connection and one answered 200, got {attempts!r}")
    attempts = (up.get("slow_link_remembered") or {}).get("attempts") or []
    if len(attempts) != 1 or attempts[0].get("replaced") or attempts[0].get("outcome") != "HTTP 200":
        found.append(f"slow_upload case slow_link_remembered: expected one connection answered 200, got {attempts!r}")
    return found


ADMISSION_CALLERS = ("owner", "read", "submit", "write", "no_grant", "ended_write", "any_read")
ADMISSION_OPERATIONS = ("read", "deposit_proposal", "deposit_direct", "blob_put", "trim", "blob_drop")


def admission_cases(report: dict) -> dict[tuple[str, str], dict]:
    admission = report.get("admission")
    cases = admission.get("cases") if isinstance(admission, dict) else None
    return {(c.get("caller"), c.get("operation")): c for c in cases or [] if isinstance(c, dict)}


def admission_problems(report: dict) -> list[str]:
    """Every caller tried every operation, and the relay answered each as `admit` said."""
    cases = admission_cases(report)
    found: list[str] = []
    for caller in ADMISSION_CALLERS:
        for operation in ADMISSION_OPERATIONS:
            case = cases.get((caller, operation))
            if case is None:
                found.append(f"admission: no case for {caller} {operation}")
            elif (case.get("http_status") == 403) == (case.get("admitted") is True):
                found.append(f"admission: {caller} {operation}: the relay disagrees with admit: {case!r}")
    return found


def admission_lines(report: dict) -> list[str]:
    """One `admission:` line per caller: what it was admitted to, and the rest (HTTP 403)."""
    cases = admission_cases(report)
    lines = []
    for caller in ADMISSION_CALLERS:
        mine = [(op, cases[(caller, op)]) for op in ADMISSION_OPERATIONS if (caller, op) in cases]
        yes = ", ".join(f"{op} (HTTP {c.get('http_status')})" for op, c in mine if c.get("admitted"))
        no = ", ".join(op for op, c in mine if not c.get("admitted"))
        lines.append(f"admission: {caller}: admitted {yes or 'nothing'}; refused with HTTP 403: {no or 'nothing'}")
    return lines


# The union of grants: (when, caller, operation) and whether the grants in force then admit it.
UNION_CASES = {
    ("before_end", "short_submit", "read"): True,
    ("before_end", "short_submit", "deposit_proposal"): True,
    ("before_end", "unioned", "read"): True,
    ("before_end", "unioned", "deposit_proposal"): True,
    ("before_end", "unioned", "blob_put"): True,
    ("after_end", "short_submit", "read"): False,
    ("after_end", "short_submit", "deposit_proposal"): False,
    ("after_end", "short_submit", "blob_put"): False,
    ("after_end", "unioned", "read"): True,
    ("after_end", "unioned", "deposit_proposal"): False,
    ("after_end", "unioned", "blob_put"): False,
    ("renewed", "short_submit", "read"): True,
    ("renewed", "short_submit", "deposit_proposal"): True,
}
UNION_TRUE = ("duplicate_batch_stored_once", "member_schema_refused", "member_bundle_refused", "retired_kinds_refused")


def union_problems(report: dict) -> list[str]:
    """Grants add up, end and are renewed, and the relay answered each call as `admit` said."""
    union = report.get("grant_union") if isinstance(report.get("grant_union"), dict) else {}
    cases = {(c.get("when"), c.get("caller"), c.get("operation")): c
             for c in union.get("cases") or [] if isinstance(c, dict)}
    found = [f"grant_union: {name}={union.get(name)!r} (expected true)" for name in UNION_TRUE if union.get(name) is not True]
    for key, admitted in UNION_CASES.items():
        case = cases.get(key)
        if case is None:
            found.append(f"grant_union: no case for {' '.join(key)}")
        elif case.get("admitted") is not admitted or (case.get("http_status") == 200) is not admitted:
            found.append(f"grant_union: {' '.join(key)}: expected admitted={admitted}: {case!r}")
    if union.get("renewed_stream_seq") != 2 or (union.get("two_device_entries") or 0) < 2:
        found.append(f"grant_union: renewed_stream_seq={union.get('renewed_stream_seq')!r} "
                     f"two_device_entries={union.get('two_device_entries')!r}")
    return found


def union_line(report: dict) -> str:
    union = report.get("grant_union") if isinstance(report.get("grant_union"), dict) else {}
    cases = [c for c in union.get("cases") or [] if isinstance(c, dict)]
    said = "; ".join(f"{when}: " + ", ".join(
        f"{c.get('caller')} {c.get('operation')} HTTP {c.get('http_status')}" for c in cases if c.get("when") == when)
        for when in ("before_end", "after_end", "renewed"))
    return f"grant_union: {len(cases)} cases answered as admit says. {said}"


TRUE_FIELDS = (
    "grant_end_ok",
    "tampered_grant_refused",
    "grant_without_end_refused",
    "renew_until_ms_accepted",
    "forged_entry_refused",
)


def problems(report: dict, expect_streams: bool, blob_file_bytes: int | None, expect_trim: bool) -> list[str]:
    found: list[str] = []
    if expect_trim and report.get("shared_trim") is not True:
        found.append(f"shared_trim is {report.get('shared_trim')!r}, expected true")
    if expect_streams and report.get("streams_steps") != STREAMS_STEPS:
        found.append(f"streams_steps is {report.get('streams_steps')!r}, expected {STREAMS_STEPS}")
    if blob_file_bytes is not None:
        blob = report.get("blob_file_stream")
        if not isinstance(blob, dict) or blob.get("bytes") != blob_file_bytes:
            found.append(f"blob_file_stream is {blob!r}, expected {blob_file_bytes} bytes")
        elif not isinstance(blob.get("sha256"), str) or len(blob["sha256"]) != 64:
            found.append("blob_file_stream has no sha256")
        elif blob.get("refused_uploads") != 3:
            found.append(
                f"blob_file_stream refused_uploads is {blob.get('refused_uploads')!r}, expected 3"
            )
    if report.get("ok") is not True:
        found.append(f"ok is {report.get('ok')!r}: {report.get('error')}")
    for key in TRUE_FIELDS:
        if report.get(key) is not True:
            found.append(f"{key} is not true")
    for key in ("ended_http_status", "nongrantee_http_status"):
        if report.get(key) != 403:
            found.append(f"{key} is {report.get(key)!r}, expected 403")
    limit = report.get("limit_seconds", DEFAULT_LIMIT_SECONDS)
    if not isinstance(limit, (int, float)) or isinstance(limit, bool) or limit <= 0:
        found.append(f"limit_seconds is {limit!r}, expected a positive number")
        limit = DEFAULT_LIMIT_SECONDS
    for key in ("upload_seconds", "restore_seconds"):
        value = report.get(key)
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            found.append(f"{key} is missing or not a number")
        elif value >= limit:
            found.append(f"{key}={value:.3f} is not under {limit:g}s")
    return found


def main() -> int:
    argv = sys.argv[1:]
    expect_streams = "--expect-streams" in argv
    expect_cleanup = "--expect-cleanup" in argv
    expect_trim = "--expect-trim" in argv
    expect_slow_download = "--expect-slow-download" in argv
    flags = ("--expect-streams", "--expect-cleanup", "--expect-trim", "--expect-slow-download")
    argv = [a for a in argv if a not in flags]
    blob_file_bytes = None
    if "--expect-blob-file" in argv:
        at = argv.index("--expect-blob-file")
        blob_file_bytes = int(argv[at + 1])
        del argv[at : at + 2]
    if not argv:
        raise SystemExit(__doc__)
    label = argv[1] if len(argv) > 1 else "relay"
    report = last_json(Path(argv[0]))
    found = problems(report, expect_streams, blob_file_bytes, expect_trim)
    found += download_problems(report)
    found += admission_problems(report)
    found += union_problems(report)
    if expect_slow_download:
        found += slow_download_problems(report)
    if expect_cleanup:
        found += cleanup_problems(report)
    verdict = "FAIL" if found else "PASS"
    line = (
        f"{verdict} {label} upload={report.get('upload_seconds')} "
        f"restore={report.get('restore_seconds')} limit={report.get('limit_seconds')} bytes={report.get('bytes_uploaded')} "
        f"streams={report.get('streams_read')} grant_end_ok={report.get('grant_end_ok')} "
        f"nongrantee_http_status={report.get('nongrantee_http_status')} "
        f"grant_without_end_refused={report.get('grant_without_end_refused')} "
        f"renew_until_ms_accepted={report.get('renew_until_ms_accepted')} "
        f"forged_entry_refused={report.get('forged_entry_refused')} shared_trim={report.get('shared_trim')} "
        f"streams_steps={len(report.get('streams_steps') or [])} "
        f"blob_file_stream={report.get('blob_file_stream')}"
    )
    print(line)
    for blob in blob_lines(report) + download_lines(report) + admission_lines(report) + [union_line(report)]:
        print(blob)
    if expect_cleanup or report.get("cleanup") is not None:
        print(cleanup_line(report))
    for item in found:
        print(f"  - {item}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
