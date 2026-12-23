"""Read a relay stream from the floor, and follow that floor when a sweep moves it.

`read_stream` in `personal_proof_reconcile.py` is the proof's `log/read`. It finds the floor with a
binary search, then reads upward. Publishing a snapshot marks a sweep due
(`lastdb_node/src/log_sync/personal/snapshot.rs`, `reclaim::mark_due`). A later sync turn trims
(`reclaim.rs`, `trim_before_sweep`). That trim can commit between the search and a page.

On deploy run 49507312995 attempt 1, the backup proof's read of the snapshot stream
(`mutation_log::SNAPSHOT_STREAM`, device id below) found floor 1 and then got
`log/read of 00000000 at 2: 410 {'code': 'trimmed', 'field': 'from_seq'}`. A page that answers 410
with code `trimmed` means the floor is now at least that seq. The read finds the floor again and
continues from it. If a listed segment disappears, confirm its last entry was trimmed
before advancing. The floor only moves forward, so the read ends without a wait.
Any other non-200, including 410 with another code, still fails the page.

The returned floor is that later floor. Every seq at or below it was trimmed and is absent from
the entries. `require_retained` is how a caller that must see one of those seqs fails.
"""
from personal_proof_segments import MissingSegment
from record_runs import require

# 31 zero bytes and 0x01. `mutation_log::SNAPSHOT_STREAM` in contracts/mutation_log/src/frame.rs.
SNAPSHOT_STREAM = "00" * 31 + "01"


def trimmed(status, answer):
    return status == 410 and isinstance(answer, dict) and answer.get("code") == "trimmed"


def read_following_floor(read, collect, device_id, head, check):
    """Entries `read` still returns from `device_id`, and the floor they sit above.

    `read(seq, limit)` is one `log/read` and returns `(status, body)`. `collect(body, seq)` returns
    `(entries, inline_bytes, segment_digests)` for entries at `seq` and after. A 410 whose body has
    code `trimmed` raises the seq the next pass starts from. `check` is `record_runs.require`.
    """
    def floor_from(start):
        low, high = start, head + 1
        while low < high:
            middle = (low + high) // 2
            status, answer = read(middle, 1)
            check(status == 200 or trimmed(status, answer), f"log/read of {device_id[:8]} at {middle}: {status}")
            if status == 200:
                high = middle
            else:
                low = middle + 1
        return low - 1

    start = 1
    while True:
        floor = floor_from(start)
        entries, seq, inline, segments = [], floor + 1, 0, set()
        moved = None
        while seq <= head:
            status, answer = read(seq, 90)
            if trimmed(status, answer):
                moved = seq + 1
                break
            check(status == 200 and answer["entries"],
                  f"log/read of {device_id[:8]} at {seq}: {status} {answer!r}")
            try:
                found, page_inline, page_segments = collect(answer, seq)
            except MissingSegment as missing:
                # A trim can also land between listing and downloading a segment.
                # Require positive evidence for its last entry on the same stream.
                end = missing.last_seq
                if missing.stream != device_id or not seq <= end <= head or not trimmed(*read(end, 1)):
                    raise
                moved = end + 1
                break
            check(found, f"log/read of {device_id[:8]} at {seq} returned no entry at or after it")
            entries += found
            inline += page_inline
            segments |= page_segments
            seq = found[-1]["seq"] + 1
        if moved is None:
            return floor, entries, inline, segments
        check(moved > start, f"log/read of {device_id[:8]} restarted at seq {start}")
        start = moved


def require_retained(floor, seq, what):
    """Fail when `seq` is at or below `floor`: the read followed a trim that dropped it."""
    require(isinstance(seq, int) and seq > floor,
            f"{what}: entry {seq} was trimmed; the relay floor is {floor}")


def require_entries(floor, entries, seqs, what):
    """Fail when any of `seqs` was trimmed or is missing from the entries above `floor`."""
    have = {entry["seq"] for entry in entries}
    for seq in seqs:
        require_retained(floor, seq, what)
        require(seq in have, f"{what}: entry {seq} is above floor {floor} but was not read")


def snapshot_visible(streams, snapshots, seq):
    """`seq` when that snapshot entry was read; None when the relay has not stored it yet.

    The snapshot stream's floor at or above `seq` means the sweep dropped that entry. Waiting
    cannot see it, so the caller fails here instead of treating a later snapshot as this one.
    """
    if seq in snapshots:
        return seq
    for stream in streams:
        if stream.get("stream") == SNAPSHOT_STREAM and stream.get("floor", 0) >= seq:
            require_retained(stream["floor"], seq, f"snapshot {seq}")
    return None
