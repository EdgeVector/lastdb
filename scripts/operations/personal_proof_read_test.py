"""Unit checks for a relay read that follows a floor a sweep moves.

    python3 scripts/operations/personal_proof_read_test.py

A fake `log/read` stands in for the relay. No node, no frame-tool, no wait.
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from personal_proof_read import (  # noqa: E402
    SNAPSHOT_STREAM, read_following_floor, require_entries, snapshot_visible)
from record_runs import require  # noqa: E402

DEVICE = "abcdabcd" + "00" * 28


def entry(seq):
    return {"writer_seq": seq, "frame_bytes": 4}


def collect(answer, seq):
    found = [item for item in answer["entries"] if item["writer_seq"] >= seq]
    return found, 4 * len(found), set()


class SweepRelay:
    """`log/read` over a mutable set of stored seqs. A page can trim before it answers."""

    def __init__(self, head, present, trim_on_page=()):
        self.head = head
        self.present = set(present)
        self.trim_on_page = list(trim_on_page)
        self.calls = []

    def read(self, seq, limit):
        self.calls.append((seq, limit))
        if limit != 1 and self.trim_on_page and seq <= self.trim_on_page[0]:
            drop = self.trim_on_page.pop(0)
            self.present = {number for number in self.present if number > drop}
            return 410, {"code": "trimmed", "field": "from_seq"}
        if limit == 1:
            if seq in self.present:
                return 200, {"entries": [entry(seq)]}
            return 410, {"code": "trimmed", "field": "from_seq"}
        held = [entry(number) for number in range(seq, self.head + 1) if number in self.present]
        if not held:
            return 410, {"code": "trimmed", "field": "from_seq"}
        return 200, {"entries": held[:limit]}


class ReadFloorTest(unittest.TestCase):
    def test_floor_moves_during_the_page_and_the_read_continues(self):
        relay = SweepRelay(head=5, present={2, 3, 4, 5}, trim_on_page=[2, 4])
        floor, entries, inline, segments = read_following_floor(relay.read, collect, DEVICE, 5, require)
        self.assertEqual(floor, 4)
        self.assertEqual([item["writer_seq"] for item in entries], [5])
        self.assertEqual(inline, 4)
        self.assertEqual(segments, set())
        pages = [seq for seq, limit in relay.calls if limit == 90]
        self.assertEqual(pages, [2, 3, 5])
        require_entries(floor, entries, [5], "the retained entry")

    def test_other_non_200_still_raises(self):
        def page(status, body):
            def read(seq, limit):
                if limit == 1:
                    return 200, {"entries": [entry(seq)]}
                return status, body
            return read

        cases = (
            (500, {"code": "down"}, "log/read of abcdabcd at 1: 500 {'code': 'down'}"),
            (410, {"code": "quota", "field": "from_seq"},
             "log/read of abcdabcd at 1: 410 {'code': 'quota', 'field': 'from_seq'}"),
            (410, "trimmed", "log/read of abcdabcd at 1: 410 'trimmed'"),
            (200, {"entries": []}, "log/read of abcdabcd at 1: 200 {'entries': []}"),
        )
        for status, body, message in cases:
            with self.subTest(status=status, body=body):
                with self.assertRaises(RuntimeError) as caught:
                    read_following_floor(page(status, body), collect, DEVICE, 4, require)
                self.assertEqual(str(caught.exception), message)

        def missing(seq, limit):
            return 404, {"code": "missing"}

        with self.assertRaises(RuntimeError) as caught:
            read_following_floor(missing, collect, DEVICE, 4, require)
        self.assertEqual(str(caught.exception), "log/read of abcdabcd at 3: 404 {'code': 'missing'}")

    def test_floor_search_still_treats_any_410_as_below_the_floor(self):
        def read(seq, limit):
            if limit == 1 and seq == 1:
                return 410, {"code": "gone"}
            if limit == 1:
                return 200, {"entries": [entry(seq)]}
            return 200, {"entries": [entry(number) for number in range(max(seq, 2), 5)]}

        floor, entries, _inline, _segments = read_following_floor(read, collect, DEVICE, 4, require)
        self.assertEqual(floor, 1)
        self.assertEqual([item["writer_seq"] for item in entries], [2, 3, 4])

    def test_caller_that_requires_a_trimmed_entry_fails(self):
        relay = SweepRelay(head=5, present={2, 3, 4, 5}, trim_on_page=[2])
        floor, entries, _inline, _segments = read_following_floor(relay.read, collect, DEVICE, 5, require)
        self.assertEqual(floor, 2)
        self.assertEqual([item["writer_seq"] for item in entries], [3, 4, 5])
        with self.assertRaises(RuntimeError) as caught:
            require_entries(floor, entries, [2], "snapshot 2")
        self.assertEqual(str(caught.exception), "snapshot 2: entry 2 was trimmed; the relay floor is 2")
        require_entries(floor, entries, [3, 5], "entries still stored")

        streams = [
            {"device_id": "ff" * 32, "floor": 9, "last": 9},
            {"device_id": SNAPSHOT_STREAM, "floor": floor, "last": 5},
        ]
        with self.assertRaises(RuntimeError) as caught:
            snapshot_visible(streams, [3, 4, 5], 2)
        self.assertIn("snapshot 2: entry 2 was trimmed", str(caught.exception))
        self.assertEqual(snapshot_visible(streams, [3, 4, 5], 3), 3)
        self.assertIsNone(snapshot_visible(streams, [3, 4, 5], 6))

    def test_read_stream_follows_a_trimmed_page(self):
        import personal_proof_reconcile as reconcile

        relay = SweepRelay(head=5, present={2, 3, 4, 5}, trim_on_page=[2])

        def post(_relay, _signer, _database, _node, path, body):
            self.assertEqual(path, "/relay/v5/log/read")
            self.assertEqual(body["device_id"], DEVICE)
            status, answer = relay.read(body["from_seq"], body["limit"])
            if status == 200 and body["limit"] != 1:
                answer = {"entries": [str(item["writer_seq"]) for item in answer["entries"]]}
            return status, answer

        originals = (reconcile.relay_post, reconcile.views, reconcile.expand_read)
        reconcile.relay_post = post
        reconcile.views = lambda texts: [{"frame_bytes": 4} for _text in texts]
        reconcile.expand_read = lambda entries: [entry(int(item)) for item in entries if isinstance(item, str)]
        try:
            floor, entries, inline, segments = reconcile.read_stream(None, None, "db", "node", DEVICE, 5)
        finally:
            reconcile.relay_post, reconcile.views, reconcile.expand_read = originals
        self.assertEqual(floor, 2)
        self.assertEqual([item["writer_seq"] for item in entries], [3, 4, 5])
        self.assertEqual(inline, 12)
        self.assertEqual(segments, set())
        with self.assertRaises(RuntimeError):
            require_entries(floor, entries, [2], "the snapshot the proof is waiting for")


if __name__ == "__main__":
    unittest.main()
