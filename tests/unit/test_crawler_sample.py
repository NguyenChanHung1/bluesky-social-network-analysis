import gzip
import json
import os
import tempfile
import unittest
from pathlib import Path

from crawler.check_sample import check_sample


class SampleTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.hour = self.root / "date=1970-01-01" / "hour=00"
        self.hour.mkdir(parents=True)
        self.cursor = self.root / "cursor.txt"

    def write_event(self, ts, **fields):
        event = {"kind": "identity", "time_us": ts, "did": "did:plc:test", **fields}
        path = self.hour / f"{ts}-1.jsonl.gz"
        with gzip.open(path, "wt", encoding="utf-8") as stream:
            stream.write(json.dumps(event) + "\n")
        self.cursor.write_text(str(ts), encoding="utf-8")
        return path

    def test_delete_without_record_and_partial_file(self):
        commit = {
            "collection": "app.bsky.feed.repost",
            "operation": "delete",
            "rkey": "a",
            "rev": "b",
        }
        self.write_event(1, kind="commit", commit=commit)
        (self.hour / "2-1.jsonl.gz.part").write_bytes(b"unfinished")
        self.assertEqual(check_sample(self.root), (1, {"app.bsky.feed.repost": 1}))

    def test_resume_can_rewind_event_time(self):
        first = self.write_event(9_000_000)
        os.utime(first, (1, 1))
        self.write_event(4_000_000)
        self.assertEqual(check_sample(self.root), (2, {"identity": 2}))

    def test_missing_completed_files(self):
        with self.assertRaisesRegex(ValueError, "No completed"):
            check_sample(self.root)

    def test_stale_cursor(self):
        self.write_event(1)
        self.cursor.write_text("0", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "cursor.txt"):
            check_sample(self.root)

    def test_wrong_hour(self):
        self.write_event(3_600_000_000)
        with self.assertRaisesRegex(ValueError, "UTC partition"):
            check_sample(self.root)

    def test_malformed_json_reports_file_and_line(self):
        path = self.write_event(1)
        with gzip.open(path, "at", encoding="utf-8") as stream:
            stream.write("broken\n")
        with self.assertRaisesRegex(ValueError, r"1-1\.jsonl\.gz:2:"):
            check_sample(self.root)
