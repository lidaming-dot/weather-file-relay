"""新增特征测试。同时保留历史实现中的边界行为，便于核对。"""

import io
import logging
import unittest
import uuid
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import relay
from memory_adapter import MemoryStore, Outbox


class RelayTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory(prefix="round-")
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.store, self.client = MemoryStore(), Outbox()
        self.printed = io.StringIO()
        self.enterContext(redirect_stdout(self.printed))

    def generate(self, *names):
        for name in names:
            (self.folder / name).write_bytes(name.encode() + b"\x00\xff")

    def run_once(self, cursor=0):
        return relay.run_once(self.folder, cursor, self.store, self.client)

    def positions(self):
        return self.client.attempts[-1][1]["payload"]["files"]

    def test_strict_time_boundary_and_directory_filter(self):
        self.generate("earlier", "now", "later")
        (self.folder / "subfolder").mkdir()
        stamps = {"earlier": 99, "now": 100, "later": 101}
        with patch.object(relay.os.path, "getctime", side_effect=lambda p: stamps[Path(p).name]):
            with patch.object(relay.time, "time", return_value=110):
                files, next_cursor = relay.scan_new_files(self.folder, 100)
        self.assertEqual([Path(p).name for p in files], ["later"])
        self.assertEqual(next_cursor, 110)

    def test_empty_round_is_silent(self):
        self.run_once()
        self.assertEqual(self.store.attempts, [])
        self.assertEqual(self.client.attempts, [])

    def test_first_binary_round_creates_directory_and_preserves_bytes(self):
        self.generate("piece.bin")
        self.run_once()
        self.assertEqual(self.store.directories["incoming"]["piece.bin"], b"piece.bin\x00\xff")
        self.assertEqual(self.positions(), {"first": "piece.bin", "second": None, "status": 1})
        topic, payload = self.client.accepted[0]
        self.assertEqual(topic, "sample")
        self.assertEqual(uuid.UUID(payload["message_id"]).version, 4)
        self.assertIsInstance(payload["sent_ms"], int)

    def test_remote_alias_is_preserved(self):
        self.generate("local")
        result = relay.upload_file_via_ftp(self.store, self.folder / "local", "preview", "copy")
        self.assertEqual(result, "copy")
        self.assertEqual(self.store.directories["preview"]["copy"], b"local\x00\xff")

    def test_only_first_two_positions_are_notified_in_scan_order(self):
        order = ["c", "a", "b"]
        self.generate(*order)
        with patch.object(relay.os, "listdir", return_value=order):
            self.run_once()
        self.assertEqual(self.store.attempts, order)
        self.assertEqual(len(self.store.directories["incoming"]), 3)
        self.assertEqual(self.positions(), {"first": "c", "second": "a", "status": 1})

    def test_retry_of_connection_is_independent_of_delivery(self):
        self.client = Outbox(connected=False)
        self.generate("sample")
        self.run_once()
        self.assertEqual(self.client.reconnects, 1)
        self.assertEqual(len(self.client.accepted), 1)

    def test_refused_notification_does_not_rewind_the_scan(self):
        self.generate("missed")
        self.client.refuse = True
        with patch.object(relay.os.path, "getctime", return_value=1):
            cursor = self.run_once()
            self.client.refuse = False
            self.run_once(cursor)
        self.assertEqual(self.store.attempts, ["missed"])
        self.assertFalse(self.client.accepted)
        self.assertIn("未接受", self.printed.getvalue())

    def test_transfer_failure_keeps_empty_position_and_original_status(self):
        self.store.reject.add("lost")
        self.generate("lost", "kept")
        with patch.object(relay.os, "listdir", return_value=["lost", "kept"]):
            with self.assertLogs(level=logging.ERROR):
                self.run_once()
        self.assertEqual(self.positions(), {"first": None, "second": "kept", "status": 1})
        self.assertEqual(set(self.store.directories["incoming"]), {"kept"})

    def test_reconnect_failure_still_processes_files(self):
        self.client = Outbox(connected=False, reconnect_fails=True)
        self.generate("sample")
        with self.assertLogs(level=logging.ERROR):
            self.run_once()
        self.assertFalse(self.client.accepted)
        self.assertEqual(self.store.attempts, ["sample"])
        self.assertEqual(len(self.client.attempts), 1)

    def test_directory_scan_failure_retains_supplied_cursor(self):
        with patch.object(relay.os, "listdir", side_effect=PermissionError("演练目录不可读")):
            with self.assertLogs(level=logging.ERROR):
                self.assertEqual(self.run_once(374), 374)
        self.assertFalse(self.client.attempts)


if __name__ == "__main__":
    unittest.main()
