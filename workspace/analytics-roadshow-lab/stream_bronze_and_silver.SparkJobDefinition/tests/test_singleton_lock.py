import json
import sys
import threading
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch


notebookutils_stub = types.ModuleType("notebookutils")
notebookutils_stub.fs = types.SimpleNamespace()
notebookutils_stub.runtime = types.SimpleNamespace(context={})
sys.modules.setdefault("notebookutils", notebookutils_stub)

sys.path.insert(0, str(Path(__file__).parents[1] / "Libs"))
import singleton_lock


class SingletonJobLockTests(unittest.TestCase):
    def setUp(self):
        self.files = {}
        self.fs_guard = threading.Lock()
        fs = singleton_lock.notebookutils.fs

        def exists(path):
            with self.fs_guard:
                return path in self.files

        def head(path, max_bytes=4096):
            with self.fs_guard:
                if path not in self.files:
                    raise FileNotFoundError(path)
                return self.files[path][:max_bytes]

        def put(path, content, overwrite=False):
            with self.fs_guard:
                if not overwrite and path in self.files:
                    raise FileExistsError(path)
                self.files[path] = content

        def rm(path, recurse=False):
            with self.fs_guard:
                self.files.pop(path, None)

        self.fs_patches = [
            patch.object(fs, "exists", side_effect=exists, create=True),
            patch.object(fs, "head", side_effect=head, create=True),
            patch.object(fs, "put", side_effect=put, create=True),
            patch.object(fs, "rm", side_effect=rm, create=True),
        ]
        for fs_patch in self.fs_patches:
            fs_patch.start()
            self.addCleanup(fs_patch.stop)

    def test_only_one_simultaneous_run_creates_a_missing_lock(self):
        locks = [singleton_lock.SingletonJobLock("/lock") for _ in range(2)]
        for lock in locks:
            lock._start_heartbeat = Mock()
        barrier = threading.Barrier(2)
        outcomes = []

        def acquire(lock):
            barrier.wait()
            outcomes.append(lock.acquire())

        with patch.object(singleton_lock.time, "sleep"):
            threads = [threading.Thread(target=acquire, args=(lock,)) for lock in locks]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        self.assertEqual(sorted(outcomes), [False, True])
        next(lock for lock in locks if lock.lock_acquired).release()
        self.assertNotIn("/lock", self.files)

    def test_unreadable_lock_is_not_removed_or_taken_over(self):
        self.files["/lock"] = ""
        lock = singleton_lock.SingletonJobLock("/lock")
        with patch.object(singleton_lock.time, "sleep"), \
             patch.object(singleton_lock.notebookutils.fs, "rm", wraps=singleton_lock.notebookutils.fs.rm) as remove:
            self.assertFalse(lock.acquire())

        remove.assert_not_called()
        self.assertEqual(self.files["/lock"], "")

    def test_stale_lock_is_not_removed_or_taken_over(self):
        stale = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        existing = {"instance_id": "previous-run", "started_at": stale, "heartbeat": stale}
        self.files["/lock"] = json.dumps(existing)
        lock = singleton_lock.SingletonJobLock("/lock")
        with patch.object(singleton_lock.notebookutils.fs, "rm", wraps=singleton_lock.notebookutils.fs.rm) as remove:
            self.assertFalse(lock.acquire())

        remove.assert_not_called()
        self.assertEqual(json.loads(self.files["/lock"]), existing)

    def test_two_runs_cannot_take_over_the_same_stale_lock(self):
        stale = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        existing = {"instance_id": "previous-run", "started_at": stale, "heartbeat": stale}
        self.files["/lock"] = json.dumps(existing)
        locks = [singleton_lock.SingletonJobLock("/lock") for _ in range(2)]
        barrier = threading.Barrier(2)

        def acquire(lock):
            barrier.wait()
            return lock.acquire()

        with patch.object(singleton_lock.notebookutils.fs, "rm", wraps=singleton_lock.notebookutils.fs.rm) as remove:
            outcomes = []
            threads = [threading.Thread(target=lambda lock=lock: outcomes.append(acquire(lock))) for lock in locks]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        self.assertEqual(outcomes, [False, False])
        remove.assert_not_called()
        self.assertEqual(json.loads(self.files["/lock"]), existing)


if __name__ == "__main__":
    unittest.main()
