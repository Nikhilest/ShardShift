import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event

from demo import run
from shardshift import Node, Router, StaleRoute


class MigrationTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.a = Node(Path(tmp.name) / "a.db")
        self.b = Node(Path(tmp.name) / "b.db")
        self.addCleanup(self.a.close)
        self.addCleanup(self.b.close)
        self.a.bootstrap(0)
        self.b.bootstrap(1)
        self.router = Router(self.a, self.b)

    def test_fixture_and_baseline(self):
        for online, blocked in [(True, 1), (False, 37)]:
            with self.subTest(online=online):
                result = run(online)
                self.assertEqual(result["rejected_then_retried"], blocked)
                self.assertEqual(result["acknowledged_mutations"], 294)
                self.assertEqual(result["lost_acknowledged_immutable_writes"], 0)
                self.assertEqual(result["first_replay"], 18 if online else 0)
                self.assertEqual(result["final_replay"], 18 if online else 0)

    def test_pinned_snapshot_excludes_later_commit(self):
        self.router.write(1, "before", "first")
        snapshot = self.a.snapshot(0, 1, lambda: self.router.write(1, "after", "second"))
        self.assertEqual(snapshot, (1, [(0, 1, "before")], [(0, 1, "first", 1, "before")]))
        self.assertEqual(self.a.changes_after(0, 1), [(2, "second", 1, "after")])

    def test_replay_gap_rolls_back_batch_and_duplicates_are_safe(self):
        self.b.install(0, 2, (0, [], []))
        first = (1, "one", 1, "a")
        second = (2, "two", 1, None)
        with self.assertRaisesRegex(ValueError, "gap"):
            self.b.replay(0, 2, [first, (3, "gap", 2, "b")])
        self.assertEqual(self.b.changes_after(0, 0), [])
        self.assertEqual(self.b.replay(0, 2, [first, second]), 2)
        self.assertEqual(self.b.replay(0, 2, [first, second]), 2)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.b.replay(0, 2, [(1, "one", 1, "wrong")])
        with self.assertRaises(ValueError):
            self.b.activate(0, 2, 3)
        with self.assertRaises(StaleRoute):
            self.b.get(1, 2)
        self.b.activate(0, 2, 2)
        self.assertIsNone(self.b.get(1, 2))

    def test_durable_fence_and_receipt_after_reopen(self):
        self.router.write(8, "old", "request")
        self.router.move_zero()
        self.router.write(8, "new", "next")
        self.a.close()
        self.b.close()
        a = Node(self.a.path)
        self.addCleanup(a.close)
        b = Node(self.b.path)
        self.addCleanup(b.close)
        with self.assertRaises(StaleRoute):
            a.write(8, "late", "late", 1)
        with self.assertRaises(StaleRoute):
            a.get(8, 1)
        self.assertEqual(b.write(8, "old", "request", 2), 1)
        self.assertEqual(b.get(8, 2), "new")
        with self.assertRaises(ValueError):
            b.write(8, "different", "request", 2)

    def test_failed_data_change_rolls_back_log_and_sequence(self):
        self.a.db.execute("""
            CREATE TRIGGER fail_insert BEFORE INSERT ON kv
            BEGIN SELECT RAISE(ABORT, 'injected failure'); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.router.write(2, "value", "op")
        self.assertEqual(self.a.changes_after(0, 0), [])
        self.assertIsNone(self.router.get(2))
        self.a.db.execute("DROP TRIGGER fail_insert")
        self.assertEqual(self.router.write(2, "value", "op"), 1)

    def test_concurrent_clients_while_snapshot_is_pinned(self):
        barrier = Barrier(4, timeout=10)

        def client(index):
            barrier.wait()
            shared = self.router.write(99, "shared", "same-id")
            sequences = [self.router.write(index, str(i), f"{index}-{i}") for i in range(10)]
            self.assertEqual(shared, 1)
            return sequences

        def phase(name):
            if name == "snapshot":
                with ThreadPoolExecutor(max_workers=4) as pool:
                    results = list(pool.map(client, range(4)))
                self.assertEqual(sorted(seq for group in results for seq in group),
                                 list(range(2, 42)))

        result = self.router.move_zero(on_phase=phase)
        self.assertEqual(result["first_replay"], 41)
        self.assertEqual(len(self.b.changes_after(0, 0)), 41)
        for key in range(4):
            self.assertEqual(self.router.get(key), "9")

    def test_delayed_request_with_cached_route(self):
        ready, release = Event(), Event()

        def delayed():
            route = self.router.route(1)
            ready.set()
            if not release.wait(10):
                raise TimeoutError("test gate timed out")
            return route.node.write(1, "stale", "delayed", route.epoch)

        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(delayed)
            self.assertTrue(ready.wait(10))
            self.router.move_zero()
            self.router.write(1, "new", "fresh")
            release.set()
            with self.assertRaises(StaleRoute):
                pending.result(10)
        self.assertEqual(self.router.get(1), "new")

    def test_one_way_move_and_shard_boundaries(self):
        for key in (-1, 20_000, True):
            with self.assertRaises(ValueError):
                self.router.get(key)
        self.router.write(9999, "left", "last")
        self.router.write(10000, "right", "first")
        self.router.move_zero()
        self.assertEqual(self.router.get(9999), "left")
        self.assertEqual(self.router.get(10000), "right")
        with self.assertRaises(ValueError):
            self.router.move_zero()


if __name__ == "__main__":
    unittest.main()
