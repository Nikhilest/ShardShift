"""One-way handoff between two local SQLite nodes. Python 3.10+."""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
import sqlite3
from threading import Lock


class StaleRoute(Exception):
    """The node cannot serve this shard at the requested epoch."""


@dataclass(frozen=True)
class Route:
    node: "Node"
    epoch: int


def shard_for(key):
    if type(key) is not int or not 0 <= key < 20_000:
        raise ValueError("key must be an integer in [0, 20000)")
    return key // 10_000


class Node:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = Lock()
        self.db = sqlite3.connect(self.path, check_same_thread=False,
                                  isolation_level="IMMEDIATE")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS ownership (
                shard INTEGER PRIMARY KEY, epoch INTEGER NOT NULL,
                state TEXT NOT NULL, position INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS kv (
                shard INTEGER, key INTEGER, value TEXT NOT NULL,
                PRIMARY KEY (shard, key)
            );
            CREATE TABLE IF NOT EXISTS changes (
                shard INTEGER, seq INTEGER, request_id TEXT NOT NULL,
                key INTEGER, value TEXT,
                PRIMARY KEY (shard, seq), UNIQUE (shard, request_id)
            );
        """)

    def close(self):
        self.db.close()

    def bootstrap(self, shard):
        with self.lock, self.db:
            self.db.execute("INSERT INTO ownership VALUES (?, 1, 'active', 0)", (shard,))

    def _position(self, shard, epoch, state="active"):
        row = self.db.execute(
            "SELECT position FROM ownership WHERE shard=? AND epoch=? AND state=?",
            (shard, epoch, state)
        ).fetchone()
        if row is None:
            raise StaleRoute(f"shard {shard} epoch {epoch} unavailable")
        return row[0]

    def get(self, key, epoch):
        shard = shard_for(key)
        with self.lock:
            self._position(shard, epoch)
            row = self.db.execute("SELECT value FROM kv WHERE shard=? AND key=?",
                                  (shard, key)).fetchone()
            return row[0] if row else None

    def _apply(self, shard, change):
        seq, request_id, key, value = change
        if shard_for(key) != shard:
            raise ValueError("wrong shard in log")
        self.db.execute("INSERT INTO changes VALUES (?, ?, ?, ?, ?)",
                        (shard, seq, request_id, key, value))
        if value is None:
            self.db.execute("DELETE FROM kv WHERE shard=? AND key=?", (shard, key))
        else:
            self.db.execute("INSERT OR REPLACE INTO kv VALUES (?, ?, ?)",
                            (shard, key, value))
        self.db.execute("UPDATE ownership SET position=? WHERE shard=?", (seq, shard))

    def write(self, key, value, request_id, epoch):
        """A null value is a delete. Return the original sequence on a retry."""
        shard = shard_for(key)
        if not isinstance(request_id, str) or not request_id:
            raise ValueError("request_id must be a nonempty string")
        if value is not None and not isinstance(value, str):
            raise ValueError("value must be a string or None")
        # The lock covers the ownership check through commit, including fencing.
        with self.lock, self.db:
            position = self._position(shard, epoch)
            prior = self.db.execute(
                "SELECT seq, key, value FROM changes WHERE shard=? AND request_id=?",
                (shard, request_id)
            ).fetchone()
            if prior:
                if prior[1:] != (key, value):
                    raise ValueError("request ID reused with a different payload")
                return prior[0]
            self._apply(shard, (position + 1, request_id, key, value))
            return position + 1

    def snapshot(self, shard, epoch, after_pin):
        # Separate reader. The first SELECT pins the WAL view for both tables.
        with closing(sqlite3.connect(self.path)) as reader:
            reader.execute("BEGIN")
            row = reader.execute(
                "SELECT position FROM ownership WHERE shard=? AND epoch=?",
                (shard, epoch)
            ).fetchone()
            if row is None:
                raise StaleRoute("source epoch changed")
            after_pin()
            data = reader.execute("SELECT * FROM kv WHERE shard=?", (shard,)).fetchall()
            receipts = reader.execute(
                "SELECT * FROM changes WHERE shard=? ORDER BY seq", (shard,)
            ).fetchall()
            return row[0], data, receipts

    def install(self, shard, epoch, snapshot):
        position, data, receipts = snapshot
        with self.lock, self.db:
            self.db.execute("INSERT INTO ownership VALUES (?, ?, 'staging', ?)",
                            (shard, epoch, position))
            self.db.executemany("INSERT INTO kv VALUES (?, ?, ?)", data)
            self.db.executemany("INSERT INTO changes VALUES (?, ?, ?, ?, ?)", receipts)

    def changes_after(self, shard, position):
        with self.lock:
            return self.db.execute(
                "SELECT seq, request_id, key, value FROM changes "
                "WHERE shard=? AND seq>? ORDER BY seq", (shard, position)
            ).fetchall()

    def replay(self, shard, epoch, batch):
        with self.lock, self.db:
            position = self._position(shard, epoch, "staging")
            for change in batch:
                seq = change[0]
                if seq <= position:
                    existing = self.db.execute(
                        "SELECT seq, request_id, key, value FROM changes "
                        "WHERE shard=? AND seq=?", (shard, seq)
                    ).fetchone()
                    if existing != change:
                        raise ValueError("conflicting replay")
                    continue
                if seq != position + 1:
                    raise ValueError("gap in change log")
                self._apply(shard, change)
                position = seq
            return position

    def freeze(self, shard, epoch):
        with self.lock, self.db:
            end = self._position(shard, epoch)
            self.db.execute("UPDATE ownership SET state='frozen' WHERE shard=?", (shard,))
            return end

    def activate(self, shard, epoch, end):
        with self.lock, self.db:
            if self._position(shard, epoch, "staging") != end:
                raise ValueError("destination is missing changes")
            self.db.execute("UPDATE ownership SET state='active' WHERE shard=?", (shard,))


class Router:
    def __init__(self, a, b):
        self.routes = {0: Route(a, 1), 1: Route(b, 1)}
        self.lock = Lock()
        self.migration = Lock()

    def route(self, key):
        with self.lock:
            return self.routes[shard_for(key)]

    def get(self, key):
        route = self.route(key)
        return route.node.get(key, route.epoch)

    def write(self, key, value, request_id):
        route = self.route(key)
        return route.node.write(key, value, request_id, route.epoch)

    def move_zero(self, *, online=True, on_phase=lambda phase: None):
        """One-shot A to B move. Phase callbacks coordinate deterministic tests."""
        with self.migration:
            old = self.route(0)
            source, target = old.node, self.route(10_000).node
            if source is target:
                raise ValueError("shard already moved")
            epoch = old.epoch + 1
            if not online:
                end = source.freeze(0, old.epoch)
            snapshot = source.snapshot(0, old.epoch, lambda: on_phase("snapshot"))
            target.install(0, epoch, snapshot)
            first = source.changes_after(0, snapshot[0])
            position = target.replay(0, epoch, first)
            on_phase("catchup")
            if online:
                end = source.freeze(0, old.epoch)
            on_phase("fenced")
            tail = source.changes_after(0, position)
            target.replay(0, epoch, tail)
            target.activate(0, epoch, end)
            with self.lock:
                self.routes[0] = Route(target, epoch)
            return {"snapshot_seq": snapshot[0], "first_replay": len(first),
                    "final_replay": len(tail), "fence_seq": end}
