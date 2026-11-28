"""A durable revision store whose live read views constrain history reclamation."""

import sqlite3
from contextlib import closing, contextmanager


class UnknownView(LookupError):
    pass


class RevisionStore:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS clock (id INTEGER PRIMARY KEY, rev INTEGER NOT NULL);
                INSERT OR IGNORE INTO clock VALUES (1, 0);
                CREATE TABLE IF NOT EXISTS history (
                    key TEXT NOT NULL, rev INTEGER NOT NULL, value BLOB,
                    PRIMARY KEY (key, rev)
                );
                CREATE TABLE IF NOT EXISTS views (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, rev INTEGER NOT NULL
                );
                COMMIT;
            """)

    @contextmanager
    def _transaction(self, write=False):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @staticmethod
    def _revision(db):
        return db.execute("SELECT rev FROM clock WHERE id = 1").fetchone()[0]

    def apply(self, changes):
        """Commit a nonempty batch at one revision; None represents deletion."""
        rows = tuple(changes.items())
        if not rows or any(
            not isinstance(k, str) or not k or (v is not None and not isinstance(v, bytes))
            for k, v in rows
        ):
            raise ValueError("expected nonempty string keys and byte values or tombstones")
        with self._transaction(write=True) as db:
            rev = self._revision(db) + 1
            db.executemany("INSERT INTO history VALUES (?, ?, ?)", ((key, rev, val) for key, val in rows))
            db.execute("UPDATE clock SET rev = ? WHERE id = 1", (rev,))
            return rev

    def open_view(self):
        with self._transaction(write=True) as db:
            return db.execute("INSERT INTO views(rev) VALUES (?)", (self._revision(db),)).lastrowid

    def close_view(self, view):
        with self._transaction(write=True) as db:
            if db.execute("DELETE FROM views WHERE id = ?", (view,)).rowcount != 1:
                raise UnknownView(view)

    def read_many(self, keys, *, view=None):
        with self._transaction() as db:
            if view is None:
                rev = self._revision(db)
            else:
                row = db.execute("SELECT rev FROM views WHERE id = ?", (view,)).fetchone()
                if row is None:
                    raise UnknownView(view)
                rev = row[0]
            result = {}
            for key in keys:
                row = db.execute("SELECT value FROM history WHERE key = ? AND rev <= ? "
                                 "ORDER BY rev DESC LIMIT 1", (key, rev)).fetchone()
                result[key] = None if row is None else row[0]
            return result

    def compact(self):
        """Retain the anchor per key at the oldest view and every newer revision."""
        with self._transaction(write=True) as db:
            floor = db.execute("SELECT MIN(rev) FROM views").fetchone()[0]
            if floor is None:
                floor = self._revision(db)
            return db.execute("""
                DELETE FROM history WHERE EXISTS (
                    SELECT 1 FROM history AS anchor
                    WHERE anchor.key = history.key AND anchor.rev > history.rev AND anchor.rev <= ?
                )
            """, (floor,)).rowcount
