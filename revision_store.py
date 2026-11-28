"""A durable revision store with pinned read views and prefix subscriptions.

The baseline compacted by the oldest view revision.  Enabling a history budget
adds an explicit, persistent retention limit: only distinct ``(key, revision)``
versions that are still needed by the current read, by an open view, or by an
unacknowledged subscription event have to stay on disk.  Everything else may be
reclaimed by ``compact()`` or by a write that needs the space.
"""

import sqlite3
from contextlib import closing, contextmanager


class UnknownView(LookupError):
    pass


class UnknownFeed(LookupError):
    pass


class HistoryFull(Exception):
    pass


class RevisionStore:
    MAX_HISTORY = 65536
    MAX_FEEDS = 16
    MAX_VIEWS = 64
    MAX_BATCH_KEYS = 256
    MAX_PREFIX = 256
    MAX_POLL_BATCHES = 32

    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(self.path, timeout=30)) as db, db:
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
                CREATE TABLE IF NOT EXISTS config (
                    name TEXT PRIMARY KEY, value INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS feeds (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    prefix TEXT NOT NULL,
                    start_rev INTEGER NOT NULL,
                    ack_rev INTEGER NOT NULL
                );
                COMMIT;
            """)

    # ------------------------------------------------------------------
    # internal helpers

    @contextmanager
    def _transaction(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=30)) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @staticmethod
    def _revision(db):
        return db.execute("SELECT rev FROM clock WHERE id = 1").fetchone()[0]

    @staticmethod
    def _budget_limit(db):
        row = db.execute("SELECT value FROM config WHERE name = 'history_limit'").fetchone()
        return None if row is None else row[0]

    @staticmethod
    def _require_int(value, low, high, label):
        if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
            raise ValueError("%s must be an integer between %d and %d" % (label, low, high))

    @staticmethod
    def _feed_id(feed):
        if isinstance(feed, bool) or not isinstance(feed, int):
            raise ValueError("feed credential must be an integer")
        return feed

    # A history row is retained when it is the newest version of its key (the
    # current read), the newest version at any open view's revision, or an
    # unacknowledged event for a subscription whose literal prefix matches.
    _KEEP = """(
        NOT EXISTS (
            SELECT 1 FROM history AS newer
            WHERE newer.key = history.key AND newer.rev > history.rev
        )
        OR EXISTS (
            SELECT 1 FROM views AS v
            WHERE v.rev >= history.rev
              AND NOT EXISTS (
                  SELECT 1 FROM history AS newer
                  WHERE newer.key = history.key
                    AND newer.rev > history.rev
                    AND newer.rev <= v.rev
              )
        )
        OR EXISTS (
            SELECT 1 FROM feeds AS f
            WHERE f.ack_rev < history.rev
              AND substr(history.key, 1, length(f.prefix)) = f.prefix
        )
    )"""

    def _required_count(self, db):
        return db.execute("SELECT COUNT(*) FROM history WHERE " + self._KEEP).fetchone()[0]

    def _reclaim(self, db):
        """Delete all rows outside the retention union and return the count."""
        stale = [row[0] for row in
                 db.execute("SELECT rowid FROM history WHERE NOT " + self._KEEP)]
        db.executemany("DELETE FROM history WHERE rowid = ?", ((row,) for row in stale))
        return len(stale)

    def _matching_revisions(self, db, prefix, after):
        # substr(..., length('')) returns '', so the empty prefix matches all.
        rows = db.execute(
            "SELECT DISTINCT rev FROM history "
            "WHERE rev > ? AND substr(key, 1, length(?)) = ? ORDER BY rev",
            (after, prefix, prefix),
        ).fetchall()
        return [row[0] for row in rows]

    # ------------------------------------------------------------------
    # budget

    def enable_history_budget(self, limit):
        """Persist a retention budget; return None.

        Re-enabling with the same limit is an idempotent success.  A different
        limit on an already enabled store, or a limit too small for the versions
        that already have to be retained, is rejected without changing anything.
        """
        self._require_int(limit, 1, self.MAX_HISTORY, "history budget")
        with self._transaction(write=True) as db:
            current = db.execute("SELECT value FROM config WHERE name = 'history_limit'").fetchone()
            if current is not None:
                if current[0] != limit:
                    raise ValueError("history budget is already enabled with a different limit")
                return None
            if db.execute("SELECT COUNT(*) FROM views").fetchone()[0] > self.MAX_VIEWS:
                raise ValueError("too many open views to enable a history budget")
            if self._required_count(db) > limit:
                raise HistoryFull("existing required versions do not fit the history budget")
            db.execute("INSERT INTO config(name, value) VALUES ('history_limit', ?)", (limit,))
            return None

    # ------------------------------------------------------------------
    # writes, reads, views, maintenance

    def apply(self, changes):
        """Commit a nonempty batch at one revision; None represents deletion."""
        rows = tuple(changes.items())
        if not rows or any(
            not isinstance(k, str) or not k or (v is not None and not isinstance(v, bytes))
            for k, v in rows
        ):
            raise ValueError("expected nonempty string keys and byte values or tombstones")
        with self._transaction(write=True) as db:
            limit = self._budget_limit(db)
            if limit is not None and len(rows) > self.MAX_BATCH_KEYS:
                raise ValueError("a batch may contain at most %d keys" % self.MAX_BATCH_KEYS)
            rev = self._revision(db) + 1
            db.executemany("INSERT INTO history VALUES (?, ?, ?)",
                           ((key, rev, val) for key, val in rows))
            if limit is not None:
                # Judge the post-commit state, including events produced here.
                if self._required_count(db) > limit:
                    raise HistoryFull("history budget cannot hold this write")
                self._reclaim(db)
            db.execute("UPDATE clock SET rev = ? WHERE id = 1", (rev,))
            return rev

    def open_view(self):
        with self._transaction(write=True) as db:
            if self._budget_limit(db) is not None:
                if db.execute("SELECT COUNT(*) FROM views").fetchone()[0] >= self.MAX_VIEWS:
                    raise ValueError("too many open views")
            return db.execute("INSERT INTO views(rev) VALUES (?)",
                              (self._revision(db),)).lastrowid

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
        """Reclaim versions outside the retention union (or the legacy rule)."""
        with self._transaction(write=True) as db:
            if self._budget_limit(db) is not None:
                return self._reclaim(db)
            floor = db.execute("SELECT MIN(rev) FROM views").fetchone()[0]
            if floor is None:
                floor = self._revision(db)
            return db.execute("""
                DELETE FROM history WHERE EXISTS (
                    SELECT 1 FROM history AS anchor
                    WHERE anchor.key = history.key AND anchor.rev > history.rev AND anchor.rev <= ?
                )
            """, (floor,)).rowcount

    # ------------------------------------------------------------------
    # subscriptions

    def subscribe(self, prefix):
        """Create a durable feed starting after the latest revision at call time."""
        with self._transaction(write=True) as db:
            if self._budget_limit(db) is None:
                raise RuntimeError("subscriptions require an enabled history budget")
            if not isinstance(prefix, str) or len(prefix) > self.MAX_PREFIX:
                raise ValueError("prefix must be a string of at most %d characters"
                                 % self.MAX_PREFIX)
            if db.execute("SELECT COUNT(*) FROM feeds").fetchone()[0] >= self.MAX_FEEDS:
                raise ValueError("too many active subscriptions")
            start = self._revision(db)
            return db.execute(
                "INSERT INTO feeds(prefix, start_rev, ack_rev) VALUES (?, ?, ?)",
                (prefix, start, start),
            ).lastrowid

    def poll(self, feed, max_batches):
        """Return up to max_batches (revision, matching changes) pairs, no progress."""
        with self._transaction() as db:
            if self._budget_limit(db) is None:
                raise RuntimeError("subscriptions require an enabled history budget")
            feed = self._feed_id(feed)
            self._require_int(max_batches, 1, self.MAX_POLL_BATCHES, "max_batches")
            row = db.execute("SELECT prefix, ack_rev FROM feeds WHERE id = ?",
                             (feed,)).fetchone()
            if row is None:
                raise UnknownFeed(feed)
            prefix, ack = row
            result = []
            batch_rev = None
            changes = {}
            for rev, key, value in db.execute(
                "SELECT rev, key, value FROM history WHERE rev > ? ORDER BY rev, key",
                (ack,),
            ):
                if not key.startswith(prefix):
                    continue
                if rev != batch_rev:
                    if batch_rev is not None:
                        result.append((batch_rev, changes))
                        if len(result) == max_batches:
                            return result
                    batch_rev, changes = rev, {}
                changes[key] = value
            if batch_rev is not None:
                result.append((batch_rev, changes))
            return result

    def ack_feed(self, feed, revision):
        """Confirm the earliest unacknowledged matching commit."""
        with self._transaction(write=True) as db:
            if self._budget_limit(db) is None:
                raise RuntimeError("subscriptions require an enabled history budget")
            if isinstance(revision, bool) or not isinstance(revision, int) or revision < 0:
                raise ValueError("revision must be a nonnegative integer")
            feed = self._feed_id(feed)
            row = db.execute("SELECT prefix, ack_rev FROM feeds WHERE id = ?",
                             (feed,)).fetchone()
            if row is None:
                raise UnknownFeed(feed)
            prefix, ack = row
            if revision == ack:
                return None
            revisions = self._matching_revisions(db, prefix, ack)
            if not revisions or revision != revisions[0]:
                raise ValueError("revision is not the earliest unacknowledged matching commit")
            db.execute("UPDATE feeds SET ack_rev = ? WHERE id = ?", (revision, feed))
            return None

    def close_feed(self, feed):
        """End a feed, abandoning its unacknowledged deliveries."""
        with self._transaction(write=True) as db:
            if self._budget_limit(db) is None:
                raise RuntimeError("subscriptions require an enabled history budget")
            feed = self._feed_id(feed)
            if db.execute("DELETE FROM feeds WHERE id = ?", (feed,)).rowcount != 1:
                raise UnknownFeed(feed)
            return None
