"""A durable revision store with pinned read views and prefix subscriptions.

The baseline compacted by the oldest view revision.  Enabling a history budget
adds an explicit, persistent retention limit: only distinct ``(key, revision)``
versions that are still needed by the current read, by an open view, or by an
unacknowledged subscription event have to stay on disk.  Everything else may be
reclaimed by ``compact()`` or by a write that needs the space.

On top of the pinned views sits a build/preview/activate protocol: a builder
borrows one open view, compiles an opaque payload from what it reads there,
and saves it as a candidate bound to exactly those observations.  A deployer
explicitly activates a candidate for the single live slot, and only while the
current config still matches every recorded observation does ``read_active``
hand the payload to the running process.

An opt-in managed layer covers gateway pool/route config: once
``enable_route_integrity()`` is switched on for a database, the visible keys
under the literal prefixes ``alloc/pool/`` and ``alloc/route/`` must always
form a valid allocation (pool capacities 1-128, route targets never dangling,
no pool over capacity), and ``retire_pools()`` atomically retires a set of
pools while migrating every affected route to a fallback pool.
"""

import json
import re
import sqlite3
from contextlib import closing, contextmanager


class UnknownView(LookupError):
    pass


class UnknownFeed(LookupError):
    pass


class HistoryFull(Exception):
    pass


class UnknownCandidate(LookupError):
    pass


class StaleCandidate(Exception):
    pass


class InvalidAllocation(Exception):
    pass


class NoRetirementPlan(Exception):
    pass


class _JsonObject(list):
    """Distinguishes JSON objects from JSON arrays when parsing pairs."""


class RevisionStore:
    MAX_HISTORY = 65536
    MAX_FEEDS = 16
    MAX_VIEWS = 64
    MAX_BATCH_KEYS = 256
    MAX_PREFIX = 256
    MAX_POLL_BATCHES = 32
    MAX_CANDIDATES = 64
    MAX_BUILD_OBSERVATIONS = 32
    MAX_SCAN_KEYS = 256
    MAX_OBSERVATION_BYTES = 1 << 20
    MAX_PAYLOAD_BYTES = 1 << 20
    MAX_POOLS = 32
    MAX_ROUTES = 128
    MAX_FALLBACKS = 8
    MAX_RETIREES = 8
    MAX_POOL_CAPACITY = 128
    POOL_PREFIX = "alloc/pool/"
    ROUTE_PREFIX = "alloc/route/"
    _NAME_RE = re.compile(r"[a-z][a-z0-9-]{0,31}")
    _CAPACITY_RE = re.compile(r"[1-9][0-9]*")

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
                CREATE TABLE IF NOT EXISTS candidates (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, payload BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS obs_points (
                    candidate_id INTEGER NOT NULL, key TEXT NOT NULL, value BLOB,
                    PRIMARY KEY (candidate_id, key)
                );
                CREATE TABLE IF NOT EXISTS obs_prefixes (
                    candidate_id INTEGER NOT NULL, prefix TEXT NOT NULL,
                    PRIMARY KEY (candidate_id, prefix)
                );
                CREATE TABLE IF NOT EXISTS obs_members (
                    candidate_id INTEGER NOT NULL, prefix TEXT NOT NULL,
                    key TEXT NOT NULL, value BLOB NOT NULL,
                    PRIMARY KEY (candidate_id, prefix, key)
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

    @staticmethod
    def _candidate_id(candidate):
        if isinstance(candidate, bool) or not isinstance(candidate, int):
            raise ValueError("candidate credential must be an integer")
        return candidate

    @staticmethod
    def _read_keys(keys):
        if isinstance(keys, (str, bytes, bytearray)):
            raise ValueError("expected a nonempty collection of nonempty string keys")
        try:
            keys = list(keys)
        except TypeError:
            raise ValueError("expected a nonempty collection of nonempty string keys")
        if not keys or any(not isinstance(key, str) or not key for key in keys):
            raise ValueError("expected a nonempty collection of nonempty string keys")
        return keys

    @staticmethod
    def _visible_members(db, prefix, rev):
        """Visible (non-tombstone) keys matching the literal prefix at rev."""
        rows = db.execute(
            "SELECT key, value FROM history AS h "
            "WHERE h.rev <= ? AND h.value IS NOT NULL "
            "AND substr(h.key, 1, length(?)) = ? "
            "AND NOT EXISTS ("
            "    SELECT 1 FROM history AS newer "
            "    WHERE newer.key = h.key AND newer.rev > h.rev AND newer.rev <= ?"
            ")", (rev, prefix, prefix, rev))
        return {key: value for key, value in rows}

    def _observations_match(self, db, candidate_id, rev):
        """True when the visible state at rev equals every saved observation."""
        points = db.execute(
            "SELECT key, value FROM obs_points WHERE candidate_id = ?",
            (candidate_id,)).fetchall()
        for key, value in points:
            row = db.execute(
                "SELECT value FROM history WHERE key = ? AND rev <= ? "
                "ORDER BY rev DESC LIMIT 1", (key, rev)).fetchone()
            current = None if row is None else row[0]
            if current != value:      # missing and tombstone both read as None
                return False
        prefixes = db.execute(
            "SELECT prefix FROM obs_prefixes WHERE candidate_id = ?",
            (candidate_id,)).fetchall()
        for (prefix,) in prefixes:
            stored = dict(db.execute(
                "SELECT key, value FROM obs_members "
                "WHERE candidate_id = ? AND prefix = ?",
                (candidate_id, prefix)).fetchall())
            if stored != self._visible_members(db, prefix, rev):
                return False
        return True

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
    # managed pool/route allocation

    @staticmethod
    def _integrity_enabled(db):
        return db.execute(
            "SELECT 1 FROM config WHERE name = 'route_integrity'").fetchone() is not None

    @classmethod
    def _parse_pool(cls, key, value):
        """Return (name, capacity) for a visible pool row, or raise."""
        name = key[len(cls.POOL_PREFIX):]
        if cls._NAME_RE.fullmatch(name) is None:
            raise InvalidAllocation("invalid pool name in key %r" % key)
        try:
            text = value.decode("ascii")
        except UnicodeDecodeError:
            raise InvalidAllocation("pool %r capacity must be decimal ASCII" % name)
        if cls._CAPACITY_RE.fullmatch(text) is None \
                or int(text) > cls.MAX_POOL_CAPACITY:
            raise InvalidAllocation(
                "pool %r capacity must be 1-%d, decimal ASCII without sign, "
                "spaces or leading zeros" % (name, cls.MAX_POOL_CAPACITY))
        return name, int(text)

    @classmethod
    def _parse_route(cls, key, value):
        """Return (name, target, fallbacks) for a visible route row, or raise."""
        name = key[len(cls.ROUTE_PREFIX):]
        if cls._NAME_RE.fullmatch(name) is None:
            raise InvalidAllocation("invalid route name in key %r" % key)
        try:
            doc = json.loads(value.decode("utf-8"), object_pairs_hook=_JsonObject)
        except ValueError:
            raise InvalidAllocation(
                "route %r value must be a UTF-8 JSON object" % name)
        if not isinstance(doc, _JsonObject):
            raise InvalidAllocation("route %r value must be a JSON object" % name)
        fields = [field for field, _ in doc]
        if len(doc) != 2 or fields.count("target") != 1 \
                or fields.count("fallbacks") != 1:
            raise InvalidAllocation(
                "route %r must contain exactly 'target' and 'fallbacks', "
                "each appearing once" % name)
        doc = dict(doc)
        target, fallbacks = doc["target"], doc["fallbacks"]
        if not isinstance(target, str) or cls._NAME_RE.fullmatch(target) is None:
            raise InvalidAllocation("route %r target must be a pool name" % name)
        if type(fallbacks) is not list or len(fallbacks) > cls.MAX_FALLBACKS \
                or any(not isinstance(pool, str)
                       or cls._NAME_RE.fullmatch(pool) is None
                       for pool in fallbacks) \
                or len(set(fallbacks)) != len(fallbacks):
            raise InvalidAllocation(
                "route %r fallbacks must be 0-%d distinct pool names"
                % (name, cls.MAX_FALLBACKS))
        return name, target, fallbacks

    @classmethod
    def _validate_alloc_config(cls, pools, routes):
        """Check one visible managed config given as {key: bytes} mappings."""
        if len(pools) > cls.MAX_POOLS:
            raise InvalidAllocation("at most %d visible pools" % cls.MAX_POOLS)
        if len(routes) > cls.MAX_ROUTES:
            raise InvalidAllocation("at most %d visible routes" % cls.MAX_ROUTES)
        capacities = {}
        for key, value in pools.items():
            name, capacity = cls._parse_pool(key, value)
            capacities[name] = capacity
        occupancy = dict.fromkeys(capacities, 0)
        for key, value in routes.items():
            name, target, _ = cls._parse_route(key, value)
            if target not in capacities:
                raise InvalidAllocation(
                    "route %r targets missing pool %r" % (name, target))
            occupancy[target] += 1
        for pool, used in occupancy.items():
            if used > capacities[pool]:
                raise InvalidAllocation(
                    "pool %r capacity %d is exceeded by %d routes"
                    % (pool, capacities[pool], used))

    def _check_alloc_batch(self, db, rows):
        """Validate the post-commit managed config when a batch touches it."""
        if not any(key.startswith(self.POOL_PREFIX)
                   or key.startswith(self.ROUTE_PREFIX) for key, _ in rows):
            return
        now = self._revision(db)
        pools = self._visible_members(db, self.POOL_PREFIX, now)
        routes = self._visible_members(db, self.ROUTE_PREFIX, now)
        for key, value in rows:
            if key.startswith(self.POOL_PREFIX):
                section = pools
            elif key.startswith(self.ROUTE_PREFIX):
                section = routes
            else:
                continue
            if value is None:
                section.pop(key, None)
            else:
                section[key] = value
        self._validate_alloc_config(pools, routes)

    def enable_route_integrity(self):
        """Enable managed pool/route integrity for this database; return None.

        The setting is persisted, so reopened and already existing instances
        obey it.  Re-enabling the same database is an idempotent success.
        The first enable validates the currently visible managed config; an
        invalid config raises InvalidAllocation and the store stays disabled.
        Enabling never produces a config revision.
        """
        with self._transaction(write=True) as db:
            if self._integrity_enabled(db):
                return None
            now = self._revision(db)
            self._validate_alloc_config(
                self._visible_members(db, self.POOL_PREFIX, now),
                self._visible_members(db, self.ROUTE_PREFIX, now))
            db.execute("INSERT INTO config(name, value) "
                       "VALUES ('route_integrity', 1)")
            return None

    @staticmethod
    def _assignable(rkeys, allowed, capacity):
        """True when every route can take one slot from one of its pools."""
        occupants = {pool: [] for pool in capacity}

        def place(route, seen):
            for pool in allowed[route]:
                if pool in seen:
                    continue
                seen.add(pool)
                if len(occupants[pool]) < capacity[pool]:
                    occupants[pool].append(route)
                    return True
                for other in list(occupants[pool]):
                    occupants[pool].remove(other)
                    if place(other, seen):
                        occupants[pool].append(route)
                        return True
                    occupants[pool].append(other)
            return False

        return all(place(route, set()) for route in rkeys)

    @classmethod
    def _plan_migration(cls, migrating, survivors, remaining):
        """Assign each migrating route a surviving fallback pool.

        ``migrating`` maps route key to its fallback list, ``remaining`` maps
        each surviving pool to its free slots.  Among the feasible results
        the fallback-index vector (routes ordered by key) is lexicographically
        minimal.  Raises NoRetirementPlan when not all routes can be placed.
        """
        if not migrating:
            return {}
        order = sorted(migrating)
        allowed = {key: [pool for pool in migrating[key] if pool in survivors]
                   for key in order}
        if not cls._assignable(order, allowed, remaining):
            raise NoRetirementPlan(
                "no feasible fallback assignment for routes: %s"
                % ", ".join(order))
        plan = {}
        left = dict(remaining)
        for index, key in enumerate(order):
            for pool in allowed[key]:           # fallback preference order
                if left[pool] <= 0:
                    continue
                left[pool] -= 1
                if cls._assignable(order[index + 1:], allowed, left):
                    plan[key] = pool
                    break
                left[pool] += 1
            else:                               # unreachable after the pre-check
                raise NoRetirementPlan(
                    "no feasible fallback assignment for routes: %s"
                    % ", ".join(order))
        return plan

    def retire_pools(self, names):
        """Atomically retire 1-8 pools and migrate their routes to fallbacks.

        The whole operation is judged against the committed state at entry
        and commits as one ordinary revision: the named pools are deleted and
        every route whose target was retired is rewritten to a fallback pool
        that still exists and is not being retired, within the free capacity
        left by unmigrated routes.  Returns the committed revision.

        Raises ValueError for a malformed argument, RuntimeError when route
        integrity is not enabled, InvalidAllocation when a named pool does
        not exist, NoRetirementPlan when the routes cannot all be placed,
        and HistoryFull when a feasible commit does not fit the history
        budget.  Rejections leave no writes, events or consumed revisions.
        """
        if not isinstance(names, (list, tuple)):
            raise ValueError("expected a list or tuple of %d-%d distinct pool "
                             "names" % (1, self.MAX_RETIREES))
        names = list(names)
        if not 1 <= len(names) <= self.MAX_RETIREES \
                or any(not isinstance(name, str)
                       or self._NAME_RE.fullmatch(name) is None for name in names) \
                or len(set(names)) != len(names):
            raise ValueError("expected a list or tuple of %d-%d distinct pool "
                             "names" % (1, self.MAX_RETIREES))
        with self._transaction(write=True) as db:
            if not self._integrity_enabled(db):
                raise RuntimeError("route integrity is not enabled")
            now = self._revision(db)
            pools = {}
            for key, value in self._visible_members(db, self.POOL_PREFIX, now).items():
                name, capacity = self._parse_pool(key, value)
                pools[name] = capacity
            routes = {}
            for key, value in self._visible_members(db, self.ROUTE_PREFIX, now).items():
                _, target, fallbacks = self._parse_route(key, value)
                routes[key] = (target, fallbacks)
            retiring = set(names)
            for name in names:
                if name not in pools:
                    raise InvalidAllocation("pool %r does not exist" % name)
            survivors = {name: capacity for name, capacity in pools.items()
                         if name not in retiring}
            migrating = {key: fallbacks for key, (target, fallbacks)
                         in routes.items() if target in retiring}
            used = {}
            for target, _ in routes.values():
                if target not in retiring:
                    used[target] = used.get(target, 0) + 1
            remaining = {name: capacity - used.get(name, 0)
                         for name, capacity in survivors.items()}
            plan = self._plan_migration(migrating, survivors, remaining)
            changes = [(self.POOL_PREFIX + name, None) for name in names]
            for key in sorted(plan):
                _, fallbacks = routes[key]
                doc = json.dumps({"target": plan[key], "fallbacks": fallbacks},
                                 separators=(",", ":"))
                changes.append((key, doc.encode("utf-8")))
            rev = now + 1
            db.executemany("INSERT INTO history VALUES (?, ?, ?)",
                           ((key, rev, value) for key, value in changes))
            limit = self._budget_limit(db)
            if limit is not None:
                # Judge the post-commit state, including events produced here.
                if self._required_count(db) > limit:
                    raise HistoryFull("history budget cannot hold this retirement")
                self._reclaim(db)
            db.execute("UPDATE clock SET rev = ? WHERE id = 1", (rev,))
            return rev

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
            if self._integrity_enabled(db):
                self._check_alloc_batch(db, rows)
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

    # ------------------------------------------------------------------
    # build candidates and deployment

    def start_build(self, view):
        """Borrow an open view and return a single-use Build reading it."""
        with self._transaction() as db:
            if db.execute("SELECT 1 FROM views WHERE id = ?",
                          (view,)).fetchone() is None:
                raise UnknownView(view)
        return Build(self, view)

    def preview_candidate(self, candidate_id):
        """Return the saved payload bytes of a candidate."""
        cid = self._candidate_id(candidate_id)
        with self._transaction() as db:
            row = db.execute("SELECT payload FROM candidates WHERE id = ?",
                             (cid,)).fetchone()
            if row is None:
                raise UnknownCandidate(cid)
            return row[0]

    def discard_candidate(self, candidate_id):
        """Delete a non-active candidate; the active one is always kept."""
        cid = self._candidate_id(candidate_id)
        with self._transaction(write=True) as db:
            if db.execute("SELECT 1 FROM candidates WHERE id = ?",
                          (cid,)).fetchone() is None:
                raise UnknownCandidate(cid)
            active = db.execute(
                "SELECT value FROM config WHERE name = 'active_candidate'").fetchone()
            if active is not None and active[0] == cid:
                raise ValueError("cannot discard the active candidate")
            db.execute("DELETE FROM obs_points WHERE candidate_id = ?", (cid,))
            db.execute("DELETE FROM obs_prefixes WHERE candidate_id = ?", (cid,))
            db.execute("DELETE FROM obs_members WHERE candidate_id = ?", (cid,))
            db.execute("DELETE FROM candidates WHERE id = ?", (cid,))
            return None

    def activate_candidate(self, candidate_id):
        """Select a candidate for the single live slot.

        The eligibility check and the replacement are one atomic action: the
        candidate is selected only when the current config equals every
        observation it was built from, otherwise StaleCandidate is raised and
        the previous selection stands.  Returns None on success.
        """
        cid = self._candidate_id(candidate_id)
        with self._transaction(write=True) as db:
            if db.execute("SELECT 1 FROM candidates WHERE id = ?",
                          (cid,)).fetchone() is None:
                raise UnknownCandidate(cid)
            if not self._observations_match(db, cid, self._revision(db)):
                raise StaleCandidate(cid)
            db.execute("INSERT OR REPLACE INTO config(name, value) "
                       "VALUES ('active_candidate', ?)", (cid,))
            return None

    def read_active(self):
        """Return (status, candidate_id, payload) for the live slot.

        The selection, the dependency comparison and the payload all come from
        one committed snapshot taken during this call.
        """
        with self._transaction() as db:
            row = db.execute(
                "SELECT value FROM config WHERE name = 'active_candidate'").fetchone()
            if row is None:
                return ("not_active", None, None)
            cid = row[0]
            payload = db.execute("SELECT payload FROM candidates WHERE id = ?",
                                 (cid,)).fetchone()
            if payload is None:      # unreachable: the active row is never deleted
                return ("not_active", None, None)
            if self._observations_match(db, cid, self._revision(db)):
                return ("valid", cid, payload[0])
            return ("stale", cid, None)


class Build:
    """Single-use compiler handle created by RevisionStore.start_build().

    Every read goes to the borrowed pinned view; the candidate saved at the
    end is bound to exactly the observations this object returned.  Closing
    the borrowed view makes further reads or saves raise UnknownView, and one
    successful save ends the build.
    """

    def __init__(self, store, view):
        self._store = store
        self._view = view
        self._points = {}
        self._prefixes = {}
        self._bytes = 0
        self._ended = False

    def _ensure_active(self):
        if self._ended:
            raise ValueError("build has already been saved")

    def _view_rev(self, db):
        row = db.execute("SELECT rev FROM views WHERE id = ?",
                         (self._view,)).fetchone()
        if row is None:
            raise UnknownView(self._view)
        return row[0]

    def read_many(self, keys):
        """Point-read keys from the borrowed view and record the observation."""
        self._ensure_active()
        keys = RevisionStore._read_keys(keys)
        result = self._store.read_many(keys, view=self._view)
        new_keys = [key for key in result if key not in self._points]
        limit = RevisionStore.MAX_BUILD_OBSERVATIONS
        if len(self._points) + len(self._prefixes) + len(new_keys) > limit:
            raise ValueError("a build may observe at most %d distinct keys and "
                             "prefixes" % limit)
        added = sum(len(key.encode("utf-8"))
                    + (0 if result[key] is None else len(result[key]))
                    for key in new_keys)
        if self._bytes + added > RevisionStore.MAX_OBSERVATION_BYTES:
            raise ValueError("observed keys, prefixes and values exceed 1 MiB")
        for key in new_keys:
            self._points[key] = result[key]
        self._bytes += added
        return result

    def scan_prefix(self, prefix):
        """Return all visible keys under the literal prefix in the view."""
        self._ensure_active()
        if not isinstance(prefix, str) or len(prefix) > RevisionStore.MAX_PREFIX:
            raise ValueError("prefix must be a string of at most %d characters"
                             % RevisionStore.MAX_PREFIX)
        with self._store._transaction() as db:
            result = RevisionStore._visible_members(db, prefix, self._view_rev(db))
        if len(result) > RevisionStore.MAX_SCAN_KEYS:
            raise ValueError("a prefix scan may return at most %d keys"
                             % RevisionStore.MAX_SCAN_KEYS)
        if prefix not in self._prefixes:
            limit = RevisionStore.MAX_BUILD_OBSERVATIONS
            if len(self._points) + len(self._prefixes) + 1 > limit:
                raise ValueError("a build may observe at most %d distinct keys and "
                                 "prefixes" % limit)
            added = len(prefix.encode("utf-8")) + sum(
                len(key.encode("utf-8")) + len(value)
                for key, value in result.items())
            if self._bytes + added > RevisionStore.MAX_OBSERVATION_BYTES:
                raise ValueError("observed keys, prefixes and values exceed 1 MiB")
            self._prefixes[prefix] = dict(result)
            self._bytes += added
        return dict(result)

    def save(self, payload):
        """Publish the compiled bytes as a candidate and end the build."""
        self._ensure_active()
        if not isinstance(payload, bytes) \
                or len(payload) > RevisionStore.MAX_PAYLOAD_BYTES:
            raise ValueError("payload must be bytes of at most 1 MiB")
        if not self._points and not self._prefixes:
            raise ValueError("cannot save a build before any successful read")
        store = self._store
        with store._transaction(write=True) as db:
            self._view_rev(db)
            if db.execute("SELECT COUNT(*) FROM candidates").fetchone()[0] \
                    >= store.MAX_CANDIDATES:
                raise ValueError("candidate store is full")
            cid = db.execute("INSERT INTO candidates(payload) VALUES (?)",
                             (payload,)).lastrowid
            db.executemany("INSERT INTO obs_points VALUES (?, ?, ?)",
                           ((cid, key, value)
                            for key, value in self._points.items()))
            db.executemany("INSERT INTO obs_prefixes VALUES (?, ?)",
                           ((cid, prefix) for prefix in self._prefixes))
            db.executemany("INSERT INTO obs_members VALUES (?, ?, ?, ?)",
                           ((cid, prefix, key, value)
                            for prefix, members in self._prefixes.items()
                            for key, value in members.items()))
        self._ended = True
        return cid
