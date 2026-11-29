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

A managed allocation can additionally be mirrored into a separate, dedicated
SQLite file through ``RouteMirror`` / ``prepare_route_mirror()`` /
``sync_route_mirror()``.  The mirror process only ever opens its own file; the
two-phase delivery (persist on the target, then acknowledge on the source)
keeps every delivered revision durable and makes the source retain managed
history until the mirror has acknowledged it, so a backlogged mirror applies
ordinary backpressure via ``HistoryFull``.

Finally ``ShardPair`` runs two independent stores (``east`` and ``west``)
plus a small control file as one deployment unit.  A cross-shard batch is
durably prepared on both shards before an atomic decision publishes it; the
control file only keeps identities, the shared-pool occupancy counters and
batch decisions, never config or history payloads.  Ordinary writes on a
healthy shard keep working while the other shard is unreachable, provided
they stay compatible with every possible outcome of an undecided batch.
"""

import base64
import hashlib
import json
import os
import re
import sqlite3
import uuid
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
                CREATE TABLE IF NOT EXISTS store_identity (
                    id INTEGER PRIMARY KEY CHECK (id = 1), uuid TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS mirror_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    source_uuid TEXT NOT NULL,
                    mirror_uuid TEXT NOT NULL,
                    start_rev INTEGER NOT NULL,
                    phase TEXT NOT NULL,
                    delivered_rev INTEGER NOT NULL,
                    acked_rev INTEGER NOT NULL,
                    committed INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS cross_staging (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    batch_id TEXT NOT NULL,
                    changes BLOB NOT NULL,
                    commit_rev INTEGER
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

    # A managed key is one under the two literal managed prefixes.
    _MANAGED_KEY = ("(%s OR %s)" % (
        "substr(history.key, 1, %d) = '%s'" % (len(POOL_PREFIX), POOL_PREFIX),
        "substr(history.key, 1, %d) = '%s'" % (len(ROUTE_PREFIX), ROUTE_PREFIX)))

    # A history row is retained when it is the newest version of its key (the
    # current read), the newest version at any open view's revision, an
    # unacknowledged event for a subscription whose literal prefix matches, or
    # a managed version the registered route mirror still has to deliver.
    #
    # The mirror splits into two obligations:
    #   * the registered starting cut is pinned physically across restarts and
    #     compact() until the snapshot is acknowledged, but never costs budget
    #     (the "at most one extra starting cut" allowance);
    #   * every managed commit past the acknowledged point is pinned and also
    #     counts against the history budget like an unacknowledged event.
    _MIRROR_SNAPSHOT_FREE = """(
            (SELECT ms.phase FROM mirror_state AS ms WHERE ms.id = 1) = 'snapshot'
            AND %s
            AND history.rev <= (
                SELECT ms2.start_rev FROM mirror_state AS ms2 WHERE ms2.id = 1
            )
        )""" % _MANAGED_KEY

    # Managed commits past the acknowledged point are pinned and count against
    # the history budget like unacknowledged subscription events.  The mirror
    # replays per-commit events (never a replacement with the current value),
    # so an older managed row that still belongs to an unacknowledged event
    # must stay even when a newer version of the same key exists.  Rows at or
    # below the acknowledged point are released; the newest row of every key
    # is already covered by the current-read branch of the retention union.
    _MIRROR_BUDGET = """(
            %s
            AND history.rev > (
                SELECT CASE ms.phase
                    WHEN 'snapshot' THEN ms.start_rev
                    ELSE ms.acked_rev
                END
                FROM mirror_state AS ms WHERE ms.id = 1
            )
            AND EXISTS (
                SELECT 1 FROM history AS newer
                WHERE newer.key = history.key AND newer.rev > history.rev
            )
        )""" % _MANAGED_KEY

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
        OR %s
        OR %s
    )""" % (_MIRROR_SNAPSHOT_FREE, _MIRROR_BUDGET)

    # The subset of the retention union that occupies the history budget:
    # the snapshot pin above is deliberately excluded.
    _BUDGET_KEEP = """(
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
        OR %s
    )""" % _MIRROR_BUDGET

    def _required_count(self, db):
        return db.execute(
            "SELECT COUNT(*) FROM history WHERE " + self._BUDGET_KEEP).fetchone()[0]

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

    def _commit_apply(self, db, rows):
        """Validate and commit one already-shape-checked batch inside ``db``.

        This is the in-transaction core shared by :meth:`apply` and by the
        shard-pair two-phase machinery: managed integrity, the history budget
        (with immediate reclamation) and the clock advance are exactly the
        rules an ordinary write would run.  Raising rolls the caller's
        transaction (or savepoint) back without consuming a revision.
        """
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

    def apply(self, changes):
        """Commit a nonempty batch at one revision; None represents deletion."""
        rows = tuple(changes.items())
        if not rows or any(
            not isinstance(k, str) or not k or (v is not None and not isinstance(v, bytes))
            for k, v in rows
        ):
            raise ValueError("expected nonempty string keys and byte values or tombstones")
        with self._transaction(write=True) as db:
            return self._commit_apply(db, rows)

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
    # managed route mirror: registration and two-phase delivery

    def _store_uuid(self, db):
        """Return this database's persistent identity, creating it once."""
        row = db.execute("SELECT uuid FROM store_identity WHERE id = 1").fetchone()
        if row is not None:
            return row[0]
        new_uuid = uuid.uuid4().hex
        db.execute("INSERT INTO store_identity(id, uuid) VALUES (1, ?)",
                   (new_uuid,))
        return new_uuid

    def identity(self):
        """Return the persistent identity of this database (creating it once)."""
        with self._transaction(write=True) as db:
            return self._store_uuid(db)

    @staticmethod
    def _managed_rows_at(db, rev):
        """All visible managed (key, value) rows at revision rev, key ordered."""
        rows = {}
        for prefix in (RevisionStore.POOL_PREFIX, RevisionStore.ROUTE_PREFIX):
            rows.update(RevisionStore._visible_members(db, prefix, rev))
        return sorted(rows.items())

    @staticmethod
    def _mirror_state(db):
        return db.execute(
            "SELECT source_uuid, mirror_uuid, start_rev, phase, "
            "delivered_rev, acked_rev, committed FROM mirror_state WHERE id = 1"
        ).fetchone()

    def prepare_route_mirror(self, mirror):
        """Register a dedicated mirror file; return the starting revision S.

        Requires both route integrity and a history budget.  Registration
        never produces a config revision and the starting cut itself does not
        cost extra budget; re-registering the same source/target pair after a
        restart returns the original S without resetting progress.
        """
        if not isinstance(mirror, RouteMirror):
            raise ValueError("mirror must be a RouteMirror instance")
        with self._transaction(write=True) as db:
            if not self._integrity_enabled(db):
                raise RuntimeError("route integrity is not enabled")
            if self._budget_limit(db) is None:
                raise RuntimeError("a history budget is required for route mirrors")
            source_uuid = self._store_uuid(db)
            mirror_id = mirror.identity
            state = self._mirror_state(db)
            if state is not None:
                bound_source, bound_mirror, start_rev = state[0], state[1], state[2]
                if bound_mirror != mirror_id:
                    raise ValueError("this source is already bound to another mirror")
                mirror._check_source(source_uuid)
                return start_rev
            mirror._check_source(source_uuid, register=True)
            start_rev = self._revision(db)
            db.execute(
                "INSERT INTO mirror_state(id, source_uuid, mirror_uuid, "
                "start_rev, phase, delivered_rev, acked_rev) "
                "VALUES (1, ?, ?, ?, 'snapshot', 0, 0)",
                (source_uuid, mirror_id, start_rev))
            return start_rev

    @staticmethod
    def _pending_delivery(state):
        """Return (kind, revision) when the target committed but the source
        has not acknowledged it yet, otherwise None."""
        _source, _mirror, start_rev, phase, delivered_rev, acked_rev, committed = state
        if not committed:
            return None
        if phase == "snapshot":
            return ("snapshot", start_rev)
        return ("change", delivered_rev)

    def _confirm_delivery(self, db, state):
        """Finish the source-side acknowledgement of an already delivered unit."""
        _source, _mirror, start_rev, phase, delivered_rev, _acked, _committed = state
        if phase == "snapshot":
            db.execute(
                "UPDATE mirror_state SET phase = 'tracking', "
                "delivered_rev = ?, acked_rev = ?, committed = 0 WHERE id = 1",
                (start_rev, start_rev))
        else:
            db.execute(
                "UPDATE mirror_state SET acked_rev = ?, committed = 0 "
                "WHERE id = 1", (delivered_rev,))

    def sync_route_mirror(self, mirror, *, checkpoint=None):
        """Deliver exactly one unit to the mirror, or finish a pending ack.

        Returns ``("snapshot", S)`` for the initial full delivery,
        ``("change", revision)`` for a managed commit, and ``None`` when the
        mirror is already level with the source.
        """
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable or None")
        if not isinstance(mirror, RouteMirror):
            raise ValueError("mirror must be a RouteMirror instance")
        with self._transaction(write=True) as db:
            state = self._mirror_state(db)
            if state is None:
                raise RuntimeError("route mirror is not registered")
            source_uuid, mirror_id, start_rev = state[0], state[1], state[2]
            if mirror_id != mirror.identity:
                raise ValueError("mirror does not match the registered target")
            mirror._check_source(source_uuid)

            # Crash recovery: the target already committed this unit; only the
            # source-side acknowledgement remains.  Never republish, never call
            # the checkpoint callback, never touch an ordinary subscription.
            pending = self._pending_delivery(state)
            if pending is not None:
                self._confirm_delivery(db, state)
                return pending

            now = self._revision(db)
            if state[3] == "snapshot":
                kind, revision, delivered = (
                    "snapshot", start_rev, start_rev)
                payload = self._managed_rows_at(db, start_rev)
            else:
                row = db.execute(
                    "SELECT MIN(rev) FROM history WHERE rev > ? AND ("
                    + self._MANAGED_KEY + ")", (state[5],)).fetchone()
                if row is None or row[0] is None or row[0] > now:
                    return None                       # empty poll: no callback
                revision = row[0]
                changes = db.execute(
                    "SELECT key, value FROM history WHERE rev = ? AND ("
                    + self._MANAGED_KEY + ") ORDER BY key",
                    (revision,)).fetchall()
                kind, delivered = "change", revision
                payload = changes

        # The target commit is its own transaction on the independent file.
        # A crash before it leaves the source state untouched; a crash after it
        # but before the next transaction is healed as a pending delivery.
        if checkpoint is not None:
            checkpoint("before_commit", kind, revision)
        if kind == "snapshot":
            mirror._publish_snapshot(revision, payload)
        else:
            mirror._apply_change(revision, payload)
        with self._transaction(write=True) as db:
            state = self._mirror_state(db)
            if source_uuid != state[0] or mirror_id != state[1]:
                raise ValueError("mirror binding changed during delivery")
            if self._pending_delivery(state) is not None:
                raise RuntimeError("another delivery is already awaiting acknowledgement")
            db.execute(
                "UPDATE mirror_state SET delivered_rev = ?, committed = 1 "
                "WHERE id = 1", (delivered,))
        if checkpoint is not None:
            checkpoint("after_commit", kind, revision)
        with self._transaction(write=True) as db:
            state = self._mirror_state(db)
            self._confirm_delivery(db, state)
        return (kind, revision)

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

class RouteMirror:
    """A dedicated SQLite file holding managed pool/route deliveries.

    The mirror only opens its own file and never touches the source database.
    Before the first delivery has been committed ``read()`` returns ``None``;
    afterwards it returns ``(source_revision, pools, routes)`` where ``pools``
    maps a pool name to its integer capacity and ``routes`` maps a route name
    to ``{"target": str, "fallbacks": [str, ...]}``.  The watermark and the
    config in one read always come from the same committed delivery.
    """

    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(self.path, timeout=30)) as db, db:
            db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS mirror_meta (
                    name TEXT PRIMARY KEY, value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS mirror_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    source_uuid TEXT,
                    source_rev INTEGER NOT NULL,
                    delivered INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS pool_config (
                    name TEXT PRIMARY KEY, capacity INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS route_config (
                    name TEXT PRIMARY KEY,
                    target TEXT NOT NULL,
                    fallbacks TEXT NOT NULL
                );
                COMMIT;
            """)
            row = db.execute(
                "SELECT value FROM mirror_meta WHERE name = 'mirror_uuid'"
            ).fetchone()
            if row is None:
                self._uuid = uuid.uuid4().hex
                db.execute(
                    "INSERT INTO mirror_meta(name, value) VALUES ('mirror_uuid', ?)",
                    (self._uuid,))
            else:
                self._uuid = row[0]

    @property
    def identity(self):
        return self._uuid

    @contextmanager
    def _transaction(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=30)) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    def _check_source(self, source_uuid, register=False):
        """Verify the binding to ``source_uuid``; bind on first registration."""
        with self._transaction(write=True) as db:
            row = db.execute(
                "SELECT source_uuid FROM mirror_state WHERE id = 1").fetchone()
            bound = None if row is None else row[0]
            if bound is None:
                if not register:
                    raise ValueError("mirror has no registered source yet")
                db.execute(
                    "INSERT INTO mirror_state(id, source_uuid, source_rev, "
                    "delivered) VALUES (1, ?, 0, 0)", (source_uuid,))
                return None
            if bound != source_uuid:
                raise ValueError(
                    "mirror already carries deliveries from another source")
            return None

    def _publish_snapshot(self, revision, rows):
        """Replace the whole managed config with one complete starting cut."""
        pools = []
        routes = []
        for key, value in rows:
            if key.startswith(RevisionStore.POOL_PREFIX):
                name, capacity = RevisionStore._parse_pool(key, value)
                pools.append((name, capacity))
            else:
                name, target, fallbacks = RevisionStore._parse_route(key, value)
                routes.append((name, target, json.dumps(fallbacks,
                                                        separators=(",", ":"))))
        with self._transaction(write=True) as db:
            db.execute("DELETE FROM pool_config")
            db.execute("DELETE FROM route_config")
            db.executemany("INSERT INTO pool_config(name, capacity) VALUES (?, ?)",
                           pools)
            db.executemany(
                "INSERT INTO route_config(name, target, fallbacks) VALUES (?, ?, ?)",
                routes)
            db.execute(
                "UPDATE mirror_state SET source_rev = ?, delivered = 1 "
                "WHERE id = 1", (revision,))

    def _apply_change(self, revision, changes):
        """Apply one source batch atomically, preserving its key ordering."""
        pool_writes = []
        pool_deletes = []
        route_writes = []
        route_deletes = []
        for key, value in changes:
            if key.startswith(RevisionStore.POOL_PREFIX):
                if value is None:
                    pool_deletes.append(key[len(RevisionStore.POOL_PREFIX):])
                else:
                    name, capacity = RevisionStore._parse_pool(key, value)
                    pool_writes.append((name, capacity))
            else:
                name = key[len(RevisionStore.ROUTE_PREFIX):]
                if value is None:
                    route_deletes.append(name)
                else:
                    name, target, fallbacks = RevisionStore._parse_route(key, value)
                    route_writes.append(
                        (name, target, json.dumps(fallbacks,
                                                  separators=(",", ":"))))
        with self._transaction(write=True) as db:
            db.executemany(
                "INSERT OR REPLACE INTO pool_config(name, capacity) VALUES (?, ?)",
                pool_writes)
            db.executemany("DELETE FROM pool_config WHERE name = ?",
                           ((name,) for name in pool_deletes))
            db.executemany(
                "INSERT OR REPLACE INTO route_config(name, target, fallbacks) "
                "VALUES (?, ?, ?)", route_writes)
            db.executemany("DELETE FROM route_config WHERE name = ?",
                           ((name,) for name in route_deletes))
            db.execute(
                "UPDATE mirror_state SET source_rev = ?, delivered = 1 "
                "WHERE id = 1", (revision,))

    def read(self):
        """Return the last delivered config, or None before the first delivery."""
        with self._transaction() as db:
            row = db.execute(
                "SELECT source_rev, delivered FROM mirror_state WHERE id = 1"
            ).fetchone()
            if row is None or not row[1]:
                return None
            revision = row[0]
            pools = {name: capacity for name, capacity in db.execute(
                "SELECT name, capacity FROM pool_config ORDER BY name")}
            routes = {
                name: {"target": target,
                       "fallbacks": json.loads(fallbacks)}
                for name, target, fallbacks in db.execute(
                    "SELECT name, target, fallbacks FROM route_config "
                    "ORDER BY name")}
            return (revision, pools, routes)




# ----------------------------------------------------------------------
# shard pairs: cross-shard publish over two independent RevisionStores
# ----------------------------------------------------------------------

class SharedCapacity(Exception):
    """A write would make more routes target the shared pool than allowed."""

    def __init__(self, limit):
        super().__init__("shared pool capacity %d exceeded" % limit)
        self.limit = limit


class ShardUnavailable(Exception):
    """The named shard's file currently cannot be opened."""

    def __init__(self, shard):
        super().__init__("shard %r is temporarily unavailable" % shard)
        self.shard = shard


class BatchBusy(Exception):
    """Another cross-shard batch is still awaiting its final decision."""

    def __init__(self, batch_id):
        super().__init__("batch %r is still undecided" % batch_id)
        self.batch_id = batch_id


class PendingConflict(Exception):
    """A local write is legal today but breaks the prepared cross batch."""

    def __init__(self, reason):
        super().__init__("pending cross batch would break: %s" % reason)
        self.reason = reason


class _ShardHandle:
    """The public handle returned by :meth:`ShardPair.shard`.

    Every call is served solely from this shard's own file; when the other
    shard is unavailable it is never touched.  The methods mirror
    :class:`RevisionStore` exactly, adding only the prepared-batch admission
    rules for the operations that can disturb one (``apply``/``open_view``).
    """

    def __init__(self, pair, name):
        self._pair = pair
        self._name = name

    def apply(self, changes):
        return self._pair._local_apply(self._name, changes)

    def read_many(self, keys, *, view=None):
        return self._pair._shard(self._name).read_many(keys, view=view)

    def open_view(self):
        return self._pair._local_open_view(self._name)

    def close_view(self, view):
        return self._pair._shard(self._name).close_view(view)

    def subscribe(self, prefix):
        return self._pair._shard(self._name).subscribe(prefix)

    def poll(self, feed, max_batches):
        return self._pair._shard(self._name).poll(feed, max_batches)

    def ack_feed(self, feed, revision):
        return self._pair._shard(self._name).ack_feed(feed, revision)

    def close_feed(self, feed):
        return self._pair._shard(self._name).close_feed(feed)

    def compact(self):
        return self._pair._shard(self._name).compact()


class ShardPair:
    """Two revision shards plus one control file, managed as one unit.

    The control file only records identities, the shared-pool occupancy
    counters and cross-shard batch decisions.  It never holds configuration or
    history payloads: an unavailable shard can never be answered from the
    control file.  Each shard keeps its own key/value history, views, feeds
    and (while prepared) its single staging copy of the pending batch.
    """

    SHARDS = ("east", "west")
    MAX_BATCH_KEYS = 16
    MAX_KEY_BYTES = 256
    MAX_BATCH_BYTES = 64 * 1024
    MAX_BATCH_ID_LEN = 64
    MAX_REPLAY_CREDENTIALS = 64
    MAX_READ_KEYS = 256
    SHARED_POOL = "shared"
    _BATCH_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
    _ACTIVE_STATES = ("preparing", "prepared", "committing")

    def __init__(self, control_path, east_path, west_path, *, shared_limit):
        if isinstance(shared_limit, bool) or not isinstance(shared_limit, int) \
                or not 1 <= shared_limit <= RevisionStore.MAX_POOL_CAPACITY:
            raise ValueError("shared_limit must be an integer between 1 and %d"
                             % RevisionStore.MAX_POOL_CAPACITY)
        paths = [os.fspath(control_path), os.fspath(east_path),
                 os.fspath(west_path)]
        if any(not isinstance(p, str) or not p for p in paths):
            raise ValueError("all three paths must be nonempty path strings")
        if len(set(os.path.abspath(p) for p in paths)) != 3:
            raise ValueError("control, east and west paths must be distinct")
        self.control_path = paths[0]
        self.paths = {"east": paths[1], "west": paths[2]}
        self.shared_limit = shared_limit
        self._stores = {}
        self._unavailable = set()
        self._handles = {name: _ShardHandle(self, name) for name in self.SHARDS}
        self._init_control()
        self._reconcile_on_open()

    # ------------------------------------------------------------------
    # storage plumbing

    @contextmanager
    def _control(self, write=False):
        with closing(sqlite3.connect(self.control_path, timeout=30)) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    def _init_control(self):
        parent = os.path.dirname(os.path.abspath(self.control_path))
        if not os.path.isdir(parent):
            raise ValueError("control directory does not exist: %s" % parent)
        fresh = not os.path.exists(self.control_path)
        with closing(sqlite3.connect(self.control_path, timeout=30)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS pair_meta (
                    name TEXT PRIMARY KEY, value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shard_state (
                    name TEXT PRIMARY KEY,
                    path TEXT NOT NULL,
                    uuid TEXT NOT NULL,
                    shared_count INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS batches (
                    batch_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    east_hash TEXT NOT NULL,
                    west_hash TEXT NOT NULL,
                    east_delta INTEGER NOT NULL,
                    west_delta INTEGER NOT NULL,
                    east_rev INTEGER,
                    west_rev INTEGER
                );
            """)
            if fresh:
                db.execute("INSERT INTO pair_meta(name, value) VALUES (?, ?)",
                           ("shared_limit", str(self.shared_limit)))

    def _open_shard(self, name):
        """Open (or verify) one shard, honoring the no-auto-create rule."""
        if name in self._stores:
            return self._stores[name]
        path = self.paths[name]
        if not os.path.exists(path):
            self._unavailable.add(name)
            raise ShardUnavailable(name)
        try:
            store = RevisionStore(path)
            with store._transaction() as db:
                if store._budget_limit(db) is None:
                    raise ValueError(
                        "shard %r has no history budget enabled" % name)
                if not store._integrity_enabled(db):
                    raise ValueError(
                        "shard %r has no managed route integrity enabled" % name)
                store_uuid = store._store_uuid(db)
        except (sqlite3.Error, OSError) as exc:
            self._unavailable.add(name)
            raise ShardUnavailable(name) from exc
        self._unavailable.discard(name)
        self._stores[name] = store
        return store

    def _shard(self, name):
        try:
            return self._open_shard(name)
        except ShardUnavailable:
            raise
        except (sqlite3.Error, OSError) as exc:
            self._unavailable.add(name)
            self._stores.pop(name, None)
            raise ShardUnavailable(name) from exc

    def shard(self, name):
        """Return the exclusive handle for ``"east"`` or ``"west"``."""
        if name not in self.SHARDS:
            raise ValueError("unknown shard %r; expected 'east' or 'west'" % name)
        return self._handles[name]

    def _reconcile_on_open(self):
        """Bind/verify shard identities and finish any interrupted decision."""
        with self._control(write=True) as ctl:
            row = ctl.execute(
                "SELECT value FROM pair_meta WHERE name = 'shared_limit'").fetchone()
            if row is None:
                raise ValueError("control file is missing pair metadata")
            if int(row[0]) != self.shared_limit:
                raise ValueError(
                    "shared_limit %d does not match the registered limit %s"
                    % (self.shared_limit, row[0]))
            registered = {name: (path, uuid_) for name, path, uuid_, _count in
                          ctl.execute(
                              "SELECT name, path, uuid, shared_count FROM shard_state")}
            if not registered:
                self._register_shards(ctl)
            else:
                for name in self.SHARDS:
                    path, bound_uuid = registered[name]
                    if os.path.abspath(path) != os.path.abspath(self.paths[name]):
                        raise ValueError(
                            "shard %r path does not match the registered file" % name)
                    if os.path.exists(self.paths[name]):
                        store = self._open_shard(name)
                        if store.identity() != bound_uuid:
                            raise ValueError(
                                "file at shard %r path is not the registered shard"
                                % name)
            self._reconcile_batches(ctl)
            # Refresh counters for every reachable shard; an unavailable
            # shard's last known count simply remains in the control file.
            for name in self.SHARDS:
                if name in self._unavailable or name not in self._stores:
                    continue
                count = self._shared_count(self._stores[name])
                ctl.execute(
                    "UPDATE shard_state SET shared_count = ? WHERE name = ?",
                    (count, name))

    def _register_shards(self, ctl):
        identities = {}
        counts = {}
        for name in self.SHARDS:
            store = self._open_shard(name)
            identities[name] = store.identity()
            counts[name] = self._shared_count(store)
        if sum(counts.values()) > self.shared_limit:
            raise SharedCapacity(self.shared_limit)
        ctl.executemany(
            "INSERT INTO shard_state(name, path, uuid, shared_count) "
            "VALUES (?, ?, ?, ?)",
            ((name, os.path.abspath(self.paths[name]), identities[name],
              counts[name]) for name in self.SHARDS))

    def _reconcile_batches(self, ctl):
        """Resolve batch rows left behind by a killed process."""
        rows = ctl.execute(
            "SELECT batch_id, state FROM batches").fetchall()
        active = {batch_id: state for batch_id, state in rows
                  if state in self._ACTIVE_STATES}
        # A 'preparing' row means the process died before both shards finished
        # durable preparation: it has no effect and must not occupy the id.
        for batch_id, state in list(active.items()):
            if state == "preparing":
                ctl.execute("DELETE FROM batches WHERE batch_id = ?", (batch_id,))
                active.pop(batch_id)
        if len(active) > 1:
            raise RuntimeError("control file holds multiple undecided batches")
        for name in self.SHARDS:
            if name in self._unavailable or name not in self._stores:
                continue
            store = self._stores[name]
            srow = self._staging_row(store)
            if not active:
                if srow is not None:
                    self._clear_staging(store)
                continue
            batch_id, state = next(iter(active.items()))
            if srow is None:
                if state == "preparing":
                    continue
                raise RuntimeError(
                    "undecided batch %r has no staging on shard %r"
                    % (batch_id, name))
            if srow[0] != batch_id:
                # Staging belonging to a batch whose decision row never made it.
                self._clear_staging(store)
                continue
            if state == "committing":
                self._heal_committing(ctl, name, store, batch_id, srow)
        if len(active) == 1:
            batch_id, state = next(iter(active.items()))
            if state == "committing":
                self._finish_committing_if_complete(ctl, batch_id)

    def _heal_committing(self, ctl, name, store, batch_id, srow):
        _staged_id, payload, commit_rev = srow
        if commit_rev is not None:
            return                      # this shard already published
        changes = self._load_changes(payload)
        with store._transaction(write=True) as db:
            rev = store._commit_apply(db, tuple(changes.items()))
            db.execute("UPDATE cross_staging SET commit_rev = ? WHERE id = 1",
                       (rev,))

    def _finish_committing_if_complete(self, ctl, batch_id):
        revs = {}
        for name in self.SHARDS:
            if name not in self._stores:
                return                  # missing shard: keep waiting
            row = self._staging_row(self._stores[name])
            if row is None or row[0] != batch_id or row[2] is None:
                return
            revs[name] = row[2]
        ctl.execute(
            "UPDATE batches SET state = 'committed', east_rev = ?, "
            "west_rev = ? WHERE batch_id = ?",
            (revs["east"], revs["west"], batch_id))
        ctl.execute(
            "UPDATE shard_state SET shared_count = shared_count + "
            "(SELECT east_delta FROM batches WHERE batch_id = ?) "
            "WHERE name = 'east'", (batch_id,))
        ctl.execute(
            "UPDATE shard_state SET shared_count = shared_count + "
            "(SELECT west_delta FROM batches WHERE batch_id = ?) "
            "WHERE name = 'west'", (batch_id,))
        for name in self.SHARDS:
            self._clear_staging(self._stores[name])

    # ------------------------------------------------------------------
    # small shared helpers

    @staticmethod
    def _dump_changes(changes):
        """JSON-safe encoding; tombstones are [null], values base64 bytes."""
        doc = [[key, None if value is None else base64.b64encode(value).decode("ascii")]
               for key, value in sorted(changes.items())]
        return json.dumps(doc, separators=(",", ":")).encode("utf-8")

    @staticmethod
    def _load_changes(payload):
        doc = json.loads(payload.decode("utf-8"))
        return {key: (None if value is None else base64.b64decode(value))
                for key, value in doc}

    @staticmethod
    def _encode_changes(changes):
        """Canonical bytes for a change mapping; dict order is irrelevant."""
        parts = []
        for key in sorted(changes):
            value = changes[key]
            parts.append(b"k" + key.encode("utf-8"))
            parts.append(b"d" if value is None else b"v" + base64.b64encode(value))
        return b"\x1f".join(parts)

    @classmethod
    def _changes_hash(cls, changes):
        return hashlib.sha256(cls._encode_changes(changes)).hexdigest()

    @staticmethod
    def _staging_row(store):
        with store._transaction() as db:
            return db.execute(
                "SELECT batch_id, changes, commit_rev FROM cross_staging "
                "WHERE id = 1").fetchone()

    @staticmethod
    def _write_staging(db, batch_id, payload):
        db.execute("DELETE FROM cross_staging")
        db.execute(
            "INSERT INTO cross_staging(id, batch_id, changes) VALUES (1, ?, ?)",
            (batch_id, payload))

    @staticmethod
    def _clear_staging(store):
        with store._transaction(write=True) as db:
            db.execute("DELETE FROM cross_staging")

    def _shared_count(self, store, db=None):
        """Routes whose current target is the literal pool 'shared'."""
        if db is None:
            with store._transaction() as own:
                return self._shared_count(store, own)
        rev = store._revision(db)
        routes = store._visible_members(db, RevisionStore.ROUTE_PREFIX, rev)
        count = 0
        for key, value in routes.items():
            _name, target, _fb = RevisionStore._parse_route(key, value)
            if target == self.SHARED_POOL:
                count += 1
        return count

    def _shared_delta(self, store, db, rows):
        """Signed change in this shard's shared occupancy from ``rows``."""
        if not any(key.startswith(RevisionStore.ROUTE_PREFIX) for key, _ in rows):
            return 0
        rev = store._revision(db)
        current = store._visible_members(db, RevisionStore.ROUTE_PREFIX, rev)
        simulated = dict(current)
        for key, value in rows:
            if not key.startswith(RevisionStore.ROUTE_PREFIX):
                continue
            if value is None:
                simulated.pop(key, None)
            else:
                simulated[key] = value

        def shared_routes(mapping):
            total = 0
            for key, value in mapping.items():
                _name, target, _fb = RevisionStore._parse_route(key, value)
                if target == self.SHARED_POOL:
                    total += 1
            return total

        return shared_routes(simulated) - shared_routes(current)

    def _control_counts(self, ctl):
        return {name: count for name, count in ctl.execute(
            "SELECT name, shared_count FROM shard_state")}

    def _active_batch(self, ctl):
        return ctl.execute(
            "SELECT batch_id, state, east_hash, west_hash, east_delta, "
            "west_delta FROM batches WHERE state IN ('prepared', 'committing')"
        ).fetchone()

    # ------------------------------------------------------------------
    # admission checks for ordinary local operations

    @staticmethod
    def _shape_checked(changes):
        rows = tuple(changes.items())
        if not rows or any(
            not isinstance(k, str) or not k
            or (v is not None and not isinstance(v, bytes))
            for k, v in rows
        ):
            raise ValueError(
                "expected nonempty string keys and byte values or tombstones")
        return rows

    @staticmethod
    def _check_pending_touch(staged_items, rows):
        staged_keys = {key for key, _value in staged_items}
        if any(key in staged_keys for key, _value in rows):
            raise PendingConflict("key")

    def _check_pending_integrity(self, store, db, staged_items):
        try:
            rev = store._revision(db)
            pools = store._visible_members(db, RevisionStore.POOL_PREFIX, rev)
            routes = store._visible_members(db, RevisionStore.ROUTE_PREFIX, rev)
            for key, value in staged_items:
                if key.startswith(RevisionStore.POOL_PREFIX):
                    section = pools
                elif key.startswith(RevisionStore.ROUTE_PREFIX):
                    section = routes
                else:
                    continue
                if value is None:
                    section.pop(key, None)
                else:
                    section[key] = value
            RevisionStore._validate_alloc_config(pools, routes)
        except InvalidAllocation:
            raise PendingConflict("integrity")

    def _check_write_then_pending_history(self, store, db, rows, staged_items):
        limit = store._budget_limit(db)
        if limit is None:
            return
        db.execute("SAVEPOINT pending_probe")
        try:
            store._commit_apply(db, rows)
            try:
                store._commit_apply(db, staged_items)
            except HistoryFull:
                raise PendingConflict("history")
            except InvalidAllocation:
                # The static integrity overlay already covers this, but keep
                # the precedence explicit if the simulated commit reaches it.
                raise PendingConflict("integrity")
            if store._required_count(db) > limit:
                raise PendingConflict("history")
        finally:
            db.execute("ROLLBACK TO pending_probe")
            db.execute("RELEASE SAVEPOINT pending_probe")

    def _check_view_then_pending_history(self, store, db, staged_items):
        limit = store._budget_limit(db)
        if limit is None:
            return
        rev = store._revision(db)
        db.execute("SAVEPOINT pending_probe")
        try:
            db.execute("INSERT INTO views(rev) VALUES (?)", (rev,))
            try:
                store._commit_apply(db, staged_items)
            except HistoryFull:
                raise PendingConflict("history")
            except InvalidAllocation:
                raise PendingConflict("integrity")
            if store._required_count(db) > limit:
                raise PendingConflict("history")
        finally:
            db.execute("ROLLBACK TO pending_probe")
            db.execute("RELEASE SAVEPOINT pending_probe")

    def _pending_from_row(self, active, staging):
        """Build (active, staged item rows) from already-fetched rows."""
        if active is None or staging is None or staging[0] != active[0]:
            return None
        return active, tuple(self._load_changes(staging[1]).items())

    def _check_pending_shared(self, ctl, name, active, db, store, rows):
        delta_idx = 4 if name == "east" else 5
        pending_delta = active[delta_idx]
        counts = self._control_counts(ctl)
        local_delta = self._shared_delta(store, db, rows)
        if sum(counts.values()) + local_delta + pending_delta > self.shared_limit:
            raise SharedCapacity(self.shared_limit)

    def _probe_local_write(self, name, store, db, rows, ctl, opening_view):
        """Run every admission rule; callers own both open transactions."""
        active = self._active_batch(ctl)
        if not opening_view:
            local_delta = self._shared_delta(store, db, rows)
            counts = self._control_counts(ctl)
            if sum(counts.values()) + local_delta > self.shared_limit:
                raise SharedCapacity(self.shared_limit)
        else:
            local_delta = 0
        if active is None:
            return local_delta
        staging = db.execute(
            "SELECT batch_id, changes FROM cross_staging WHERE id = 1").fetchone()
        pending = self._pending_from_row(active, staging)
        if pending is None:
            return local_delta
        active_row, staged_items = pending
        if not opening_view:
            self._check_pending_touch(staged_items, rows)      # reason: key
        self._check_pending_integrity(store, db, staged_items)  # reason: integrity
        if opening_view:
            self._check_view_then_pending_history(store, db, staged_items)
        else:
            self._check_write_then_pending_history(store, db, rows, staged_items)
        if not opening_view:
            self._check_pending_shared(ctl, name, active_row, db, store, rows)
        return local_delta

    def _local_apply(self, name, changes):
        store = self._shard(name)
        rows = self._shape_checked(changes)

        # Phase 1: every check runs inside the shard's own write transaction,
        # reading control state through a separate, read-only connection.  The
        # control file is never written while a shard write lock is held, so
        # the two files cannot deadlock against each other.
        with store._transaction(write=True) as db:
            db.execute("SAVEPOINT local_probe")
            try:
                store._commit_apply(db, rows)
            except BaseException:
                db.execute("ROLLBACK TO local_probe")
                db.execute("RELEASE SAVEPOINT local_probe")
                raise
            db.execute("ROLLBACK TO local_probe")
            db.execute("RELEASE SAVEPOINT local_probe")
            with self._control() as ctl:
                local_delta = self._probe_local_write(
                    name, store, db, rows, ctl, False)
            # All admission rules passed: really commit on this shard.
            rev = store._commit_apply(db, rows)

        # Phase 2: move the shared counter in its own control transaction.
        if local_delta:
            with self._control(write=True) as ctl:
                ctl.execute(
                    "UPDATE shard_state SET shared_count = shared_count + ? "
                    "WHERE name = ?", (local_delta, name))
        return rev

    def _local_open_view(self, name):
        store = self._shard(name)
        with store._transaction(write=True) as db:
            if db.execute("SELECT COUNT(*) FROM views").fetchone()[0] \
                    >= RevisionStore.MAX_VIEWS:
                raise ValueError("too many open views")
            with self._control() as ctl:
                self._probe_local_write(name, store, db, (), ctl, True)
            return db.execute(
                "INSERT INTO views(rev) VALUES (?)",
                (store._revision(db),)).lastrowid

    # ------------------------------------------------------------------
    # cross-shard publish

    @staticmethod
    def _validate_batch_map(changes, label):
        if not isinstance(changes, dict) or not changes:
            raise ValueError("%s changes must be a nonempty mapping" % label)
        if len(changes) > ShardPair.MAX_BATCH_KEYS:
            raise ValueError("a cross batch may touch at most %d keys per shard"
                             % ShardPair.MAX_BATCH_KEYS)
        total = 0
        for key, value in changes.items():
            if not isinstance(key, str) or not key \
                    or (value is not None and not isinstance(value, bytes)):
                raise ValueError(
                    "expected nonempty string keys and byte values or tombstones")
            key_bytes = len(key.encode("utf-8"))
            if key_bytes > ShardPair.MAX_KEY_BYTES:
                raise ValueError("cross batch key exceeds %d UTF-8 bytes: %r"
                                 % (ShardPair.MAX_KEY_BYTES, key))
            total += key_bytes + (0 if value is None else len(value))
        if total > ShardPair.MAX_BATCH_BYTES:
            raise ValueError(
                "%s batch keys and values exceed %d KiB"
                % (label, ShardPair.MAX_BATCH_BYTES // 1024))

    def _validate_batch_id(self, batch_id):
        if not isinstance(batch_id, str) \
                or self._BATCH_ID_RE.fullmatch(batch_id) is None:
            raise ValueError(
                "batch_id must be 1-%d ASCII letters, digits, '-' or '_'"
                % self.MAX_BATCH_ID_LEN)

    def apply_cross(self, batch_id, east_changes, west_changes, *,
                    checkpoint=None):
        """Publish one batch over both shards, with crash-safe continuation."""
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable or None")
        self._validate_batch_id(batch_id)
        self._validate_batch_map(east_changes, "east")
        self._validate_batch_map(west_changes, "west")
        maps = {"east": east_changes, "west": west_changes}
        hashes = {name: self._changes_hash(maps[name]) for name in self.SHARDS}

        with self._control(write=True) as ctl:
            row = ctl.execute(
                "SELECT state, east_hash, west_hash, east_rev, west_rev "
                "FROM batches WHERE batch_id = ?", (batch_id,)).fetchone()
            if row is not None:
                state, east_hash, west_hash, east_rev, west_rev = row
                if east_hash != hashes["east"] or west_hash != hashes["west"]:
                    raise ValueError(
                        "batch %r was prepared with different changes" % batch_id)
                if state == "committed":
                    # Idempotent replay: no revision, no event, no callback;
                    # works even with one shard currently unavailable.
                    return (east_rev, west_rev)
                if state == "preparing":
                    # The previous process died before durable preparation.
                    ctl.execute("DELETE FROM batches WHERE batch_id = ?",
                                (batch_id,))
                    row = None
                # prepared/committing fall through below.
            if row is None:
                active = ctl.execute(
                    "SELECT batch_id FROM batches WHERE state IN "
                    "('prepared', 'committing')").fetchone()
                if active is not None:
                    raise BatchBusy(active[0])
                committed_count = ctl.execute(
                    "SELECT COUNT(*) FROM batches WHERE state = 'committed'").fetchone()[0]
                if committed_count >= self.MAX_REPLAY_CREDENTIALS:
                    raise OverflowError(
                        "replay credential table is full (%d committed batches)"
                        % self.MAX_REPLAY_CREDENTIALS)
                # Provisional reservation; swept as a no-op if we crash early.
                ctl.execute(
                    "INSERT INTO batches(batch_id, state, east_hash, west_hash, "
                    "east_delta, west_delta) VALUES (?, 'preparing', ?, ?, 0, 0)",
                    (batch_id, hashes["east"], hashes["west"]))
                starting = True
            else:
                starting = False

        # Starting or continuing an undecided batch needs both shards.
        for name in self.SHARDS:
            self._shard(name)

        if not starting:
            return self._continue_undecided(batch_id, checkpoint)

        # Durable preparation.  The probe and the staging write share one
        # shard transaction, so a concurrent local write cannot invalidate the
        # staging between validation and persistence.
        payloads = {}
        deltas = {}
        for name in self.SHARDS:
            store = self._stores[name]
            rows = tuple(maps[name].items())
            payload = self._dump_changes(maps[name])
            payloads[name] = payload
            with store._transaction(write=True) as db:
                db.execute("SAVEPOINT cross_probe")
                try:
                    store._commit_apply(db, rows)
                finally:
                    db.execute("ROLLBACK TO cross_probe")
                    db.execute("RELEASE SAVEPOINT cross_probe")
                deltas[name] = self._shared_delta(store, db, rows)
                self._write_staging(db, batch_id, payload)

        # The shared pool is one budget across both shards.  The check and the
        # state flip are one control transaction; staging cleanup on the shard
        # files happens in separate transactions (never while holding the
        # control write lock, so the two files cannot deadlock).
        with self._control(write=True) as ctl:
            counts = self._control_counts(ctl)
            over = counts["east"] + deltas["east"] \
                + counts["west"] + deltas["west"] > self.shared_limit
            if over:
                ctl.execute("DELETE FROM batches WHERE batch_id = ?",
                            (batch_id,))
            else:
                ctl.execute(
                    "UPDATE batches SET state = 'prepared', east_delta = ?, "
                    "west_delta = ? WHERE batch_id = ?",
                    (deltas["east"], deltas["west"], batch_id))
        if over:
            for name in self.SHARDS:
                self._clear_staging(self._stores[name])
            raise SharedCapacity(self.shared_limit)

        if checkpoint is not None:
            checkpoint("prepared")

        return self._commit_batch(batch_id, checkpoint)

    def _continue_undecided(self, batch_id, checkpoint):
        """Resume a 'prepared' or 'committing' row after reopen/retry."""
        with self._control(write=True) as ctl:
            state = ctl.execute(
                "SELECT state FROM batches WHERE batch_id = ?",
                (batch_id,)).fetchone()[0]
        if state == "committing":
            return self._resume_committing(batch_id, checkpoint)
        # Staging must still be present on both shards; a missing row means
        # the preparation never actually completed (preparing-style crash).
        for name in self.SHARDS:
            row = self._staging_row(self._stores[name])
            if row is None or row[0] != batch_id:
                raise RuntimeError(
                    "batch %r is marked prepared but shard %r lost its staging"
                    % (batch_id, name))
        return self._commit_batch(batch_id, checkpoint)

    def _commit_batch(self, batch_id, checkpoint):
        """Publish prepared staging on both shards and record the decision."""
        revs = {}
        for name in self.SHARDS:
            store = self._stores[name]
            with store._transaction(write=True) as db:
                srow = db.execute(
                    "SELECT changes, commit_rev FROM cross_staging "
                    "WHERE id = 1").fetchone()
                if srow is None:
                    raise RuntimeError(
                        "staging for batch %r is missing on shard %r"
                        % (batch_id, name))
                if srow[1] is not None:
                    # A previous process already published this shard.
                    revs[name] = srow[1]
                    continue
                changes = self._load_changes(srow[0])
                rev = store._commit_apply(db, tuple(changes.items()))
                db.execute("UPDATE cross_staging SET commit_rev = ? WHERE id = 1",
                           (rev,))
                revs[name] = rev
            with self._control(write=True) as ctl:
                ctl.execute(
                    "UPDATE batches SET state = 'committing' WHERE batch_id = ?",
                    (batch_id,))

        with self._control(write=True) as ctl:
            ctl.execute(
                "UPDATE batches SET state = 'committed', east_rev = ?, "
                "west_rev = ? WHERE batch_id = ?",
                (revs["east"], revs["west"], batch_id))
            ctl.execute(
                "UPDATE shard_state SET shared_count = shared_count + "
                "(SELECT east_delta FROM batches WHERE batch_id = ?) "
                "WHERE name = 'east'", (batch_id,))
            ctl.execute(
                "UPDATE shard_state SET shared_count = shared_count + "
                "(SELECT west_delta FROM batches WHERE batch_id = ?) "
                "WHERE name = 'west'", (batch_id,))
        for name in self.SHARDS:
            self._clear_staging(self._stores[name])
        if checkpoint is not None:
            checkpoint("committed")
        return (revs["east"], revs["west"])

    def _resume_committing(self, batch_id, checkpoint):
        """Finish a decision whose shard commits were interrupted by a crash."""
        revs = {}
        for name in self.SHARDS:
            store = self._stores[name]
            row = self._staging_row(store)
            if row is None or row[0] != batch_id:
                raise RuntimeError(
                    "staging for batch %r is missing on shard %r"
                    % (batch_id, name))
            if row[2] is None:
                changes = self._load_changes(row[1])
                with store._transaction(write=True) as db:
                    rev = store._commit_apply(db, tuple(changes.items()))
                    db.execute(
                        "UPDATE cross_staging SET commit_rev = ? WHERE id = 1",
                        (rev,))
                revs[name] = rev
                with self._control(write=True) as ctl:
                    ctl.execute(
                        "UPDATE batches SET state = 'committing' "
                        "WHERE batch_id = ?", (batch_id,))
            else:
                revs[name] = row[2]

        with self._control(write=True) as ctl:
            current = ctl.execute(
                "SELECT state, east_rev, west_rev FROM batches "
                "WHERE batch_id = ?", (batch_id,)).fetchone()
            if current[0] == "committed":
                result = (current[1], current[2])
            else:
                ctl.execute(
                    "UPDATE batches SET state = 'committed', east_rev = ?, "
                    "west_rev = ? WHERE batch_id = ?",
                    (revs["east"], revs["west"], batch_id))
                ctl.execute(
                    "UPDATE shard_state SET shared_count = shared_count + "
                    "(SELECT east_delta FROM batches WHERE batch_id = ?) "
                    "WHERE name = 'east'", (batch_id,))
                ctl.execute(
                    "UPDATE shard_state SET shared_count = shared_count + "
                    "(SELECT west_delta FROM batches WHERE batch_id = ?) "
                    "WHERE name = 'west'", (batch_id,))
                result = (revs["east"], revs["west"])
        for name in self.SHARDS:
            self._clear_staging(self._stores[name])
        if checkpoint is not None:
            checkpoint("committed")
        return result

    # ------------------------------------------------------------------
    # paired reads

    def read_pair(self, east_keys, west_keys):
        """Read both shards from one logical cut; both must be reachable."""
        key_lists = {}
        for label, keys in (("east", east_keys), ("west", west_keys)):
            key_lists[label] = RevisionStore._read_keys(keys)
            if len(key_lists[label]) > self.MAX_READ_KEYS:
                raise ValueError("a paired read may request at most %d keys "
                                 "per shard" % self.MAX_READ_KEYS)
        # Fail fast if either file is gone; never return half a result.
        for name in self.SHARDS:
            self._shard(name)
        conns = {}
        try:
            for name in self.SHARDS:
                try:
                    conn = sqlite3.connect(self.paths[name], timeout=30)
                    conn.execute("BEGIN")          # deferred snapshot per shard
                    conns[name] = conn
                except (sqlite3.Error, OSError) as exc:
                    raise ShardUnavailable(name) from exc
            result = {}
            for name in self.SHARDS:
                db = conns[name]
                rev = RevisionStore._revision(db)
                result[name] = {}
                for key in key_lists[name]:
                    try:
                        row = db.execute(
                            "SELECT value FROM history WHERE key = ? AND rev <= ? "
                            "ORDER BY rev DESC LIMIT 1", (key, rev)).fetchone()
                    except (sqlite3.Error, OSError) as exc:
                        raise ShardUnavailable(name) from exc
                    result[name][key] = None if row is None else row[0]
        except ShardUnavailable:
            for conn in conns.values():
                conn.rollback()
                conn.close()
            raise
        for conn in conns.values():
            conn.rollback()
            conn.close()
        return {"east": result["east"], "west": result["west"]}
