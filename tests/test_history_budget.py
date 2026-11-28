import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import HistoryFull, RevisionStore, UnknownFeed, UnknownView


class HistoryBudgetTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"
        self.store = RevisionStore(self.path)

    def test_enable_is_persistent_and_idempotent(self):
        x = self.store
        x.apply({"a": b"1", "b": b"2"})
        opened_before = RevisionStore(self.path)
        opened_before.open_view()
        x.enable_history_budget(8)
        self.assertIsNone(opened_before.enable_history_budget(8))
        with self.assertRaises(ValueError):
            opened_before.enable_history_budget(9)
        restarted = RevisionStore(self.path)
        with self.assertRaises(ValueError):
            restarted.enable_history_budget(9)
        self.assertIsNone(restarted.enable_history_budget(8))
        self.assertEqual(restarted.read_many(["a", "b"]), {"a": b"1", "b": b"2"})
        self.assertEqual(restarted.compact(), 0)

    def test_enable_rejects_when_required_versions_do_not_fit(self):
        x = self.store
        x.apply({"a": b"1", "b": b"2"})
        # Both current versions are required and cannot fit in one slot.
        with self.assertRaises(HistoryFull):
            x.enable_history_budget(1)
        # Failure left the store disabled and untouched.
        with self.assertRaises(RuntimeError):
            x.subscribe("")
        self.assertEqual(x.apply({"c": b"3"}), 2)
        self.assertEqual(x.enable_history_budget(3), None)
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.read_many(["a", "b", "c"]), {"a": b"1", "b": b"2", "c": b"3"})

    def test_enable_rejects_store_with_too_many_views(self):
        x = self.store
        views = [x.open_view() for _ in range(65)]  # legacy stores had no cap
        with self.assertRaises(ValueError):
            x.enable_history_budget(65536)
        with self.assertRaises(RuntimeError):
            x.subscribe("")
        self.assertEqual(x.read_many(["missing"], view=views[0]), {"missing": None})

    def test_invalid_arguments(self):
        x = self.store
        for bad in (True, False, 0, -1, 65537, 1.5, "4", None):
            with self.assertRaises(ValueError):
                x.enable_history_budget(bad)
        x.enable_history_budget(4)
        for bad in (True, 0, -1, 65537):
            with self.assertRaises(ValueError):
                x.enable_history_budget(bad)  # validated before the enabled check
        with self.assertRaises(ValueError):
            x.subscribe(b"cfg")
        with self.assertRaises(ValueError):
            x.subscribe("x" * 257)
        feed = x.subscribe("x" * 256)
        for bad in (True, 0, 33, -1, 1.5):
            with self.assertRaises(ValueError):
                x.poll(feed, bad)
        for bad in (True, -1, 1.5, "2"):
            with self.assertRaises(ValueError):
                x.ack_feed(feed, bad)
        for bad in (True, "1", 1.5, None):
            with self.assertRaises(ValueError):
                x.poll(bad, 1)
        with self.assertRaises(UnknownFeed):
            x.poll(999, 1)
        with self.assertRaises(UnknownFeed):
            x.ack_feed(999, 0)
        with self.assertRaises(UnknownFeed):
            x.close_feed(999)
        self.assertEqual(x.poll(feed, 1), [])
        x.close_feed(feed)
        with self.assertRaises(UnknownFeed):
            x.poll(feed, 1)
        with self.assertRaises(UnknownFeed):
            x.ack_feed(feed, 0)
        with self.assertRaises(UnknownFeed):
            x.close_feed(feed)

    def test_subscription_entries_require_enabled_budget(self):
        plain = RevisionStore(self.path)
        with self.assertRaises(RuntimeError):
            plain.subscribe("")
        with self.assertRaises(RuntimeError):
            plain.poll(1, 1)
        with self.assertRaises(RuntimeError):
            plain.ack_feed(1, 0)
        with self.assertRaises(RuntimeError):
            plain.close_feed(1)
        plain.enable_history_budget(3)
        feed = plain.subscribe("")
        self.assertEqual(plain.poll(feed, 1), [])
        with self.assertRaises(UnknownView):
            plain.read_many(["a"], view=999)

    def test_no_events_for_subscriptions_created_after_writes(self):
        x = self.store
        x.apply({"old": b"x"})
        x.enable_history_budget(65536)
        feed = x.subscribe("")
        self.assertEqual(x.poll(feed, 32), [])
        x.apply({"new": b"y"})
        self.assertEqual(x.poll(feed, 32), [(2, {"new": b"y"})])
        # earliest matching commit right after the start is the next write.
        with self.assertRaises(ValueError):
            x.ack_feed(feed, 3)

    def test_poll_filters_literal_prefix_and_whole_batches(self):
        x = self.store
        x.apply({"a/x": b"1", "b/y": b"1"})
        x.enable_history_budget(65536)
        all_feed = x.subscribe("")
        a_feed = x.subscribe("a/")
        percent_feed = x.subscribe("%")
        underscore_feed = x.subscribe("ab_")
        x.apply({"a/x": b"2", "a/y": b"2", "b/y": b"2"})
        x.apply({"a/x": b"2", "gone/key": None})
        x.apply({"ab_z": b"3", "ab_%": b"3"})
        self.assertEqual(x.poll(all_feed, 32),
                         [(2, {"a/x": b"2", "a/y": b"2", "b/y": b"2"}),
                          (3, {"a/x": b"2", "gone/key": None}),
                          (4, {"ab_%": b"3", "ab_z": b"3"})])
        self.assertEqual(x.poll(a_feed, 32),
                         [(2, {"a/x": b"2", "a/y": b"2"}), (3, {"a/x": b"2"})])
        self.assertEqual(x.poll(percent_feed, 32), [])
        self.assertEqual(x.poll(underscore_feed, 32),
                         [(4, {"ab_%": b"3", "ab_z": b"3"})])
        # A single commit is never split even when it has several matching keys.
        self.assertEqual(x.poll(a_feed, 1), [(2, {"a/x": b"2", "a/y": b"2"})])
        self.assertEqual(x.poll(underscore_feed, 1),
                         [(4, {"ab_%": b"3", "ab_z": b"3"})])

    def test_ack_must_advance_to_earliest_matching_commit(self):
        x = self.store
        x.apply({"a": b"1"})
        x.enable_history_budget(65536)
        feed = x.subscribe("a")
        x.apply({"b": b"skip"})
        x.apply({"a": b"2"})
        x.apply({"a": b"3"})
        self.assertIsNone(x.ack_feed(feed, 1))          # initial position
        with self.assertRaises(ValueError):
            x.ack_feed(feed, 4)                          # cannot skip revision 3
        with self.assertRaises(ValueError):
            x.ack_feed(feed, 2)                          # nonmatching revision
        with self.assertRaises(ValueError):
            x.ack_feed(feed, 0)                          # below the initial position
        x.ack_feed(feed, 3)
        self.assertEqual(x.ack_feed(feed, 3), None)      # repeated ack is a no-op
        self.assertEqual(x.poll(feed, 32), [(4, {"a": b"3"})])
        with self.assertRaises(ValueError):
            x.ack_feed(feed, 5)
        x.close_feed(feed)
        with self.assertRaises(UnknownFeed):
            x.poll(feed, 1)

    def test_retention_union_and_compaction(self):
        x = self.store
        x.apply({"a": b"v1", "b": b"b1"})
        view = x.open_view()
        x.enable_history_budget(8)
        feed = x.subscribe("a")
        x.apply({"a": None})
        x.apply({"a": b"v3"})
        # required: a@3 (current), a@1/b@1 (view), a@2/a@3 (feed)
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.read_many(["a", "b"], view=view), {"a": b"v1", "b": b"b1"})
        self.assertEqual(x.poll(feed, 5), [(2, {"a": None}), (3, {"a": b"v3"})])
        x.ack_feed(feed, 2)
        self.assertEqual(x.compact(), 1)                 # a@2 released
        self.assertEqual(x.poll(feed, 5), [(3, {"a": b"v3"})])
        x.close_feed(feed)
        self.assertEqual(x.compact(), 0)                 # a@3 still current
        x.close_view(view)
        self.assertEqual(x.compact(), 1)                 # a@1 released
        self.assertEqual(x.read_many(["a", "b"]), {"a": b"v3", "b": b"b1"})
        with self.assertRaises(UnknownView):
            x.read_many(["a"], view=view)

    def test_tombstone_anchor_is_retained(self):
        x = self.store
        x.apply({"a": b"old"})
        x.apply({"a": None})
        view = x.open_view()                            # anchored on the tombstone
        x.enable_history_budget(8)
        x.apply({"a": b""})
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.read_many(["a"], view=view), {"a": None})
        self.assertEqual(x.read_many(["a"]), {"a": b""})
        self.assertEqual(x.apply({"a": b"v4"}), 4)
        self.assertEqual(x.read_many(["a"], view=view), {"a": None})
        self.assertEqual(x.compact(), 0)

    def test_versions_required_by_several_holders_count_once(self):
        x = self.store
        x.apply({"a": b"1"})
        x.enable_history_budget(2)
        v1 = x.open_view()
        v2 = x.open_view()
        f1 = x.subscribe("")
        f2 = x.subscribe("")
        x.apply({"a": b"2"})                             # a@1 twice, a@2 thrice, 2 versions
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.read_many(["a"], view=v1), {"a": b"1"})
        self.assertEqual(x.read_many(["a"], view=v2), {"a": b"1"})
        self.assertEqual(x.poll(f1, 5), [(2, {"a": b"2"})])
        self.assertEqual(x.poll(f2, 5), [(2, {"a": b"2"})])
        x.ack_feed(f1, 2)
        self.assertEqual(x.compact(), 0)                 # v1/v2/f2 still need both
        x.close_feed(f2)
        x.close_view(v2)
        self.assertEqual(x.compact(), 0)                 # v1 needs a@1, f1 needs a@2
        x.close_view(v1)
        x.close_feed(f1)
        self.assertEqual(x.compact(), 1)                 # only a@2 remains current

    def test_write_replaces_obsolete_version_within_budget(self):
        x = self.store
        x.apply({"a": b"1"})
        view = x.open_view()
        x.enable_history_budget(2)
        feed = x.subscribe("b")                          # does not match key "a"
        self.assertEqual(x.apply({"a": b"2"}), 2)
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.apply({"a": b"3"}), 3)        # a@2 is obsolete, a@1+a@3 fit
        self.assertEqual(x.read_many(["a"], view=view), {"a": b"1"})
        self.assertEqual(x.read_many(["a"]), {"a": b"3"})
        self.assertEqual(x.poll(feed, 5), [])
        with self.assertRaises(ValueError):               # no matching commit to confirm
            x.ack_feed(feed, 3)

    def test_failed_write_has_no_side_effects(self):
        x = self.store
        x.apply({"a": b"1"})
        view = x.open_view()
        x.enable_history_budget(3)
        a_feed = x.subscribe("a")
        z_feed = x.subscribe("z")
        x.apply({"a": b"2"})
        # required: a@1 (view), a@2 (current + unacked a_feed event)
        before_view = x.read_many(["a", "z"], view=view)
        before_poll = x.poll(a_feed, 5)
        batch = {"a": b"3", "z": b"Z"}                   # would need 4 versions
        with self.assertRaises(HistoryFull):
            RevisionStore(self.path).apply(batch)
        restarted = RevisionStore(self.path)
        self.assertEqual(restarted.read_many(["a", "z"]), {"a": b"2", "z": None})
        self.assertEqual(restarted.read_many(["a", "z"], view=view), before_view)
        self.assertEqual(restarted.poll(a_feed, 5), before_poll)
        self.assertEqual(restarted.poll(z_feed, 5), [])
        self.assertEqual(restarted.apply({"b": b"only"}), 3)  # revision not consumed
        self.assertEqual(restarted.read_many(["b"]), {"b": b"only"})

    def test_legacy_mode_is_unchanged(self):
        x = self.store
        big = {"k%d" % i: b"v" for i in range(300)}
        self.assertEqual(x.apply(big), 1)                # no 256-key cap when disabled
        extra = [x.open_view() for _ in range(65)]       # no 64-view cap when disabled
        x.apply({"k0": b"changed"})
        new_view = x.open_view()
        x.apply({"k0": b"final"})
        self.assertEqual(x.compact(), 0)                 # all views still anchored at rev 1
        self.assertEqual(x.read_many(["k0"], view=extra[0]), {"k0": b"v"})
        for view in extra:
            x.close_view(view)
        self.assertEqual(x.read_many(["k0"], view=new_view), {"k0": b"changed"})
        x.close_view(new_view)
        self.assertEqual(x.compact(), 2)                 # k0@1 and k0@changed
        self.assertEqual(x.read_many(["k0"]), {"k0": b"final"})

    def test_two_writers_race_for_last_slot(self):
        x = self.store
        x.apply({"seed": b"s"})
        x.enable_history_budget(2)
        feed = x.subscribe("")
        results = {}
        barrier = threading.Barrier(2)

        def writer(name, key):
            store = RevisionStore(self.path)
            barrier.wait()
            try:
                results[name] = ("ok", store.apply({key: b"v"}))
            except HistoryFull:
                results[name] = ("full", None)

        threads = [threading.Thread(target=writer, args=("A", "alpha")),
                   threading.Thread(target=writer, args=("B", "beta"))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len([r for r in results.values() if r[0] == "ok"]), 1)
        accepted = [k for k, r in results.items() if r[0] == "ok"][0]
        key = "alpha" if accepted == "A" else "beta"
        restarted = RevisionStore(self.path)
        self.assertEqual(restarted.read_many(["seed", "alpha", "beta"]),
                        {"seed": b"s", "alpha": b"v" if key == "alpha" else None,
                         "beta": b"v" if key == "beta" else None})
        self.assertEqual(restarted.poll(feed, 32), [(2, {key: b"v"})])

    def test_limits_are_enforced_only_when_enabled(self):
        x = self.store
        x.enable_history_budget(65536)
        feeds = [x.subscribe("") for _ in range(16)]
        with self.assertRaises(ValueError):
            x.subscribe("")
        x.close_feed(feeds[0])
        self.assertEqual(x.poll(x.subscribe(""), 1), [])  # a freed slot is reusable
        views = [x.open_view() for _ in range(64)]
        with self.assertRaises(ValueError):
            x.open_view()
        x.close_view(views[0])
        x.open_view()
        with self.assertRaises(ValueError):
            x.apply({"k%d" % i: b"v" for i in range(257)})
        self.assertEqual(x.apply({"k%d" % i: b"v" for i in range(256)}), 1)
        self.assertEqual(x.read_many(["k0", "k255", "missing"]),
                         {"k0": b"v", "k255": b"v", "missing": None})

    def test_enable_at_view_cap_boundary(self):
        x = self.store
        views = [x.open_view() for _ in range(64)]
        self.assertIsNone(x.enable_history_budget(1))
        with self.assertRaises(ValueError):
            x.open_view()
        x.close_view(views[0])
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.read_many(["missing"], view=views[1]), {"missing": None})

    def test_bytes_validation_and_tombstones_at_interface(self):
        x = self.store
        x.enable_history_budget(65536)
        with self.assertRaises(ValueError):
            x.apply({"": b"x"})
        with self.assertRaises(ValueError):
            x.apply({"a": bytearray(b"x")})
        with self.assertRaises(ValueError):
            x.apply({})

    def test_poll_delivers_value_as_written_at_each_commit(self):
        x = self.store
        x.apply({"a": b"1"})
        x.enable_history_budget(65536)
        feed = x.subscribe("")
        x.apply({"a": b"1"})                 # same content, still an event
        x.apply({"missing": None})           # deleting a key that never existed
        x.apply({"a": None})                 # real tombstone
        x.apply({"a": b""})                  # empty bytes is a value, not a tombstone
        self.assertEqual(x.poll(feed, 32),
                         [(2, {"a": b"1"}), (3, {"missing": None}),
                          (4, {"a": None}), (5, {"a": b""})])
        # Confirmation advances one matching commit at a time.
        x.ack_feed(feed, 2)
        x.ack_feed(feed, 3)
        self.assertEqual(x.compact(), 1)     # a@2 below the ack point
        self.assertEqual(x.poll(feed, 32), [(4, {"a": None}), (5, {"a": b""})])
