import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import RevisionStore, UnknownView


class RevisionStoreTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"
        self.store = RevisionStore(self.path)

    def test_view_controls_reclamation_across_restart(self):
        x = self.store
        x.apply({"a": b"v1", "b": b"from first batch"})
        x.apply({"a": b"v2"})
        view = x.open_view()
        x.apply({"a": None, "b": b"new batch"})
        restarted = RevisionStore(self.path)
        self.assertEqual(restarted.compact(), 1)
        self.assertEqual(restarted.read_many(["a", "b"], view=view), {"a": b"v2", "b": b"from first batch"})
        self.assertEqual(restarted.read_many(["a", "b"]), {"a": None, "b": b"new batch"})
        restarted.close_view(view)
        self.assertEqual(restarted.compact(), 2)
        self.assertEqual(restarted.read_many(["a", "b"]), {"a": None, "b": b"new batch"})
        with self.assertRaises(UnknownView):
            restarted.read_many(["a"], view=view)

    def test_view_opened_at_revision_zero_and_multiple_view_floors(self):
        x = self.store
        empty = x.open_view()
        x.apply({"a": b"v1"})
        older = x.open_view()
        x.apply({"a": b"v2"})
        newer = x.open_view()
        x.apply({"a": b"v3"})
        self.assertEqual(x.compact(), 0)
        self.assertEqual(x.read_many(["a"], view=empty), {"a": None})
        x.close_view(empty)
        self.assertEqual(x.compact(), 0)
        x.close_view(older)
        self.assertEqual(x.compact(), 1)
        self.assertEqual(x.read_many(["a"], view=newer), {"a": b"v2"})
        x.close_view(newer)
        self.assertEqual(x.compact(), 1)

    def test_tombstone_is_preserved_beneath_reinsert(self):
        x = self.store
        x.apply({"key": b"old"})
        x.apply({"key": None})
        view = x.open_view()
        x.apply({"key": b""})
        self.assertEqual(x.compact(), 1)
        self.assertEqual(x.read_many(["key"], view=view), {"key": None})
        self.assertEqual(x.read_many(["key"]), {"key": b""})

    def test_invalid_batch_does_not_create_partial_revision(self):
        self.assertEqual(self.store.apply({"a": b"a"}), 1)
        with self.assertRaises(ValueError):
            self.store.apply({"a": b"bad", "b": "not bytes"})
        self.assertEqual(self.store.read_many(["a", "b"]), {"a": b"a", "b": None})
        self.assertEqual(self.store.apply({"b": b"b"}), 2)
