"""End-to-end checks for the two scenarios in the task description."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import HistoryFull, RevisionStore, UnknownFeed


def show(label, value):
    print(f"  {label}: {value}")


class AcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"

    def test_stalled_index_and_continued_writes(self):
        p = self.path
        s = RevisionStore(p)
        show("修订1", s.apply({"cfg/a": b"A0", "aux/b": b"B0"}))
        V1 = s.open_view()
        show("视图V1", V1)
        s.enable_history_budget(8)
        F = s.subscribe("cfg/")
        G = s.subscribe("cfg/a")
        show("订阅F/G", (F, G))
        show("修订2", s.apply({"cfg/a": None, "aux/b": b"B1"}))
        V2 = s.open_view()
        show("修订3", s.apply({"cfg/mark": b"", "aux/b": b"B2"}))
        show("修订4", s.apply({"cfg/a": b"A4", "cfg/mark": b"M4"}))
        show("此时回收", s.compact())
        show("F 拉取", s.poll(F, 32))
        show("F 重复拉取", s.poll(F, 32))
        show("G 拉取", s.poll(G, 32))
        with self.assertRaises(ValueError):
            s.ack_feed(F, 4)
        show("F 跳过 4 确认", "ValueError")
        batch = {"cfg/z": b"Z", "aux/b": b"B5"}
        try:
            s.apply(batch)
        except HistoryFull:
            show("同批写入（未确认）", "HistoryFull")
        else:
            raise AssertionError("write should not fit")
        s.ack_feed(F, 2)
        try:
            s.apply(batch)
        except HistoryFull:
            show("同批写入（F 确认 2 后）", "HistoryFull")
        else:
            raise AssertionError("write should not fit yet")
        show("拒绝后当前读", s.read_many(["cfg/z", "aux/b"]))
        show("拒绝后 V1", s.read_many(["cfg/a", "aux/b"], view=V1))
        show("拒绝后 F", s.poll(F, 32))
        s2 = RevisionStore(p)                       # restart
        s2.ack_feed(F, 3)
        rev = s2.apply(batch)
        show("重开后 F 确认 3，同批写入修订", rev)
        show("F 成功后再拉取", s2.poll(F, 32))
        show("G 拉取（未被代确认）", s2.poll(G, 32))
        show("V1", s2.read_many(["cfg/a", "aux/b", "cfg/z"], view=V1))
        show("V2", s2.read_many(["cfg/a", "aux/b"], view=V2))
        s2.close_view(V2)
        show("关闭 V2 后回收", s2.compact())
        show("G 仍能读修订2墓碑", s2.poll(G, 32)[0])
        s2.close_feed(G)
        show("关闭 G 后回收", s2.compact())
        show("V1 最终", s2.read_many(["cfg/a", "aux/b"], view=V1))
        show("当前读最终", s2.read_many(["cfg/a", "aux/b", "cfg/z"]))

    def test_two_writers_race_for_last_slot(self):
        import threading

        p = self.path
        s = RevisionStore(p)
        s.apply({"seed": b"S0"})
        s.enable_history_budget(2)
        feed = s.subscribe("")
        results = {}
        barrier = threading.Barrier(2)

        def writer(name, key):
            store = RevisionStore(p)
            barrier.wait()
            try:
                results[name] = ("ok", key, store.apply({key: b"value"}))
            except HistoryFull:
                results[name] = ("full", key, None)

        threads = [threading.Thread(target=writer, args=("实例A", "alpha")),
                   threading.Thread(target=writer, args=("实例B", "beta"))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        show("争用结果", results)
        ok = [r for r in results.values() if r[0] == "ok"]
        self.assertEqual(len(ok), 1)
        accepted_key = ok[0][1]
        restarted = RevisionStore(p)
        show("重开后当前读", restarted.read_many(["seed", "alpha", "beta"]))
        show("重开后订阅", restarted.poll(feed, 32))
        self.assertEqual(restarted.read_many(["alpha", "beta"]),
                         {"alpha": b"value" if accepted_key == "alpha" else None,
                          "beta": b"value" if accepted_key == "beta" else None})
        self.assertEqual(restarted.poll(feed, 32), [(2, {accepted_key: b"value"})])
        with self.assertRaises(UnknownFeed):
            restarted.poll(999, 1)
