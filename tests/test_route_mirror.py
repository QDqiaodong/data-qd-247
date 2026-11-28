# -*- coding: utf-8 -*-
"""镜像交付的端到端验收：登记、两阶段交付、停机重开与积压反压。"""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import (HistoryFull, RevisionStore, RouteMirror)


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


class StopAt(Exception):
    """checkpoint 回调主动停机：抛出后按进程崩溃处理并重开两个文件。"""

    def __init__(self, phase, kind, revision):
        super().__init__("stop at %s %s %s" % (phase, kind, revision))
        self.phase = phase
        self.kind = kind
        self.revision = revision


def show(label, value):
    print(f"  {label}: {value}")


class RouteMirrorAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.source_path = self.dir / "source.db"
        self.mirror_path = self.dir / "mirror.db"

    def _open(self):
        return RevisionStore(self.source_path), RouteMirror(self.mirror_path)

    def _checkpoint(self, stops, calls):
        def checkpoint(phase, kind, revision):
            calls.append((phase, kind, revision))
            if (phase, kind, revision) in stops:
                raise StopAt(phase, kind, revision)
        return checkpoint

    def test_full_mirror_delivery_lifecycle(self):
        # ---- 修订 1：受管池 a/b、路由 r→a（备用 b），以及一个不受管键 ----
        source = RevisionStore(self.source_path)
        source.enable_route_integrity()
        rev1 = source.apply({
            "alloc/pool/a": b"1",
            "alloc/pool/b": b"1",
            "alloc/route/r": route("a", ["b"]),
            "alloc/meta": b"unmanaged",
        })
        show("修订1", rev1)
        self.assertEqual(rev1, 1)
        source.enable_history_budget(5)

        mirror = RouteMirror(self.mirror_path)
        self.assertIsNone(mirror.read())                 # 首次交付前为 None

        # ---- 登记：返回登记切面修订 1，登记不产生配置修订 ----
        S = source.prepare_route_mirror(mirror)
        show("登记起点 S", S)
        self.assertEqual(S, 1)
        self.assertEqual(source.apply({"alloc/meta": b"x"}), 2)  # 修订2 不涉及受管键

        # ---- 修订 3：真实退役 a，r 迁到 b ----
        rev3 = source.retire_pools(["a"])
        show("修订3 退役", rev3)
        self.assertEqual(rev3, 3)
        # ---- 修订 4：新增池 c ----
        rev4 = source.apply({"alloc/pool/c": b"1"})
        show("修订4", rev4)
        self.assertEqual(rev4, 4)

        # ---- compact 并重开：镜像仍空，再次登记仍返回原 S ----
        show("compact 回收行数", source.compact())
        del source, mirror
        source, mirror = self._open()
        self.assertIsNone(mirror.read())
        self.assertEqual(source.prepare_route_mirror(mirror), 1)

        # ---- 初始化在 before_commit 停下：重开依然为空 ----
        calls = []
        stops = {("before_commit", "snapshot", 1)}
        with self.assertRaises(StopAt):
            source.sync_route_mirror(
                mirror, checkpoint=self._checkpoint(stops, calls))
        show("初始化提交前停止后镜像", mirror.read())
        del source, mirror
        source, mirror = self._open()
        self.assertIsNone(mirror.read())
        self.assertEqual(calls, [("before_commit", "snapshot", 1)])

        # ---- 重试到 after_commit 停下：重开读到完整修订 1 ----
        calls = []
        stops = {("after_commit", "snapshot", 1)}
        with self.assertRaises(StopAt):
            source.sync_route_mirror(
                mirror, checkpoint=self._checkpoint(stops, calls))
        delivered = mirror.read()
        show("初始化提交后停止后镜像", delivered)
        del source, mirror
        source, mirror = self._open()
        reopened = mirror.read()
        show("重开后镜像", reopened)
        self.assertEqual(reopened[0], 1)
        self.assertEqual(reopened[1], {"a": 1, "b": 1})
        self.assertEqual(reopened[2],
                         {"r": {"target": "a", "fallbacks": ["b"]}})
        self.assertEqual(reopened, delivered)
        self.assertEqual(calls, [("before_commit", "snapshot", 1),
                                 ("after_commit", "snapshot", 1)])

        # ---- 再推进一次：只补初始化确认，不重新发布、不调回调 ----
        calls = []
        result = source.sync_route_mirror(
            mirror, checkpoint=self._checkpoint(set(), calls))
        show("补初始化确认返回", result)
        self.assertEqual(result, ("snapshot", 1))
        self.assertEqual(calls, [])                       # 补确认不调回调
        self.assertEqual(mirror.read()[0], 1)            # 已交付内容不变

        # ---- 试写 r→c：镜像还压着修订 3，HistoryFull ----
        with self.assertRaises(HistoryFull) as ctx:
            source.apply({"alloc/route/r": route("c", ["b"])})
        show("r→c 写入（积压）", type(ctx.exception).__name__)

        # ---- 修订 3 交付：提交前中断，重开仍是完整修订 1 ----
        calls = []
        stops = {("before_commit", "change", 3)}
        with self.assertRaises(StopAt):
            source.sync_route_mirror(
                mirror, checkpoint=self._checkpoint(stops, calls))
        del source, mirror
        source, mirror = self._open()
        self.assertEqual(mirror.read()[0], 1)
        self.assertEqual(calls, [("before_commit", "change", 3)])

        # ---- 提交后确认前中断：重开读到完整修订 3（看不到修订 4 的 c）----
        calls = []
        stops = {("after_commit", "change", 3)}
        with self.assertRaises(StopAt):
            source.sync_route_mirror(
                mirror, checkpoint=self._checkpoint(stops, calls))
        delivered3 = mirror.read()
        show("修订3 提交后停止后镜像", delivered3)
        del source, mirror
        source, mirror = self._open()
        reopened3 = mirror.read()
        show("重开后镜像", reopened3)
        self.assertEqual(reopened3[0], 3)
        # a 已删除；修订4 新增的 c 尚未交付，镜像里不应出现
        self.assertEqual(reopened3[1], {"b": 1})
        self.assertEqual(reopened3[2],
                         {"r": {"target": "b", "fallbacks": ["b"]}})
        self.assertEqual(reopened3, delivered3)

        # 此时同样的 r→c 仍应 HistoryFull
        with self.assertRaises(HistoryFull):
            source.apply({"alloc/route/r": route("c", ["b"])})
        show("确认前再写 r→c", "HistoryFull")

        # ---- 再次推进：只补确认修订 3，不再次发布、不顺手交付 4 ----
        calls = []
        result = source.sync_route_mirror(
            mirror, checkpoint=self._checkpoint(set(), calls))
        show("补修订3确认返回", result)
        self.assertEqual(result, ("change", 3))
        self.assertEqual(calls, [])
        self.assertEqual(mirror.read()[0], 3)

        # 另开一条匹配受管键的普通订阅：镜像推进不能代替它确认
        feed = source.subscribe("alloc/")

        # ---- 同样的 r→c 现在成功，成为修订 5 ----
        rev5 = source.apply({"alloc/route/r": route("c", ["b"])})
        show("r→c 成功修订", rev5)
        self.assertEqual(rev5, 5)
        self.assertEqual([r for r, _ in source.poll(feed, 32)], [5])

        # ---- 镜像按 4、5 顺序交付，然后追平返回 None ----
        r4 = source.sync_route_mirror(mirror)
        show("交付", r4)
        self.assertEqual(r4, ("change", 4))
        self.assertEqual(mirror.read()[0], 4)
        self.assertEqual(mirror.read()[1], {"b": 1, "c": 1})
        r5 = source.sync_route_mirror(mirror)
        show("交付", r5)
        self.assertEqual(r5, ("change", 5))
        final = mirror.read()
        show("最终镜像", final)
        self.assertEqual(final[0], 5)
        self.assertEqual(final[1], {"b": 1, "c": 1})
        self.assertEqual(final[2],
                         {"r": {"target": "c", "fallbacks": ["b"]}})
        self.assertIsNone(source.sync_route_mirror(mirror))   # 追平
        self.assertIsNone(source.sync_route_mirror(mirror))   # 空轮询
        empty_calls = []
        self.assertIsNone(source.sync_route_mirror(
            mirror, checkpoint=lambda *a: empty_calls.append(a)))
        self.assertEqual(empty_calls, [])                      # 空轮询不调回调

        # 普通订阅仍持有自己的未确认事件，未被镜像代确认
        self.assertEqual([r for r, _ in source.poll(feed, 32)], [5])
        source.ack_feed(feed, 5)
        self.assertEqual(source.poll(feed, 32), [])

        # 不受管键从不进入镜像
        self.assertNotIn("meta", final[1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
