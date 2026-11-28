# -*- coding: utf-8 -*-
"""镜像登记、绑定、保留并集与两阶段交付的规则级测试。"""

import json
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import (HistoryFull, RevisionStore, RouteMirror)


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


class Boom(Exception):
    pass


class RouteMirrorRulesTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.src = self.dir / "source.db"
        self.mir = self.dir / "mirror.db"

    def _pair(self):
        return RevisionStore(self.src), RouteMirror(self.mir)

    def _enabled_pair(self, budget=32):
        source, mirror = self._pair()
        source.enable_route_integrity()
        source.enable_history_budget(budget)
        return source, mirror

    # ------------------------------------------------------------------
    # 登记前置与绑定

    def test_prepare_requires_integrity_and_budget(self):
        source, mirror = self._pair()
        with self.assertRaises(RuntimeError):              # 两项都没开
            source.prepare_route_mirror(mirror)
        source.enable_route_integrity()
        with self.assertRaises(RuntimeError):              # 只开完整性
            source.prepare_route_mirror(mirror)
        other_dir = TemporaryDirectory()
        self.addCleanup(other_dir.cleanup)
        source2 = RevisionStore(Path(other_dir.name) / "s2.db")
        mirror2 = RouteMirror(Path(other_dir.name) / "m2.db")
        source2.enable_history_budget(8)
        with self.assertRaises(RuntimeError):              # 只开额度
            source2.prepare_route_mirror(mirror2)
        # 前置补齐后可以登记，且登记不产生修订
        source.enable_history_budget(8)
        self.assertEqual(source.prepare_route_mirror(mirror), 0)
        self.assertEqual(source.apply({"x": b"1"}), 1)

    def test_re_registration_of_same_pair_keeps_start_revision(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1",
                      "alloc/route/r": route("a")})        # rev 1
        self.assertEqual(source.prepare_route_mirror(mirror), 1)
        source.apply({"alloc/pool/b": b"1"})               # rev 2
        # 重开两个文件，同一对再次登记仍是原 S
        source, mirror = self._pair()
        self.assertEqual(source.prepare_route_mirror(mirror), 1)

    def test_one_source_serves_one_target_and_vice_versa(self):
        source, mirror_a = self._enabled_pair()
        mirror_b = RouteMirror(self.dir / "other-mirror.db")
        source.prepare_route_mirror(mirror_a)
        with self.assertRaises(ValueError):                # 源已绑定别的目标
            source.prepare_route_mirror(mirror_b)

        other_src = RevisionStore(self.dir / "other-source.db")
        other_src.enable_route_integrity()
        other_src.enable_history_budget(8)
        with self.assertRaises(ValueError):                # 目标已属于别的源
            other_src.prepare_route_mirror(mirror_a)

    def test_sync_requires_registration_and_matching_target(self):
        source, mirror = self._enabled_pair()
        with self.assertRaises(RuntimeError):              # 未登记
            source.sync_route_mirror(mirror)
        source.prepare_route_mirror(mirror)
        stranger = RouteMirror(self.dir / "stranger.db")
        with self.assertRaises(ValueError):                # 目标不匹配
            source.sync_route_mirror(stranger)
        with self.assertRaises(ValueError):
            source.prepare_route_mirror(stranger)

    def test_bad_arguments(self):
        source, mirror = self._enabled_pair()
        with self.assertRaises(ValueError):
            source.prepare_route_mirror("not a mirror")
        with self.assertRaises(ValueError):
            source.sync_route_mirror(mirror, checkpoint=123)
        source.prepare_route_mirror(mirror)
        with self.assertRaises(ValueError):
            source.sync_route_mirror("not a mirror")

    # ------------------------------------------------------------------
    # 交付内容与顺序

    def test_snapshot_then_every_managed_commit_even_noop(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1",
                      "alloc/route/r": route("a"),
                      "alloc/meta": b"keep-out"})           # rev 1
        self.assertEqual(source.prepare_route_mirror(mirror), 1)
        source.apply({"alloc/meta": b"changed"})           # rev 2 非受管
        source.apply({"alloc/route/r": route("a")})        # rev 3 同值仍交付
        source.apply({"alloc/pool/ghost": None})           # rev 4 删不存在的键
        self.assertEqual(source.sync_route_mirror(mirror), ("snapshot", 1))
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 3))
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 4))
        self.assertIsNone(source.sync_route_mirror(mirror))
        delivered = mirror.read()
        self.assertEqual(delivered[0], 4)
        self.assertEqual(delivered[1], {"a": 1})
        self.assertEqual(delivered[2],
                         {"r": {"target": "a", "fallbacks": []}})

    def test_empty_starting_cut_delivers_revision_zero(self):
        source, mirror = self._enabled_pair()
        self.assertEqual(source.prepare_route_mirror(mirror), 0)
        self.assertIsNone(mirror.read())
        self.assertEqual(source.sync_route_mirror(mirror), ("snapshot", 0))
        self.assertEqual(mirror.read(), (0, {}, {}))
        self.assertIsNone(source.sync_route_mirror(mirror))

    def test_batch_changes_land_together_with_ordering(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1", "alloc/pool/b": b"1",
                      "alloc/route/r": route("a", ["b"])})  # rev 1
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)
        # 一个批次里的增、改、删必须作为一次交付
        source.apply({
            "alloc/pool/c": b"1",
            "alloc/route/r": route("b", ["c"]),
            "alloc/pool/a": None,                            # r 已迁走，删除合法
        })                                                  # rev 2
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 2))
        rev, pools, routes = mirror.read()
        self.assertEqual(rev, 2)
        self.assertEqual(pools, {"b": 1, "c": 1})
        self.assertEqual(routes,
                         {"r": {"target": "b", "fallbacks": ["c"]}})

    def test_retirement_batch_is_delivered_as_one_event(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1", "alloc/pool/b": b"1",
                      "alloc/route/r": route("a", ["b"])})  # rev 1
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)
        self.assertEqual(source.retire_pools(["a"]), 2)
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 2))
        rev, pools, routes = mirror.read()
        self.assertEqual((rev, pools, routes["r"]),
                         (2, {"b": 1},
                          {"target": "b", "fallbacks": ["b"]}))

    def test_mirror_reads_never_open_the_source_file(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1"})
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)
        # 把源文件挪走后，镜像进程仍能独立读取自己的文件
        moved = self.dir / "moved-source.db"
        self.src.rename(moved)
        try:
            standalone = RouteMirror(self.mir)
            self.assertEqual(standalone.read()[1], {"a": 1})
        finally:
            moved.rename(self.src)

    # ------------------------------------------------------------------
    # 历史保留与额度

    def test_starting_cut_is_pinned_but_costs_no_budget(self):
        # 预算 2：一个受管当前版本 + 一个非受管当前版本恰好占满，
        # 起始切面若也计费，登记本身就会让额度不够用。
        source, mirror = self._enabled_pair(budget=2)
        source.apply({"alloc/pool/a": b"1"})                # rev 1
        self.assertEqual(source.prepare_route_mirror(mirror), 1)
        # 非受管写入产生第二个当前版本，仍在预算内
        self.assertEqual(source.apply({"other": b"x"}), 2)
        source.compact()                                    # 起始切面不能被回收
        source, mirror = self._pair()                       # 重开
        self.assertEqual(source.sync_route_mirror(mirror), ("snapshot", 1))
        self.assertEqual(mirror.read()[1], {"a": 1})

    def test_snapshot_pin_survives_compact_with_older_managed_history(self):
        # 起始切面里的旧受管版本在 compact 后仍能组成完整快照
        source, mirror = self._enabled_pair(budget=8)
        source.apply({"alloc/pool/a": b"1"})                # rev 1
        source.prepare_route_mirror(mirror)                 # S = 1
        source.apply({"alloc/pool/a": b"2"})                # rev 2
        source.apply({"alloc/pool/a": b"3"})                # rev 3
        source.compact()                                    # a@1 被快照钉住
        source, mirror = self._pair()
        self.assertEqual(source.sync_route_mirror(mirror), ("snapshot", 1))
        self.assertEqual(mirror.read(), (1, {"a": 1}, {}))

    def test_unacked_mirror_versions_hold_history_and_apply_backpressure(self):
        source, mirror = self._enabled_pair(budget=2)
        source.apply({"alloc/pool/a": b"1", "alloc/pool/b": b"1"})  # rev 1
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)                    # 快照确认
        source.apply({"alloc/pool/a": b"2"})                # rev 2
        # 修订 2 尚未交付：两个当前版本加一个待交付版本已把额度占满
        with self.assertRaises(HistoryFull):
            source.apply({"alloc/pool/a": b"3"})
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 2))
        # 再积压一个修订后，落盘未确认时保留义务同样不解除
        source.apply({"alloc/pool/a": b"3"})                # rev 3
        source, mirror = self._pair()

        def stop_after(phase, kind, revision):
            if phase == "after_commit":
                raise Boom()

        with self.assertRaises(Boom):
            source.sync_route_mirror(mirror, checkpoint=stop_after)
        with self.assertRaises(HistoryFull):
            source.apply({"alloc/pool/a": b"4"})
        # 重开后只补确认，不重新发布
        source, mirror = self._pair()
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 3))
        self.assertEqual(mirror.read()[0], 3)
        # 追平后积压解除，写入恢复
        self.assertEqual(source.apply({"alloc/pool/a": b"4"}), 4)

    def test_acknowledgement_releases_only_mirror_held_versions(self):
        source, mirror = self._enabled_pair(budget=16)
        source.apply({"alloc/pool/a": b"1", "alloc/route/r": route("a")})
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)
        # 连续两个受管修订：rev3 落盘后，rev2 的 a@2 成为旧版本，且镜像尚未确认。
        # 固定视图先保住 a@1/a@2，释放视图后只剩镜像这一条保留义务。
        view = source.open_view()
        source.apply({"alloc/pool/a": b"2"})                # rev 2
        source.apply({"alloc/pool/a": b"3"})                # rev 3
        source.sync_route_mirror(mirror)                    # 确认 rev 2
        source.close_view(view)
        # rev2 已确认：a@1（快照切面已交付）与 a@2（事件已确认）都可释放，
        # a@3 作为当前版本保留
        self.assertEqual(source.compact(), 2)
        # 再积压：未确认前新的旧版本被镜像钉住
        view = source.open_view()
        source.apply({"alloc/pool/a": b"4"})                # rev 4
        source.apply({"alloc/pool/a": b"5"})                # rev 5
        source.close_view(view)
        self.assertEqual(source.compact(), 0)               # a@4 待交付
        source.sync_route_mirror(mirror)                    # 确认 rev 4
        self.assertEqual(source.compact(), 1)               # a@4 释放

    def test_mirror_does_not_acknowledge_ordinary_feed(self):
        source, mirror = self._enabled_pair(budget=16)
        source.apply({"alloc/pool/a": b"1"})
        feed = source.subscribe("alloc/")
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)
        source.apply({"alloc/pool/a": b"2"})                # rev 2
        source.sync_route_mirror(mirror)
        # 普通订阅的事件仍在，镜像确认不能越过它
        self.assertEqual([r for r, _ in source.poll(feed, 32)], [2])
        with self.assertRaises(ValueError):
            source.ack_feed(feed, 99)
        source.ack_feed(feed, 2)
        self.assertEqual(source.poll(feed, 32), [])

    # ------------------------------------------------------------------
    # 两阶段、回调与停机

    def test_checkpoint_phases_and_exception_propagation(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1"})
        source.prepare_route_mirror(mirror)
        calls = []

        def checkpoint(phase, kind, revision):
            calls.append((phase, kind, revision))
            if phase == "before_commit":
                raise Boom()

        with self.assertRaises(Boom):
            source.sync_route_mirror(mirror, checkpoint=checkpoint)
        self.assertIsNone(mirror.read())                    # 提交前失败无交付
        self.assertEqual(calls, [("before_commit", "snapshot", 1)])
        # 重试：两个阶段都正常回调
        events = []
        result = source.sync_route_mirror(
            mirror, checkpoint=lambda *e: events.append(e))
        self.assertEqual(result, ("snapshot", 1))
        self.assertEqual(events,
                         [("before_commit", "snapshot", 1),
                          ("after_commit", "snapshot", 1)])
        # 追平的空轮询不触发回调
        self.assertIsNone(
            source.sync_route_mirror(mirror,
                                     checkpoint=lambda *e: events.append(e)))
        self.assertEqual(len(events), 2)

    def test_after_commit_crash_heals_without_republishing(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1",
                      "alloc/route/r": route("a")})         # rev 1
        source.prepare_route_mirror(mirror)

        def stop_after(phase, kind, revision):
            if phase == "after_commit":
                raise Boom()

        with self.assertRaises(Boom):
            source.sync_route_mirror(mirror, checkpoint=stop_after)
        self.assertEqual(mirror.read()[0], 1)               # 交付已落盘
        # 重开：只补源端确认，返回同一 (kind, revision)，镜像内容不变
        source, mirror = self._pair()
        self.assertEqual(source.sync_route_mirror(mirror), ("snapshot", 1))
        self.assertEqual(mirror.read()[0], 1)

    def test_failed_target_commit_leaves_no_half_delivery(self):
        source, mirror = self._enabled_pair()
        source.apply({"alloc/pool/a": b"1",
                      "alloc/route/r": route("a")})         # rev 1
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)                    # 快照就位

        # 让目标写入失败：破坏镜像文件后，源端不得推进任何状态
        def broken_apply(revision, changes):
            raise Boom()

        mirror._apply_change = broken_apply   # 类型已确认，仅测试用替换
        source.apply({"alloc/pool/a": b"2"})                # rev 2
        with self.assertRaises(Boom):
            source.sync_route_mirror(mirror)
        # 镜像仍是修订 1 的完整内容，下一次正常推进交付修订 2
        self.assertEqual(mirror.read()[0], 1)
        del mirror._apply_change
        self.assertEqual(source.sync_route_mirror(mirror), ("change", 2))
        self.assertEqual(mirror.read()[0], 2)

    def test_concurrent_mirror_readers_while_source_writes(self):
        source, mirror = self._enabled_pair(budget=64)
        source.apply({"alloc/pool/a": b"1"})
        source.prepare_route_mirror(mirror)
        source.sync_route_mirror(mirror)
        errors = []
        stop = threading.Event()

        def reader():
            try:
                while not stop.is_set():
                    seen = mirror.read()                    # 另一进程式只读打开
                    if seen is not None:
                        rev, pools, _routes = seen
                        self.assertIn("a", pools)
                        self.assertEqual(rev, pools and rev)
            except BaseException as exc:                    # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(3)]
        for thread in threads:
            thread.start()
        for revision in range(2, 12):
            source.apply({"alloc/pool/a": str(revision).encode("ascii")})
            source.sync_route_mirror(RouteMirror(self.mir))
        stop.set()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(mirror.read()[0], 11)


if __name__ == "__main__":
    unittest.main(verbosity=2)
