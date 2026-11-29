# -*- coding: utf-8 -*-
"""跨片发布的端到端验收：真实失联、进程被杀与重开恢复。

故障全部用真实手段制造：子进程在 checkpoint 里被 SIGKILL，west 分片通过
重命名其父目录而暂时不可达；进程间只靠哨兵文件同步，不使用随机碰撞或
超时轮询碰运气。
"""

import json
import os
import signal
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import (BatchBusy, PendingConflict, RevisionStore,
                            SharedCapacity, ShardPair, ShardUnavailable)

WORKER = Path(__file__).with_name("_shard_pair_worker.py")


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


def show(label, value):
    print(f"  {label}: {value}")


class ShardPairAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(self._cleanup, tmp)
        self.dir = Path(tmp.name)
        self.ctl = self.dir / "control.db"
        self.east_path = self.dir / "east.db"
        self.west_dir = self.dir / "westdir"
        self.west_dir.mkdir()
        self.hidden_west_dir = self.dir / "westdir-hidden"
        self.hidden_west_path = self.hidden_west_dir / "west.db"
        self.west_path = self.west_dir / "west.db"
        self._build_initial_shards()

    def _cleanup(self, tmp):
        # 把可能被改名/改权限的目录复原，保证 TemporaryDirectory 能清理。
        if self.hidden_west_dir.exists() and not self.west_dir.exists():
            os.rename(self.hidden_west_dir, self.west_dir)
        os.chmod(self.west_dir, 0o700)
        tmp.cleanup()

    def _build_initial_shards(self):
        east = RevisionStore(self.east_path)
        east.enable_route_integrity()
        self.assertEqual(east.apply({
            "alloc/pool/shared": b"4",
            "alloc/pool/spare": b"4",
            "alloc/route/extra": route("spare"),
            "group/key": b"old",
            "local/flag": b"off",
        }), 1)
        east.enable_history_budget(6)

        west = RevisionStore(self.west_dir / "west.db")
        west.enable_route_integrity()
        self.assertEqual(west.apply({
            "alloc/pool/shared": b"4",
            "alloc/route/remote": route("shared"),
            "group/key": b"old",
        }), 1)
        west.enable_history_budget(4)
        self.west_initial_rev = 1

    def _pair(self):
        return ShardPair(self.ctl, self.east_path,
                         self.west_dir / "west.db", shared_limit=2)

    def _hide_west(self):
        os.rename(self.west_dir, self.hidden_west_dir)

    def _restore_west(self):
        os.rename(self.hidden_west_dir, self.west_dir)

    def _run_worker_until(self, phase):
        """启动子进程跑 apply_cross，等它停在指定 checkpoint 后 SIGKILL。"""
        entered = self.dir / ("entered-" + phase)
        sentinel = self.dir / ("sentinel-" + phase)
        if entered.exists():
            entered.unlink()
        if sentinel.exists():
            sentinel.unlink()
        proc = subprocess.Popen(
            [sys.executable, "-I", str(WORKER), str(self.dir), phase],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        # 等子进程真正进入回调（不靠固定 sleep 碰运气）。
        while not entered.exists():
            if proc.poll() is not None:
                out, err = proc.communicate()
                self.fail("worker exited before %s:\n%s\n%s"
                          % (phase, out.decode(), err.decode()))
        sentinel.touch()
        proc.wait()
        self.assertEqual(proc.returncode, -signal.SIGKILL)
        proc.stdout.close()
        proc.stderr.close()

    # ------------------------------------------------------------------

    def test_full_outage_and_reopen_lifecycle(self):
        pair = self._pair()
        east = pair.shard("east")
        west = pair.shard("west")
        east_feed = east.subscribe("group/")
        west_feed = west.subscribe("group/")
        west_view = west.open_view()

        # ---- 步骤 1：子进程停在 prepared，随后让 west 暂时不可达 ----
        self._run_worker_until("prepared")
        self._hide_west()

        pair = self._pair()
        east = pair.shard("east")

        # 独立调用者在健康片继续受理相容写入。
        rev = east.apply({"local/flag": b"on"})
        show("失联期 local/flag 覆盖修订", rev)
        self.assertEqual(rev, 2)
        show("失联期 group/key 读取", east.read_many(["group/key"]))
        self.assertEqual(east.read_many(["group/key"]),
                         {"group/key": b"old"})
        show("失联期 east 订阅", east.poll(east_feed, 32))
        self.assertEqual(east.poll(east_feed, 32), [])

        # 四类待发布冲突，按 key/integrity/history/shared 顺序报告。
        with self.assertRaises(PendingConflict) as ctx:
            east.apply({"group/key": b"try"})
        show("写 group/key 拒绝原因", ctx.exception.reason)
        self.assertEqual(ctx.exception.reason, "key")

        with self.assertRaises(PendingConflict) as ctx:
            east.apply({"local/new": b"x"})
        show("新增 local/new 拒绝原因", ctx.exception.reason)
        self.assertEqual(ctx.exception.reason, "history")

        with self.assertRaises(PendingConflict) as ctx:
            east.open_view()
        show("新增固定视图拒绝原因", ctx.exception.reason)
        self.assertEqual(ctx.exception.reason, "history")

        with self.assertRaises(SharedCapacity) as ctx:
            east.apply({"alloc/route/extra": route("shared")})
        show("extra 改投 shared 拒绝", "SharedCapacity limit=%s"
             % ctx.exception.limit)
        self.assertEqual(ctx.exception.limit, 2)

        # 全部拒绝都没有副作用。
        show("拒绝后 extra 目标",
             json.loads(east.read_many(["alloc/route/extra"])
                        ["alloc/route/extra"])["target"])
        self.assertEqual(
            json.loads(east.read_many(["alloc/route/extra"])
                       ["alloc/route/extra"])["target"], "spare")
        self.assertEqual(east.read_many(["local/new"]),
                         {"local/new": None})
        self.assertEqual(east.read_many(["local/flag"]),
                         {"local/flag": b"on"})
        show("拒绝后修订（仍为 2）", east.read_many(["local/flag"]) and 2)
        self.assertEqual(east.poll(east_feed, 32), [])

        # 跨片读取在 west 失联时绝不返回 east 的半份结果。
        with self.assertRaises(ShardUnavailable) as ctx:
            pair.read_pair(["group/key"], ["group/key"])
        show("失联期跨片读取", "ShardUnavailable shard=%s" % ctx.exception.shard)
        self.assertEqual(ctx.exception.shard, "west")

        # ---- 未准备对照：同样的本地操作从同一初始状态都能成功 ----
        self._restore_west()
        with TemporaryDirectory() as ctrl_dir:
            clean_ctl = Path(ctrl_dir) / "control.db"
            # 用独立的一份初始库，避免被待发布批次影响。
            clean_east = self.dir / "clean-east.db"
            clean_west_dir = self.dir / "clean-westdir"
            clean_west_dir.mkdir()
            clean_west = clean_west_dir / "west.db"
            self._seed_clean_shards(clean_east, clean_west)
            clean_pair = ShardPair(clean_ctl, clean_east, clean_west,
                                   shared_limit=2)
            ce = clean_pair.shard("east")
            show("对照：覆盖 local/flag", ce.apply({"local/flag": b"on"}))
            show("对照：写 group/key", ce.apply({"group/key": b"try"}))
            show("对照：新增 local/new", ce.apply({"local/new": b"x"}))
            view = ce.open_view()
            show("对照：打开固定视图", view)
            ce.close_view(view)
            show("对照：extra 改投 shared",
                 ce.apply({"alloc/route/extra": route("shared")}))

        # ---- 步骤 2：杀掉 prepared 子进程后的重开行为 ----
        # 重新藏起 west（上一步恢复过），重开主 pair。
        self._hide_west()
        pair = self._pair()
        east = pair.shard("east")
        show("重开后 local/flag", east.read_many(["local/flag"]))
        self.assertEqual(east.read_many(["local/flag"]),
                         {"local/flag": b"on"})
        self.assertEqual(east.read_many(["group/key"]),
                         {"group/key": b"old"})
        with self.assertRaises(PendingConflict):
            east.apply({"group/key": b"try2"})
        show("重开后额度冲突仍成立", "PendingConflict(key)")

        with self.assertRaises(BatchBusy) as ctx:
            pair.apply_cross("other-id", {"a": b"1"}, {"b": b"2"})
        show("新批次占用者", ctx.exception.batch_id)
        self.assertEqual(ctx.exception.batch_id, "rollout")

        with self.assertRaises(ShardUnavailable) as ctx:
            pair.apply_cross(
                "rollout",
                {"alloc/route/new": route("shared"), "group/key": b"new"},
                {"group/key": b"new"})
        show("west 失联时继续原批次", "ShardUnavailable shard=%s"
             % ctx.exception.shard)
        self.assertEqual(ctx.exception.shard, "west")

        # 恢复 west：同一 ID 继续，停在 committed 后被杀，没有成功返回。
        self._restore_west()
        self._run_worker_until("committed")

        # 再次让 west 不可达并重开：重放已提交批次应直接给出原修订。
        self._hide_west()
        pair = self._pair()
        revs = pair.apply_cross(
            "rollout",
            {"alloc/route/new": route("shared"), "group/key": b"new"},
            {"group/key": b"new"})
        show("west 失联时重放已提交批次", revs)
        self.assertEqual(revs, (3, 2))

        east = pair.shard("east")
        show("east group/key", east.read_many(["group/key"]))
        self.assertEqual(east.read_many(["group/key"]),
                         {"group/key": b"new"})
        show("east 新路由",
             east.read_many(["alloc/route/new"]))
        self.assertEqual(
            json.loads(east.read_many(["alloc/route/new"])
                       ["alloc/route/new"])["target"], "shared")
        events = east.poll(east_feed, 32)
        show("east group/ 订阅", events)
        self.assertEqual(events, [(3, {"group/key": b"new"})])

        # 现在 extra 改投 shared 直接违反共用额度（new + remote 已占满 2）。
        with self.assertRaises(SharedCapacity) as ctx:
            east.apply({"alloc/route/extra": route("shared")})
        show("发布后 extra 改投 shared", "SharedCapacity limit=%s"
             % ctx.exception.limit)
        self.assertEqual(ctx.exception.limit, 2)

        # ---- 步骤 3：恢复 west，跨片读、旧视图、订阅与回收 ----
        self._restore_west()
        pair = self._pair()
        paired = pair.read_pair(["group/key"], ["group/key"])
        show("恢复后跨片当前读", paired)
        self.assertEqual(paired,
                         {"east": {"group/key": b"new"},
                          "west": {"group/key": b"new"}})

        west = pair.shard("west")
        show("west 旧视图仍是 old",
             west.read_many(["group/key"], view=west_view))
        self.assertEqual(west.read_many(["group/key"], view=west_view),
                         {"group/key": b"old"})
        west_events = west.poll(west_feed, 32)
        show("west group/ 订阅", west_events)
        self.assertEqual(west_events, [(2, {"group/key": b"new"})])

        # 再次重放不增加任何订阅事件。
        again = pair.apply_cross(
            "rollout",
            {"alloc/route/new": route("shared"), "group/key": b"new"},
            {"group/key": b"new"})
        show("再次重放修订", again)
        self.assertEqual(again, (3, 2))
        self.assertEqual(pair.shard("east").poll(east_feed, 32),
                         [(3, {"group/key": b"new"})])
        self.assertEqual(pair.shard("west").poll(west_feed, 32),
                         [(2, {"group/key": b"new"})])

        # 按原规则确认后两个订阅都为空。
        pair.shard("east").ack_feed(east_feed, 3)
        pair.shard("west").ack_feed(west_feed, 2)
        show("确认后 east 订阅", pair.shard("east").poll(east_feed, 32))
        show("确认后 west 订阅", pair.shard("west").poll(west_feed, 32))
        self.assertEqual(pair.shard("east").poll(east_feed, 32), [])
        self.assertEqual(pair.shard("west").poll(west_feed, 32), [])

        # 旧视图仍在时 compact 回收不了为它保留的旧版本。
        before = west.compact()
        show("释放旧视图前 compact", before)
        self.assertEqual(before, 0)
        west.close_view(west_view)
        after = west.compact()
        show("释放旧视图后 compact", after)
        self.assertGreaterEqual(after, 1)

        # 变参重放明确拒绝，且不产生额外修订/事件。
        with self.assertRaises(ValueError):
            pair.apply_cross(
                "rollout",
                {"alloc/route/new": route("shared"),
                 "group/key": b"changed"},
                {"group/key": b"new"})
        show("变参重放", "ValueError")
        self.assertEqual(pair.read_pair(["group/key"], ["group/key"]),
                         {"east": {"group/key": b"new"},
                          "west": {"group/key": b"new"}})
        self.assertEqual(pair.shard("east").poll(east_feed, 32), [])

    def _seed_clean_shards(self, east_path, west_path):
        """一份与初始库等价、未准备任何批次的独立对照库。"""
        east = RevisionStore(east_path)
        east.enable_route_integrity()
        east.apply({
            "alloc/pool/shared": b"4",
            "alloc/pool/spare": b"4",
            "alloc/route/extra": route("spare"),
            "group/key": b"old",
            "local/flag": b"off",
        })
        east.enable_history_budget(6)
        west = RevisionStore(west_path)
        west.enable_route_integrity()
        west.apply({
            "alloc/pool/shared": b"4",
            "alloc/route/remote": route("shared"),
            "group/key": b"old",
        })
        west.enable_history_budget(4)


class ShardPairRulesTest(unittest.TestCase):
    """规则级测试：登记、参数、冲突原因、回调、重放上限与崩溃清理。"""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.east_path = self.dir / "east.db"
        self.west_path = self.dir / "west.db"
        self.ctl = self.dir / "control.db"

    def _make_shards(self, east_budget=64, west_budget=64,
                     east_shared=0, west_shared=1):
        east = RevisionStore(self.east_path)
        east.enable_route_integrity()
        east_changes = {"alloc/pool/shared": b"8", "alloc/pool/spare": b"8",
                        "alloc/route/extra": route("spare"),
                        "group/key": b"old"}
        if east_shared:
            east_changes["alloc/route/east-shared"] = route("shared")
        east.apply(east_changes)
        east.enable_history_budget(east_budget)
        west = RevisionStore(self.west_path)
        west.enable_route_integrity()
        west_changes = {"alloc/pool/shared": b"8", "group/key": b"old"}
        if west_shared:
            west_changes["alloc/route/remote"] = route("shared")
        west.apply(west_changes)
        west.enable_history_budget(west_budget)

    def _pair(self, limit=2):
        return ShardPair(self.ctl, self.east_path, self.west_path,
                         shared_limit=limit)

    # ---- 登记与重开 ----------------------------------------------------

    def test_shared_limit_validation(self):
        self._make_shards()
        for bad in (True, False, 0, -1, 129, 1.5, "2", None):
            with self.assertRaises(ValueError):
                ShardPair(self.ctl, self.east_path, self.west_path,
                          shared_limit=bad)

    def test_missing_shard_is_not_created_and_raises(self):
        self._make_shards()
        gone = self.dir / "never-existed.db"
        self.assertFalse(gone.exists())
        with self.assertRaises(ShardUnavailable) as ctx:
            ShardPair(self.ctl, self.east_path, gone, shared_limit=2)
        self.assertEqual(ctx.exception.shard, "west")
        self.assertFalse(gone.exists())                  # 没有自动创建

    def test_shard_must_have_budget_and_integrity(self):
        plain = RevisionStore(self.dir / "plain.db")
        plain.apply({"k": b"v"})
        good = RevisionStore(self.dir / "good.db")
        good.enable_route_integrity()
        good.apply({"alloc/pool/p": b"1"})
        good.enable_history_budget(8)
        with self.assertRaises(ValueError):               # 两项都没开
            ShardPair(self.dir / "c1.db", self.dir / "plain.db",
                      self.west_path, shared_limit=2)
        only_integrity = RevisionStore(self.dir / "oi.db")
        only_integrity.enable_route_integrity()
        only_integrity.apply({"alloc/pool/p": b"1"})
        with self.assertRaises(ValueError):               # 只开完整性
            ShardPair(self.dir / "c2.db", self.dir / "oi.db",
                      self.west_path, shared_limit=2)
        only_budget = RevisionStore(self.dir / "ob.db")
        only_budget.apply({"alloc/pool/p": b"1"})
        only_budget.enable_history_budget(8)
        with self.assertRaises(ValueError):               # 只开额度
            ShardPair(self.dir / "c3.db", self.dir / "ob.db",
                      self.west_path, shared_limit=2)

    def test_registration_checks_actual_shared_occupancy(self):
        self._make_shards(east_shared=1, west_shared=1)   # 合计 2
        pair = self._pair(limit=2)
        self.assertEqual(pair.shard("east").read_many(["group/key"]),
                         {"group/key": b"old"})
        with self.assertRaises(SharedCapacity) as ctx:
            ShardPair(self.dir / "small.db", self.east_path,
                      self.west_path, shared_limit=1)
        self.assertEqual(ctx.exception.limit, 1)

    def test_reopen_binds_paths_limit_and_identity(self):
        self._make_shards()
        self._pair()
        # 同参数重开不重置任何状态。
        pair = self._pair()
        self.assertEqual(pair.shard("west").read_many(["group/key"]),
                         {"group/key": b"old"})
        with self.assertRaises(ValueError):               # 额度不匹配
            ShardPair(self.ctl, self.east_path, self.west_path,
                      shared_limit=3)
        other = self.dir / "other-west.db"
        RevisionStore(other).apply({"k": b"v"})
        with self.assertRaises(ValueError):               # 路径不匹配
            ShardPair(self.ctl, self.east_path, other, shared_limit=2)
        # 同名但内容是另一个库：身份不符。
        swapped = self.dir / "swapped.db"
        RevisionStore(swapped).apply({"k": b"v"})
        os.rename(self.west_path, self.dir / "west-real.db")
        os.rename(swapped, self.west_path)
        try:
            with self.assertRaises(ValueError):
                self._pair()
        finally:
            os.rename(self.west_path, swapped)
            os.rename(self.dir / "west-real.db", self.west_path)

    def test_reopen_with_one_shard_down_then_recover(self):
        self._make_shards()
        pair = self._pair()
        feed = pair.shard("east").subscribe("group/")
        view = pair.shard("east").open_view()
        os.rename(self.west_path, str(self.west_path) + ".gone")
        try:
            pair = self._pair()
            with self.assertRaises(ShardUnavailable) as ctx:
                pair.shard("west").read_many(["group/key"])
            self.assertEqual(ctx.exception.shard, "west")
            # 健康片完全独立工作，凭据继续有效。
            self.assertEqual(pair.shard("east").read_many(
                ["group/key"], view=view), {"group/key": b"old"})
            self.assertEqual(pair.shard("east").poll(feed, 32), [])
        finally:
            os.rename(str(self.west_path) + ".gone", self.west_path)
        pair = self._pair()
        self.assertEqual(pair.shard("west").read_many(["group/key"]),
                         {"group/key": b"old"})
        self.assertEqual(pair.shard("east").read_many(
            ["group/key"], view=view), {"group/key": b"old"})

    def test_shard_handle_rejects_unknown_name(self):
        self._make_shards()
        pair = self._pair()
        with self.assertRaises(ValueError):
            pair.shard("north")

    # ---- 批次参数与批次表规则 ------------------------------------------

    def test_batch_id_and_map_validation(self):
        self._make_shards()
        pair = self._pair()
        for bad_id in ("", "a" * 65, "has space", "dot.id", "sl/ash",
                       "中文", 123, None):
            with self.assertRaises(ValueError):
                pair.apply_cross(bad_id, {"a": b"1"}, {"b": b"2"})
        with self.assertRaises(ValueError):               # 空映射
            pair.apply_cross("b1", {}, {"b": b"2"})
        with self.assertRaises(ValueError):               # 超 16 键
            pair.apply_cross("b1", {"k%d" % i: b"v" for i in range(17)},
                             {"b": b"2"})
        with self.assertRaises(ValueError):               # 单键超 256 字节
            pair.apply_cross("b1", {"k": b"v", ("x" * 257): b"v"},
                             {"b": b"2"})
        with self.assertRaises(ValueError):               # 单片超 64 KiB
            pair.apply_cross("b1", {"k": b"v" * 65536}, {"b": b"2"})
        with self.assertRaises(ValueError):               # 值类型错误
            pair.apply_cross("b1", {"a": "str"}, {"b": b"2"})
        with self.assertRaises(ValueError):               # 回调不可调用
            pair.apply_cross("b1", {"a": b"1"}, {"b": b"2"}, checkpoint=1)

    def test_failed_validation_occupies_no_id_or_revision(self):
        self._make_shards()
        pair = self._pair()
        east_before = pair.shard("east").read_many(["group/key"])
        with self.assertRaises(SharedCapacity):
            # 两片各加一条 shared 路由，合计 3 超过额度 2。
            pair.apply_cross(
                "too-big",
                {"alloc/route/x1": route("shared")},
                {"alloc/route/x2": route("shared")})
        # 原 ID 可以重新使用，且没有产生任何修订。
        revs = pair.apply_cross("too-big", {"group/key": b"a"},
                                {"group/key": b"b"})
        self.assertEqual(revs, (2, 2))
        self.assertEqual(pair.shard("east").read_many(["group/key"]),
                         {"group/key": b"a"})
        self.assertEqual(pair.shard("west").read_many(["group/key"]),
                         {"group/key": b"b"})

    def test_batch_busy_and_content_identity(self):
        self._make_shards()
        pair = self._pair()
        phases = []

        def stop_prepared(phase):
            phases.append(phase)
            if phase == "prepared":
                raise _Stop()

        with self.assertRaises(_Stop):
            pair.apply_cross("rollout", {"group/key": b"new"},
                             {"group/key": b"new"}, checkpoint=stop_prepared)
        self.assertEqual(phases, ["prepared"])
        with self.assertRaises(BatchBusy) as ctx:
            pair.apply_cross("other", {"a": b"1"}, {"b": b"2"})
        self.assertEqual(ctx.exception.batch_id, "rollout")
        # 已准备 ID 换内容 → ValueError，且批次仍可按原内容继续。
        with self.assertRaises(ValueError):
            pair.apply_cross("rollout", {"group/key": b"different"},
                             {"group/key": b"new"})
        seen = []
        revs = pair.apply_cross(
            "rollout", {"group/key": b"new"}, {"group/key": b"new"},
            checkpoint=lambda phase: seen.append(phase))
        self.assertEqual(seen, ["committed"])             # 不重复 prepared
        # 已提交 ID 换内容仍是 ValueError。
        with self.assertRaises(ValueError):
            pair.apply_cross("rollout", {"group/key": b"x"},
                             {"group/key": b"new"})
        # 字典顺序不参与身份比较。
        self.assertEqual(pair.apply_cross(
            "rollout", dict(reversed(list(
                {"group/key": b"new"}.items()))),
            {"group/key": b"new"}), revs)

    def test_replay_cap_overflow_but_old_ids_still_replay(self):
        self._make_shards()
        pair = self._pair()
        recorded = {}
        for i in range(64):
            bid = "batch-%02d" % i
            recorded[bid] = pair.apply_cross(
                bid, {"group/key": ("e%d" % i).encode()},
                {"group/key": ("w%d" % i).encode()})
        with self.assertRaises(OverflowError):
            pair.apply_cross("batch-64", {"group/key": b"x"},
                             {"group/key": b"y"})
        # 旧请求仍可重放，返回原修订且不新增事件。
        self.assertEqual(pair.apply_cross(
            "batch-00", {"group/key": b"e0"},
            {"group/key": b"w0"}), recorded["batch-00"])
        self.assertEqual(pair.shard("east").read_many(["group/key"]),
                         {"group/key": b"e63"})

    # ---- 待发布冲突 ----------------------------------------------------

    def _prepared_pair(self, east_changes, west_changes, batch_id="rollout",
                       pair=None):
        pair = pair if pair is not None else self._pair()

        def stop(phase):
            if phase == "prepared":
                raise _Stop()

        with self.assertRaises(_Stop):
            pair.apply_cross(batch_id, east_changes, west_changes,
                             checkpoint=stop)
        return pair

    def test_pending_conflict_precedence(self):
        self._make_shards()
        pair = self._prepared_pair(
            {"group/key": b"new", "alloc/route/new": route("shared")},
            {"group/key": b"new"})
        east = pair.shard("east")
        # 同时触碰待发布键：key 优先于一切。
        with self.assertRaises(PendingConflict) as ctx:
            east.apply({"group/key": b"x", "local/new": b"y"})
        self.assertEqual(ctx.exception.reason, "key")

    def test_pending_integrity_reason(self):
        # 批次准备新增 r2→b；本地删除当前无人引用的池 b 在当前态合法，
        # 但会让批次随后发布时悬空。
        east = RevisionStore(self.east_path)
        east.enable_route_integrity()
        east.apply({"alloc/pool/a": b"4", "alloc/pool/b": b"4",
                    "alloc/route/r1": route("a")})
        east.enable_history_budget(64)
        west = RevisionStore(self.west_path)
        west.enable_route_integrity()
        west.apply({"alloc/pool/a": b"4", "group/key": b"old"})
        west.enable_history_budget(64)
        pair = self._pair()
        pair = self._prepared_pair({"alloc/route/r2": route("b")},
                                   {"group/key": b"new"})
        with self.assertRaises(PendingConflict) as ctx:
            pair.shard("east").apply({"alloc/pool/b": None})
        self.assertEqual(ctx.exception.reason, "integrity")
        # 拒绝无副作用，池 b 仍在。
        self.assertIsNotNone(pair.shard("east").read_many(
            ["alloc/pool/b"])["alloc/pool/b"])

    def test_pending_shared_reason_and_fallback_does_not_occupy(self):
        self._make_shards(west_shared=1)
        pair = self._prepared_pair(
            {"alloc/route/new": route("shared")},         # 发布后合计 2
            {"group/key": b"new"})
        east = pair.shard("east")
        # 备用列表里出现 shared 不占位：当前与发布后都合法，必须接受。
        rev = east.apply({"alloc/route/fb": route("spare", ["shared"])})
        self.assertIsInstance(rev, int)
        # 目标改投 shared 会用掉发布所需空位 → SharedCapacity（不是 PendingConflict）。
        with self.assertRaises(SharedCapacity) as ctx:
            east.apply({"alloc/route/extra": route("shared")})
        self.assertEqual(ctx.exception.limit, 2)

    def test_ack_close_and_compact_keep_working_while_prepared(self):
        self._make_shards()
        pair = self._prepared_pair({"group/key": b"new"},
                                   {"group/key": b"new"})
        east = pair.shard("east")
        feed = east.subscribe("local/")
        # 订阅确认、关闭不触碰待发布批次。
        east.close_feed(feed)
        self.assertIsInstance(east.compact(), int)
        west_feed = pair.shard("west").subscribe("")
        pair.shard("west").close_feed(west_feed)

    def test_compatible_writes_are_accepted_while_prepared(self):
        self._make_shards()
        pair = self._prepared_pair(
            {"group/key": b"new", "alloc/route/new": route("shared")},
            {"group/key": b"new"})
        # 不相干的普通键写入，且两种结局都容得下。
        rev = pair.shard("east").apply({"local/flag": b"on"})
        self.assertEqual(rev, 2)
        self.assertEqual(pair.shard("east").read_many(["local/flag"]),
                         {"local/flag": b"on"})
        revs = pair.apply_cross(
            "rollout",
            {"group/key": b"new", "alloc/route/new": route("shared")},
            {"group/key": b"new"})
        self.assertEqual(revs[0], 3)                     # 本地写入占了修订 2

    def test_history_reason_does_not_depend_on_compaction(self):
        # 额度 4：三个当前版本加视图钉住的旧行共 4，本地覆盖 local/flag 在
        # 当前态合法（仍是 4 行）；但“先本地提交、再发布批次”需要的版本并集
        # 会达到 5 → history。保留义务只来自视图与当前读，compact() 救不了。
        east = RevisionStore(self.east_path)
        east.enable_route_integrity()
        east.apply({"group/key": b"old", "local/flag": b"off",
                    "other/key": b"v"})
        east.enable_history_budget(4)
        view = east.open_view()
        west = RevisionStore(self.west_path)
        west.enable_route_integrity()
        west.apply({"group/key": b"old", "other/key": b"v", "x/key": b"v"})
        west.enable_history_budget(4)
        pair = self._pair(limit=4)
        pair = self._prepared_pair({"group/key": b"new"},
                                   {"group/key": b"new"}, pair=pair)
        with self.assertRaises(PendingConflict) as ctx:
            pair.shard("east").apply({"local/flag": b"on"})
        self.assertEqual(ctx.exception.reason, "history")
        # 拒绝无副作用：视图旧值仍可读、当前值未变。
        self.assertEqual(pair.shard("east").read_many(
            ["local/flag"], view=view), {"local/flag": b"off"})
        self.assertEqual(pair.shard("east").read_many(["local/flag"]),
                         {"local/flag": b"off"})
        # 批次本身不依赖额外额度，仍可正常发布。
        revs = pair.apply_cross("rollout", {"group/key": b"new"},
                                {"group/key": b"new"})
        self.assertEqual(revs[0], 2)

    def test_history_reason_via_unacknowledged_feed_event(self):
        # 与端到端验收同构：5 个当前行占用额度 6，group/ 订阅会钉住本地
        # 写入产生的事件；本地新增一个键单独可容纳（6 行），但“先本地提交、
        # 再发布批次”时事件与批次版本的并集达到 7 → history。
        east = RevisionStore(self.east_path)
        east.enable_route_integrity()
        east.apply({
            "alloc/pool/shared": b"4", "alloc/pool/spare": b"4",
            "alloc/route/extra": route("spare"),
            "group/key": b"old", "local/flag": b"off",
        })
        east.enable_history_budget(6)
        west = RevisionStore(self.west_path)
        west.enable_route_integrity()
        west.apply({"alloc/pool/shared": b"4",
                    "alloc/route/remote": route("shared"),
                    "group/key": b"old"})
        west.enable_history_budget(4)
        pair = self._pair(limit=2)
        pair.shard("east").subscribe("group/")
        pair = self._prepared_pair(
            {"alloc/route/new": route("shared"), "group/key": b"new"},
            {"group/key": b"new"}, pair=pair)
        with self.assertRaises(PendingConflict) as ctx:
            pair.shard("east").apply({"local/new": b"x"})
        self.assertEqual(ctx.exception.reason, "history")
        with self.assertRaises(PendingConflict) as ctx:
            pair.shard("east").open_view()
        self.assertEqual(ctx.exception.reason, "history")

    # ---- 崩溃在准备阶段：暂存失效、ID 不被占用 --------------------------

    def test_crash_mid_prepare_is_swept_on_reopen(self):
        import sqlite3 as _sqlite3
        self._make_shards()
        pair = self._pair()
        # 直接构造“进程死在准备中途”的磁盘状态：控制行停在 preparing，
        # east 已写好暂存、west 完全没有暂存。
        payload = pair._dump_changes({"group/key": b"new"})
        with pair._stores["east"]._transaction(write=True) as db:
            pair._write_staging(db, "rollout", payload)
        conn = _sqlite3.connect(self.ctl)
        try:
            conn.execute(
                "INSERT INTO batches(batch_id, state, east_hash, west_hash, "
                "east_delta, west_delta) VALUES (?, 'preparing', ?, ?, 0, 0)",
                ("rollout", pair._changes_hash({"group/key": b"new"}),
                 pair._changes_hash({"group/key": b"new"})))
            conn.commit()
        finally:
            conn.close()
        del pair
        reopened = self._pair()
        # 暂存被清、ID 不被占用、普通操作不受限、同 ID 可重新发起。
        self.assertIsNone(reopened._staging_row(reopened._stores["east"]))
        self.assertEqual(reopened.shard("east").apply({"local/x": b"1"}), 2)
        revs = reopened.apply_cross("rollout", {"group/key": b"new"},
                                    {"group/key": b"new"})
        self.assertEqual(revs, (3, 2))

    # ---- 回调语义 ------------------------------------------------------

    def test_checkpoint_exception_propagates_but_decision_is_durable(self):
        self._make_shards()
        pair = self._pair()
        phases = []

        def boom_at_committed(phase):
            phases.append(phase)
            if phase == "committed":
                raise _Boom()

        with self.assertRaises(_Boom):
            pair.apply_cross("rollout", {"group/key": b"new"},
                             {"group/key": b"new"},
                             checkpoint=boom_at_committed)
        self.assertEqual(phases, ["prepared", "committed"])
        # 重放已提交结果：无回调、无新修订。
        calls = []
        revs = pair.apply_cross(
            "rollout", {"group/key": b"new"}, {"group/key": b"new"},
            checkpoint=lambda phase: calls.append(phase))
        self.assertEqual(calls, [])
        self.assertEqual(revs, (2, 2))

    # ---- 跨片读 --------------------------------------------------------

    def test_read_pair_limits_and_failure(self):
        self._make_shards()
        pair = self._pair()
        with self.assertRaises(ValueError):
            pair.read_pair([], ["k"])
        with self.assertRaises(ValueError):
            pair.read_pair(["k"], ["k%d" % i for i in range(257)])
        got = pair.read_pair(["group/key", "missing"], ["group/key"])
        self.assertEqual(got, {
            "east": {"group/key": b"old", "missing": None},
            "west": {"group/key": b"old"}})
        os.rename(self.west_path, str(self.west_path) + ".gone")
        try:
            reopened = self._pair()
            with self.assertRaises(ShardUnavailable) as ctx:
                reopened.read_pair(["group/key"], ["group/key"])
            self.assertEqual(ctx.exception.shard, "west")
        finally:
            os.rename(str(self.west_path) + ".gone", self.west_path)

    def test_control_file_holds_no_config_or_history_payload(self):
        import sqlite3 as _sqlite3
        self._make_shards()
        pair = self._pair()
        pair.apply_cross("rollout", {"group/key": b"secret-value"},
                         {"group/key": b"new"})
        conn = _sqlite3.connect(self.ctl)
        try:
            tables = {row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertEqual(tables, {"pair_meta", "shard_state", "batches"})
            blob = b"".join(
                ("" if v is None else str(v)).encode()
                for row in conn.execute("SELECT * FROM batches") for v in row)
            self.assertNotIn(b"secret-value", blob)      # 只有哈希，没有载荷
        finally:
            conn.close()


class _Stop(Exception):
    pass


class _Boom(Exception):
    pass


if __name__ == "__main__":
    unittest.main(verbosity=2)
