"""Acceptance scenarios and unit tests for managed pool/route config."""

import json
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import (HistoryFull, InvalidAllocation, NoRetirementPlan,
                            RevisionStore)


def show(label, value):
    print(f"  {label}: {value}")


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


def targets(store, names, view=None):
    keys = ["alloc/route/" + name for name in names]
    return {key: (None if value is None else json.loads(value)["target"])
            for key, value in store.read_many(keys, view=view).items()}


class RouteIntegrityAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"

    def test_scenario_1_enable_on_existing_store_and_atomic_swap(self):
        p = self.path
        s = RevisionStore(p)
        show("修订1", s.apply({"cfg/note": b"existing"}))
        # 未启用：受管前缀下仍可写任意合法字节，哪怕语义悬空
        show("修订2", s.apply({"alloc/route/lost": route("ghost")}))
        early = RevisionStore(p)                        # 启用前创建的另一实例
        with self.assertRaises(InvalidAllocation) as ctx:
            s.enable_route_integrity()
        show("悬空路由时启用", "InvalidAllocation: %s" % ctx.exception)
        show("修订3（仍未启用）", s.apply({"alloc/route/lost": b"not even json"}))
        show("修订4（修好）", s.apply({"alloc/route/lost": None}))
        self.assertIsNone(s.enable_route_integrity())
        self.assertIsNone(early.enable_route_integrity())   # 同库重复启用无副作用
        s.enable_history_budget(64)
        feed = s.subscribe("alloc/")
        # 启用不产生修订：下一批仍是修订5
        self.assertEqual(s.apply({
            "alloc/pool/p": b"1", "alloc/pool/q": b"1",
            "alloc/route/r1": route("p"), "alloc/route/r2": route("q"),
        }), 5)
        # 启用前创建的实例也遵守：单批交换两条路由的目标，最终状态合法
        show("单批交换", early.apply({
            "alloc/route/r1": route("q"), "alloc/route/r2": route("p"),
        }))
        show("交换后目标", targets(s, ["r1", "r2"]))
        self.assertEqual(targets(s, ["r1", "r2"]),
                         {"alloc/route/r1": "q", "alloc/route/r2": "p"})
        # 单独把其中一条移到对方所在的满池 → 拒绝
        with self.assertRaises(InvalidAllocation) as ctx:
            early.apply({"alloc/route/r1": route("p")})
        show("单迁满池", "InvalidAllocation: %s" % ctx.exception)
        show("拒绝后目标", targets(s, ["r1", "r2"]))
        self.assertEqual(targets(s, ["r1", "r2"]),
                         {"alloc/route/r1": "q", "alloc/route/r2": "p"})
        events = s.poll(feed, 32)
        show("拒绝后订阅", events)
        self.assertEqual([rev for rev, _ in events], [5, 6])   # 拒绝无事件
        show("拒绝后下一批", s.apply({"cfg/note": b"after"}))  # 修订号未被占
        self.assertEqual(s.read_many(["cfg/note"]), {"cfg/note": b"after"})

    def test_scenario_2_atomic_retirement_with_budget_and_views(self):
        p = self.path
        s = RevisionStore(p)
        s.enable_route_integrity()
        show("修订1", s.apply({
            "alloc/pool/a": b"1", "alloc/pool/e": b"1", "alloc/pool/b": b"1",
            "alloc/pool/c": b"1", "alloc/pool/d": b"1",
            "alloc/route/r1": route("a", ["e", "b", "c", "d"]),
            "alloc/route/r2": route("e", ["b"]),
            "alloc/route/r3": route("b"),
        }))
        s.enable_history_budget(12)
        v1 = s.open_view()                              # 首个修订的固定视图
        feed = s.subscribe("alloc/")
        try:
            s.retire_pools(["a", "e"])
        except NoRetirementPlan as exc:
            show("首次退役", "NoRetirementPlan: %s" % exc)
        else:
            raise AssertionError("b 满员时 r2 无处可去，应无解")
        show("扩容 b", s.apply({"alloc/pool/b": b"2"}))     # 修订2
        try:
            s.retire_pools(["a", "e"])
        except HistoryFull as exc:
            show("二次退役", "HistoryFull: %s" % exc)
        else:
            raise AssertionError("首个视图钉住旧版本，应报 HistoryFull")
        show("两次拒绝后订阅", s.poll(feed, 32))
        self.assertEqual(s.poll(feed, 32), [(2, {"alloc/pool/b": b"2"})])
        s.close_view(v1)
        v2 = s.open_view()                              # 固定在扩容后的视图
        rev = s.retire_pools(["a", "e"])
        show("退役提交", rev)
        self.assertEqual(rev, 3)                        # 两次拒绝均未占修订号

        reopened = RevisionStore(p)
        pools = reopened.read_many(["alloc/pool/" + n for n in "aebcd"])
        show("重开后当前池", pools)
        self.assertEqual(pools, {
            "alloc/pool/a": None, "alloc/pool/e": None, "alloc/pool/b": b"2",
            "alloc/pool/c": b"1", "alloc/pool/d": b"1"})
        current = targets(reopened, ["r1", "r2", "r3"])
        show("当前目标", current)
        # 正确安排：r1→c、r2→b（贪心会抢走 r2 唯一的 b，选 d 则违背偏好）
        self.assertEqual(current, {"alloc/route/r1": "c", "alloc/route/r2": "b",
                                   "alloc/route/r3": "b"})
        show("V2 原目标", targets(reopened, ["r1", "r2", "r3"], view=v2))
        self.assertEqual(targets(reopened, ["r1", "r2", "r3"], view=v2),
                         {"alloc/route/r1": "a", "alloc/route/r2": "e",
                          "alloc/route/r3": "b"})
        self.assertEqual(reopened.read_many(["alloc/pool/b"], view=v2),
                         {"alloc/pool/b": b"2"})
        events = reopened.poll(feed, 32)
        show("订阅完整事件", events)
        self.assertEqual([rev for rev, _ in events], [2, 3])   # 拒绝无事件
        self.assertEqual(events[0][1], {"alloc/pool/b": b"2"})
        self.assertEqual(events[1][1]["alloc/pool/a"], None)
        self.assertEqual(events[1][1]["alloc/pool/e"], None)
        self.assertEqual(json.loads(events[1][1]["alloc/route/r1"]),
                         {"target": "c", "fallbacks": ["e", "b", "c", "d"]})
        self.assertEqual(json.loads(events[1][1]["alloc/route/r2"]),
                         {"target": "b", "fallbacks": ["b"]})
        self.assertNotIn("alloc/route/r3", events[1][1])       # 未迁移不写入
        self.assertEqual(reopened.read_many(["alloc/route/r3"]),
                         {"alloc/route/r3": route("b")})       # 原值原样

    def test_scenario_3_preference_vector_is_lexicographic(self):
        s = RevisionStore(self.path)
        s.enable_route_integrity()
        s.apply({
            "alloc/pool/src1": b"1", "alloc/pool/src2": b"1",
            "alloc/pool/p1": b"1", "alloc/pool/p2": b"1", "alloc/pool/p3": b"1",
            "alloc/route/x": route("src1", ["p1", "p2"]),
            "alloc/route/y": route("src2", ["p1", "ghost", "p3"]),
        })
        # 可行向量只有 (0,2) 与 (1,0)：字典序取 (0,2)，尽管其下标之和更大
        show("退役", s.retire_pools(["src1", "src2"]))
        got = targets(s, ["x", "y"])
        show("安排", got)
        self.assertEqual(got, {"alloc/route/x": "p1", "alloc/route/y": "p3"})


class RouteIntegrityRulesTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"
        self.store = RevisionStore(self.path)

    def _fresh(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return RevisionStore(Path(tmp.name) / "store.db")

    def test_enable_is_persistent_idempotent_and_revision_free(self):
        x = self.store
        early = RevisionStore(self.path)                # 启用前创建的实例
        self.assertIsNone(x.enable_route_integrity())   # 空配置合法
        self.assertIsNone(x.enable_route_integrity())   # 重复启用无副作用
        self.assertIsNone(RevisionStore(self.path).enable_route_integrity())
        self.assertEqual(x.apply({"k": b"v"}), 1)       # 启用未消耗修订号
        with self.assertRaises(InvalidAllocation):      # 既有实例同样遵守
            early.apply({"alloc/route/r": route("ghost")})
        with self.assertRaises(InvalidAllocation):      # 重开后仍启用
            RevisionStore(self.path).apply({"alloc/route/r": route("ghost")})

    def test_enable_rejects_invalid_existing_config(self):
        cases = [
            {"alloc/pool/Bad": b"1"},                       # 非法池名
            {"alloc/pool/p": b"0"},                         # 非法容量
            {"alloc/pool/p": b"01"},                        # 前导零
            {"alloc/route/r": b"not json"},                 # 非法路由值
            {"alloc/route/r": route("ghost")},              # 悬空目标
            {"alloc/pool/p": b"1", "alloc/route/r1": route("p"),
             "alloc/route/r2": route("p")},                 # 池超载
        ]
        for bad in cases:
            with self.subTest(bad=bad):
                s = self._fresh()
                s.apply(bad)                                # 未启用：照常接受
                with self.assertRaises(InvalidAllocation):
                    s.enable_route_integrity()
                with self.assertRaises(RuntimeError):       # 仍未启用
                    s.retire_pools(["p"])
                s.apply({"alloc/route/r": b"still unmanaged"})

    def test_enable_rejects_count_overflow(self):
        s = self._fresh()
        s.apply({"alloc/pool/p%02d" % i: b"1" for i in range(33)})
        with self.assertRaises(InvalidAllocation):
            s.enable_route_integrity()
        s = self._fresh()
        batch = {"alloc/pool/p": b"128"}
        batch.update({"alloc/route/r%03d" % i: route("p") for i in range(129)})
        s.apply(batch)
        with self.assertRaises(InvalidAllocation):
            s.enable_route_integrity()

    def test_pool_value_format(self):
        x = self.store
        x.enable_route_integrity()
        for bad in (b"", b"0", b"00", b"01", b"+1", b"-1", b" 1", b"1 ", b"1\n",
                    b"129", b"999", b"abc", b"1.0", "１２８".encode("utf-8"),
                    b"\x80"):
            with self.subTest(bad=bad):
                with self.assertRaises(InvalidAllocation):
                    x.apply({"alloc/pool/p": bad})
        self.assertEqual(x.apply({"alloc/pool/p": b"1"}), 1)   # 拒绝未占修订号
        self.assertEqual(x.apply({"alloc/pool/p": b"128"}), 2)

    def test_route_value_format(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1"})
        bad_values = [
            b"not json", b"[1, 2]", b'"str"', b"123", b"{}",
            b'{"target":"p"}', b'{"fallbacks":[]}',
            b'{"target":"p","fallbacks":[],"extra":1}',
            b'{"target":"p","target":"p","fallbacks":[]}',      # 字段重复
            b'{"target":"p","fallbacks":[],"fallbacks":[]}',
            b'{"target":1,"fallbacks":[]}',
            b'{"target":"P","fallbacks":[]}',
            b'{"target":"p","fallbacks":{}}',
            b'{"target":"p","fallbacks":[1]}',
            b'{"target":"p","fallbacks":["q","q"]}',            # 重复备用
            b'{"target":"p","fallbacks":["q_"]}',
            route("p", ["f%d" % i for i in range(9)]),          # 超过 8 个
        ]
        for bad in bad_values:
            with self.subTest(bad=bad):
                with self.assertRaises(InvalidAllocation):
                    x.apply({"alloc/route/r": bad})
        # 备用可以指向当前不存在的池，也可以就是当前池
        x.apply({"alloc/route/r": route("p", ["missing", "p"])})
        x.apply({"alloc/route/r": route("p", ["f%d" % i for i in range(8)])})
        self.assertEqual(json.loads(x.read_many(["alloc/route/r"])
                                    ["alloc/route/r"])["fallbacks"][-1], "f7")

    def test_managed_names_and_unmanaged_keys(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1"})
        for key in ("alloc/pool/", "alloc/pool/A", "alloc/pool/a b",
                    "alloc/pool/" + "a" * 33, "alloc/pool/a_b", "alloc/pool/a/b",
                    "alloc/route/-x", "alloc/route/" + "x" * 33):
            with self.subTest(key=key):
                with self.assertRaises(InvalidAllocation):
                    x.apply({key: b"1"})
        # 前缀按字面匹配：这些键不受管，沿用原有字节规则
        x.apply({"alloc/pool": b"anything", "alloc/route": b"\x00\xff",
                 "alloc/poolx/y": b"free", "alloc/other/p": b"free",
                 "ALLOC/POOL/A": b"free", "plain": b""})
        with self.assertRaises(ValueError):                 # 原格式错误不变
            x.apply({"plain": bytearray(b"x")})

    def test_apply_checks_post_commit_config(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"1",
                 "alloc/route/r1": route("p"), "alloc/route/r2": route("q")})
        with self.assertRaises(InvalidAllocation):          # 删除仍被引用的池
            x.apply({"alloc/pool/p": None})
        with self.assertRaises(InvalidAllocation):          # 悬空目标
            x.apply({"alloc/route/r3": route("ghost")})
        with self.assertRaises(InvalidAllocation):          # 超载
            x.apply({"alloc/route/r3": route("p")})
        with self.assertRaises(InvalidAllocation):          # 容量压到占用之下
            x.apply({"alloc/pool/q": b"1", "alloc/route/r3": route("q"),
                     "alloc/pool/p": b"1"})
        # 同批删除路由与池：最终状态合法
        x.apply({"alloc/route/r2": None, "alloc/pool/q": None})
        self.assertEqual(x.read_many(["alloc/route/r2", "alloc/pool/q"]),
                         {"alloc/route/r2": None, "alloc/pool/q": None})
        # 同批迁移 + 删除让位路由：容量在批内释放
        x.apply({"alloc/pool/q": b"1", "alloc/route/r2": route("q")})
        x.apply({"alloc/route/r1": route("q"), "alloc/route/r2": None})
        self.assertEqual(targets(x, ["r1"]), {"alloc/route/r1": "q"})

    def test_apply_count_limits(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p%02d" % i: b"1" for i in range(32)})
        with self.assertRaises(InvalidAllocation):
            x.apply({"alloc/pool/one-more": b"1"})
        y = self._fresh()
        y.enable_route_integrity()
        batch = {"alloc/pool/p": b"128"}
        batch.update({"alloc/route/r%03d" % i: route("p") for i in range(128)})
        y.apply(batch)                                      # 恰好 128 条
        with self.assertRaises(InvalidAllocation):
            y.apply({"alloc/route/one-more": route("p")})

    def test_rejection_leaves_no_trace(self):
        x = self.store
        x.enable_route_integrity()
        x.enable_history_budget(16)
        feed = x.subscribe("alloc/")
        x.apply({"alloc/pool/p": b"1", "alloc/route/r": route("p")})
        before = x.read_many(["alloc/pool/p", "alloc/route/r"])
        with self.assertRaises(InvalidAllocation):
            RevisionStore(self.path).apply({"alloc/route/r": route("ghost"),
                                            "alloc/pool/p": None})
        self.assertEqual(x.read_many(["alloc/pool/p", "alloc/route/r"]), before)
        self.assertEqual(x.poll(feed, 32), [(1, dict(before))])
        self.assertEqual(x.apply({"other": b"v"}), 2)       # 修订号未被占

    def test_error_precedence(self):
        x = self.store
        x.enable_route_integrity()
        with self.assertRaises(ValueError):                 # 原格式错误优先
            x.apply({"alloc/pool/p": "not-bytes"})
        x.enable_history_budget(2)
        with self.assertRaises(ValueError):                 # 批大小错误优先
            x.apply({"alloc/pool/bad key %03d" % i: b"1" for i in range(257)})
        x.apply({"alloc/pool/p": b"1"})
        x.apply({"alloc/pool/q": b"1"})
        with self.assertRaises(HistoryFull):                # 业务合法但额度不足
            x.apply({"alloc/route/r": route("p")})

    def test_retire_argument_validation(self):
        x = self.store
        for bad in ("p", b"p", 1, None, [], (), ["p"] * 9, ["p", "p"],
                    ["p", 1], ["p", None], ["P"], ["p", "q", "p"]):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    x.retire_pools(bad)
        with self.assertRaises(RuntimeError):               # 未启用
            x.retire_pools(["p"])
        x.enable_route_integrity()
        with self.assertRaises(RuntimeError):
            self._fresh().retire_pools(["p"])               # 另一库未启用
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"1"})
        self.assertEqual(x.retire_pools(("p", "q")), 2)     # 元组也可以

    def test_retire_nonexistent_pool(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1"})
        with self.assertRaises(InvalidAllocation):
            x.retire_pools(["p", "missing"])
        self.assertEqual(x.read_many(["alloc/pool/p"]), {"alloc/pool/p": b"1"})
        self.assertEqual(x.apply({"other": b"v"}), 2)       # 拒绝未占修订号

    def test_retire_without_migrations_still_commits(self):
        x = self.store
        x.enable_route_integrity()
        x.enable_history_budget(16)
        feed = x.subscribe("alloc/")
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"2",
                 "alloc/route/r": route("q")})
        self.assertEqual(x.retire_pools(["p"]), 2)
        self.assertEqual(x.read_many(["alloc/pool/p", "alloc/route/r"]),
                         {"alloc/pool/p": None, "alloc/route/r": route("q")})
        self.assertEqual(x.poll(feed, 32)[-1], (2, {"alloc/pool/p": None}))

    def test_retire_set_exits_simultaneously(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"1", "alloc/pool/r": b"1",
                 "alloc/route/x": route("p", ["q", "r"])})
        x.retire_pools(["p", "q"])          # q 同属退役集合，不能作为落点
        self.assertEqual(targets(x, ["x"]), {"alloc/route/x": "r"})

    def test_retire_capacity_net_of_unmigrated_routes(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1", "alloc/pool/s": b"2",
                 "alloc/route/x": route("p", ["s"]),
                 "alloc/route/y": route("s")})
        x.retire_pools(["p"])               # s 余量 2-1=1，x 恰好落位
        self.assertEqual(targets(x, ["x", "y"]),
                         {"alloc/route/x": "s", "alloc/route/y": "s"})
        y = self._fresh()
        y.enable_route_integrity()
        y.apply({"alloc/pool/p": b"1", "alloc/pool/s": b"1",
                 "alloc/route/x": route("p", ["s"]),
                 "alloc/route/y": route("s")})
        with self.assertRaises(NoRetirementPlan):           # s 余量 0
            y.retire_pools(["p"])

    def test_retire_no_plan_cases(self):
        x = self.store
        x.enable_route_integrity()
        x.enable_history_budget(32)
        feed = x.subscribe("")
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"2",
                 "alloc/route/stuck": route("p"),               # 无备用
                 "alloc/route/only-retired": route("q", ["p"]),  # 备用同退役
                 "alloc/route/ghost-only": route("q", ["gone"])})# 备用不存在
        with self.assertRaises(NoRetirementPlan):
            x.retire_pools(["p"])
        with self.assertRaises(NoRetirementPlan):
            x.retire_pools(["q", "p"])                      # only-retired 也无处可去
        self.assertEqual([rev for rev, _ in x.poll(feed, 32)], [1])  # 拒绝无事件
        self.assertEqual(x.apply({"other": b"v"}), 2)       # 拒绝未占修订号

    def test_retire_preserves_json_semantics(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"1", "alloc/pool/r": b"1",
                 "alloc/route/x": b'{\n  "fallbacks" : ["q", "r"],\n'
                                  b'  "target" : "p"\n}'})
        x.retire_pools(["p"])
        doc = json.loads(x.read_many(["alloc/route/x"])["alloc/route/x"])
        self.assertEqual(doc, {"target": "q", "fallbacks": ["q", "r"]})

    def test_concurrent_retire_and_apply_serialize(self):
        x = self.store
        x.enable_route_integrity()
        x.apply({"alloc/pool/p": b"1", "alloc/pool/q": b"1", "alloc/pool/r": b"1",
                 "alloc/route/x": route("p", ["q", "r"])})
        barrier = threading.Barrier(2)
        outcome = {}

        def retirer():
            store = RevisionStore(self.path)
            barrier.wait()
            try:
                outcome["retire"] = ("ok", store.retire_pools(["p"]))
            except (InvalidAllocation, NoRetirementPlan, HistoryFull) as exc:
                outcome["retire"] = (type(exc).__name__, None)

        def writer():
            store = RevisionStore(self.path)
            barrier.wait()
            try:
                outcome["apply"] = ("ok", store.apply(
                    {"alloc/route/y": route("q")}))
            except (InvalidAllocation, NoRetirementPlan, HistoryFull) as exc:
                outcome["apply"] = (type(exc).__name__, None)

        threads = [threading.Thread(target=retirer),
                   threading.Thread(target=writer)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        show("并发结果", outcome)
        final = targets(RevisionStore(self.path), ["x", "y"])
        show("最终目标", final)
        # 串行序一：先退役（x→q），后写入 y→q 超载被拒
        retire_first = (outcome["retire"][0] == "ok"
                        and outcome["apply"] == ("InvalidAllocation", None)
                        and final == {"alloc/route/x": "q", "alloc/route/y": None})
        # 串行序二：先写入 y→q，后退役时 q 满，x→r
        apply_first = (outcome["retire"][0] == "ok"
                       and outcome["apply"][0] == "ok"
                       and final == {"alloc/route/x": "r", "alloc/route/y": "q"})
        self.assertTrue(retire_first or apply_first)
