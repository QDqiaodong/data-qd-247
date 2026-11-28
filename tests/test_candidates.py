"""Acceptance scenarios and unit tests for the build/preview/activate protocol."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import (HistoryFull, RevisionStore, StaleCandidate,
                            UnknownCandidate, UnknownView)


def show(label, value):
    print(f"  {label}: {value}")


def compile_routes(build):
    """Compile a payload purely from what this build object returns."""
    default = build.read_many(["cfg/default"])["cfg/default"]
    routes = build.scan_prefix("cfg/route%/")
    canary = build.scan_prefix("cfg/route%/canary/")
    doc = {
        "default": None if default is None else default.decode("utf-8"),
        "routes": {k: v.decode("utf-8") for k, v in sorted(routes.items())},
        "canary": {k: v.decode("utf-8") for k, v in sorted(canary.items())},
    }
    return json.dumps(doc, sort_keys=True).encode("utf-8")


def compile_pair(build):
    """Compile a payload from two point observations."""
    seen = build.read_many(["cfg/route%/a", "cfg/route%/b"])
    return json.dumps({k: v.decode("utf-8") for k, v in sorted(seen.items())},
                      sort_keys=True).encode("utf-8")


class RouteCandidateAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"

    def _seed(self, store):
        store.apply({
            "cfg/route%/main": b"main-v1",
            "cfg/routeX/main": b"other-route",
            "unrelated": b"u0",
        })

    def test_scenario_1_build_from_pinned_view_then_deploy(self):
        s = RevisionStore(self.path)
        self._seed(s)
        view = s.open_view()
        build = s.start_build(view)
        default_seen = build.read_many(["cfg/default"])
        show("默认规则（视图内）", default_seen)
        self.assertEqual(default_seen, {"cfg/default": None})

        other = RevisionStore(self.path)              # 另一实例写入
        other.apply({"cfg/route%/canary/new": b"canary-1"})

        routes = build.scan_prefix("cfg/route%/")
        canary = build.scan_prefix("cfg/route%/canary/")
        show("路由（视图内）", routes)
        show("canary（视图内）", canary)
        # 固定视图：看不到后加的 canary；cfg/routeX/main 不属于字面前缀
        self.assertEqual(routes, {"cfg/route%/main": b"main-v1"})
        self.assertEqual(canary, {})

        # 修改读回的字典不能篡改已完成的观察
        routes["cfg/route%/main"] = b"tampered"
        routes["cfg/route%/hacked"] = b"evil"
        canary["cfg/route%/canary/ghost"] = b"evil"

        payload_a = compile_routes(build)             # 由构建读取结果生成产物
        show("产物A", payload_a)
        self.assertEqual(json.loads(payload_a), {
            "default": None,
            "routes": {"cfg/route%/main": "main-v1"},
            "canary": {},
        })
        candidate_a = build.save(payload_a)
        show("候选A", candidate_a)
        s.close_view(view)                            # 保存后可立即释放视图

        reopened = RevisionStore(self.path)           # 重开进程
        self.assertEqual(reopened.preview_candidate(candidate_a), payload_a)
        with self.assertRaises(StaleCandidate):       # canary/new 仍在，不能投用
            reopened.activate_candidate(candidate_a)
        show("投用A（配置不符）", "StaleCandidate")
        self.assertEqual(reopened.read_active(), ("not_active", None, None))

        # 删除新增键；同值重写主路由、改动无关键都不影响资格
        reopened.apply({"cfg/route%/canary/new": None})
        reopened.apply({"cfg/route%/main": b"main-v1"})
        reopened.apply({"unrelated": b"u1"})
        self.assertIsNone(reopened.activate_candidate(candidate_a))
        show("运行读（A投用）", reopened.read_active())
        self.assertEqual(reopened.read_active(), ("valid", candidate_a, payload_a))

    def test_scenario_2_stale_active_and_explicit_redeploy(self):
        s = RevisionStore(self.path)
        self._seed(s)
        view = s.open_view()
        build = s.start_build(view)
        payload_a = compile_routes(build)
        candidate_a = build.save(payload_a)
        s.close_view(view)
        s.activate_candidate(candidate_a)
        self.assertEqual(s.read_active(), ("valid", candidate_a, payload_a))

        # 新增 canary 键（空字节也是值）→ A 失效且没有 payload
        s.apply({"cfg/route%/canary/new": b""})
        show("运行读（A失效）", s.read_active())
        self.assertEqual(s.read_active(), ("stale", candidate_a, None))

        # 基于新视图构建并预览 B；运行读仍指向失效的 A，不自行改用 B
        view2 = s.open_view()
        build_b = s.start_build(view2)
        payload_b = compile_routes(build_b)
        candidate_b = build_b.save(payload_b)
        s.close_view(view2)
        show("预览B", s.preview_candidate(candidate_b))
        self.assertEqual(s.read_active(), ("stale", candidate_a, None))
        self.assertEqual(s.preview_candidate(candidate_a), payload_a)

        # 删除 canary → 投用 B 被拒；A 自动恢复可用
        s.apply({"cfg/route%/canary/new": None})
        with self.assertRaises(StaleCandidate):
            s.activate_candidate(candidate_b)
        show("投用B（配置不符）", "StaleCandidate")
        show("运行读（A恢复）", s.read_active())
        self.assertEqual(s.read_active(), ("valid", candidate_a, payload_a))

        # 放回同一个 canary 键并明确投用 B，运行方才得到 B
        s.apply({"cfg/route%/canary/new": b""})
        self.assertIsNone(s.activate_candidate(candidate_b))
        show("运行读（B投用）", s.read_active())
        self.assertEqual(s.read_active(), ("valid", candidate_b, payload_b))

        # 单独新增默认规则 → B 失效；删除默认规则 → B 恢复可用
        s.apply({"cfg/default": b"deny-all"})
        self.assertEqual(s.read_active(), ("stale", candidate_b, None))
        s.apply({"cfg/default": None})
        self.assertEqual(s.read_active(), ("valid", candidate_b, payload_b))

        # 重开库：选择保留，A 的预览不变
        reopened = RevisionStore(self.path)
        show("重开后运行读", reopened.read_active()[:2])
        self.assertEqual(reopened.read_active(), ("valid", candidate_b, payload_b))
        self.assertEqual(reopened.preview_candidate(candidate_a), payload_a)

    def test_scenario_3_atomic_pair_change_and_failed_builds(self):
        s = RevisionStore(self.path)
        s.apply({"cfg/route%/a": b"A0", "cfg/route%/b": b"B0"})
        view = s.open_view()
        build = s.start_build(view)
        payload = compile_pair(build)
        cid = build.save(payload)
        s.close_view(view)
        s.activate_candidate(cid)
        self.assertEqual(s.read_active(), ("valid", cid, payload))

        # 一次旧 apply() 整批改变两个已观察值 → 整体失效
        s.apply({"cfg/route%/a": b"A1", "cfg/route%/b": b"B1"})
        self.assertEqual(s.read_active(), ("stale", cid, None))

        # 两种各有一个键相等、但整体不相等的配置都不能投用或读出 payload：
        # 资格判断不会拼出一个当前未提交的相等组合
        s.apply({"cfg/route%/a": b"A0"})              # (A0, B1)：a 相等，b 不等
        with self.assertRaises(StaleCandidate):
            s.activate_candidate(cid)
        show("部分相等 (A0,B1)", s.read_active())
        self.assertEqual(s.read_active(), ("stale", cid, None))
        s.apply({"cfg/route%/a": b"A1", "cfg/route%/b": b"B0"})   # (A1, B0)
        with self.assertRaises(StaleCandidate):
            s.activate_candidate(cid)
        show("部分相等 (A1,B0)", s.read_active())
        self.assertEqual(s.read_active(), ("stale", cid, None))

        # 整批恢复两个已观察值 → 重新有效
        s.apply({"cfg/route%/a": b"A0", "cfg/route%/b": b"B0"})
        self.assertIsNone(s.activate_candidate(cid))
        self.assertEqual(s.read_active(), ("valid", cid, payload))

        # 保存前失去 view：读与保存都抛 UnknownView，不发布候选
        view2 = s.open_view()
        doomed = s.start_build(view2)
        doomed.read_many(["cfg/route%/a"])
        s.close_view(view2)
        with self.assertRaises(UnknownView):
            doomed.read_many(["cfg/route%/a"])
        with self.assertRaises(UnknownView):
            doomed.scan_prefix("cfg/route%/")
        with self.assertRaises(UnknownView):
            doomed.save(b"payload")
        show("失去 view 后保存", "UnknownView")
        with self.assertRaises(UnknownCandidate):
            s.preview_candidate(cid + 1)              # 没有留下半个候选

        # 一次构建读取超限：失败不登记半次观察，构建可继续并成功保存
        view3 = s.open_view()
        build = s.start_build(view3)
        build.read_many(["k%02d" % i for i in range(32)])   # 32 个不同点键，到上限
        with self.assertRaises(ValueError):
            build.read_many(["k32"])                        # 第 33 个不同键
        with self.assertRaises(ValueError):
            build.scan_prefix("k")                          # 前缀也算一次观察
        show("超限读取", "ValueError")
        new_id = build.save(b"limited")
        self.assertEqual(new_id, cid + 1)                   # 失败构建未占用候选 ID
        s.close_view(view3)
        # k32 不在观察里：改掉它不影响投用资格
        s.apply({"k32": b"changed"})
        self.assertIsNone(s.activate_candidate(new_id))
        self.assertEqual(s.read_active(), ("valid", new_id, b"limited"))


class CandidateProtocolTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "store.db"
        self.store = RevisionStore(self.path)

    def _build(self, store, view, reads=(), scans=()):
        build = store.start_build(view)
        for keys in reads:
            build.read_many(keys)
        for prefix in scans:
            build.scan_prefix(prefix)
        return build

    def test_start_build_requires_a_live_view(self):
        x = self.store
        with self.assertRaises(UnknownView):
            x.start_build(999)
        view = x.open_view()
        x.close_view(view)
        with self.assertRaises(UnknownView):
            x.start_build(view)

    def test_save_requires_at_least_one_read(self):
        x = self.store
        view = x.open_view()
        build = x.start_build(view)
        with self.assertRaises(ValueError):
            build.save(b"p")
        build.read_many(["a"])
        self.assertIsInstance(build.save(b"p"), int)

    def test_successful_save_ends_the_build(self):
        x = self.store
        view = x.open_view()
        build = x.start_build(view)
        build.read_many(["a"])
        build.save(b"p")
        with self.assertRaises(ValueError):
            build.read_many(["a"])
        with self.assertRaises(ValueError):
            build.scan_prefix("")
        with self.assertRaises(ValueError):
            build.save(b"q")

    def test_read_arguments_are_validated(self):
        x = self.store
        view = x.open_view()
        build = x.start_build(view)
        for bad in ([], set(), {}, None, "key", b"key", 1, [""], ["ok", ""],
                    [b"x"], [None], [1]):
            with self.assertRaises(ValueError):
                build.read_many(bad)
        for bad in (1, None, b"x", "p" * 257):
            with self.assertRaises(ValueError):
                build.scan_prefix(bad)
        # 合法边界：256 字符前缀、单键集合
        self.assertEqual(build.scan_prefix("p" * 256), {})
        self.assertEqual(build.read_many(["a"]), {"a": None})

    def test_payload_format_and_size(self):
        x = self.store
        view = x.open_view()
        for bad in ("p", bytearray(b"p"), None, 1, b"x" * ((1 << 20) + 1)):
            build = self._build(x, view, reads=(["a"],))
            with self.assertRaises(ValueError):
                build.save(bad)
        build = self._build(x, view, reads=(["a"],))
        cid = build.save(b"x" * (1 << 20))           # 恰好 1 MiB 可以
        self.assertEqual(x.preview_candidate(cid), b"x" * (1 << 20))
        build = self._build(x, view, reads=(["a"],))
        self.assertIsInstance(build.save(b""), int)   # 空字节产物也是产物

    def test_unknown_candidate_and_credential_types(self):
        x = self.store
        for fn in (x.preview_candidate, x.discard_candidate, x.activate_candidate):
            with self.assertRaises(UnknownCandidate):
                fn(999)
            for bad in (True, "1", 1.5, None, b"1"):
                with self.assertRaises(ValueError):
                    fn(bad)

    def test_discard_rules_and_id_reuse(self):
        x = self.store
        view = x.open_view()
        keep = self._build(x, view, reads=(["a"],)).save(b"keep")
        gone = self._build(x, view, reads=(["a"],)).save(b"gone")
        x.close_view(view)
        x.activate_candidate(keep)
        with self.assertRaises(ValueError):           # 激活项不能删
            x.discard_candidate(keep)
        x.apply({"a": b"changed"})                    # 即使暂不可用也不能删
        self.assertEqual(x.read_active()[0], "stale")
        with self.assertRaises(ValueError):
            x.discard_candidate(keep)
        self.assertIsNone(x.discard_candidate(gone))
        with self.assertRaises(UnknownCandidate):
            x.preview_candidate(gone)
        view = x.open_view()                          # 新候选不复用旧 ID
        new = self._build(x, view, reads=(["a"],)).save(b"new")
        x.close_view(view)
        self.assertGreater(new, gone)

    def test_candidate_cap_is_64(self):
        x = self.store
        view = x.open_view()
        ids = [self._build(x, view, reads=(["a"],)).save(b"p%d" % i)
               for i in range(64)]
        self.assertEqual(len(set(ids)), 64)
        build = self._build(x, view, reads=(["a"],))
        with self.assertRaises(ValueError):           # 满了，不能覆盖旧候选
            build.save(b"overflow")
        self.assertEqual(x.preview_candidate(ids[0]), b"p0")
        x.discard_candidate(ids[0])                   # 删除后腾出位置
        new_id = self._build(x, view, reads=(["a"],)).save(b"p64")
        self.assertGreater(new_id, ids[-1])
        x.close_view(view)

    def test_observation_count_cap(self):
        x = self.store
        view = x.open_view()
        build = x.start_build(view)
        build.read_many(["k%02d" % i for i in range(16)])     # 16 点键
        for i in range(16):
            build.scan_prefix("p%d" % i)                      # 16 前缀，合计 32
        with self.assertRaises(ValueError):
            build.read_many(["one-more"])
        with self.assertRaises(ValueError):
            build.scan_prefix("one-more")
        # 重读已观察的键或前缀不算新观察
        build.read_many(["k00"])
        build.scan_prefix("p0")
        self.assertIsInstance(build.save(b"p"), int)
        x.close_view(view)

    def test_scan_result_cap_and_failed_scan_records_nothing(self):
        x = self.store
        x.apply({"k%03d" % i: b"v" for i in range(257)})      # 未启用额度，批可超 256
        view = x.open_view()
        build = x.start_build(view)
        with self.assertRaises(ValueError):
            build.scan_prefix("")                             # 257 > 256
        self.assertEqual(len(build.scan_prefix("k00")), 10)   # k000..k009
        cid = build.save(b"p")
        x.close_view(view)
        x.activate_candidate(cid)
        # 失败的全库扫描没有登记：新增不在 "k00" 下的键不影响有效性
        x.apply({"zzz": b"1"})
        self.assertEqual(x.read_active(), ("valid", cid, b"p"))

    def test_observation_byte_budget(self):
        x = self.store
        x.apply({"big/k%02d" % i: b"x" * 40000 for i in range(14)})   # ~560 KiB
        x.apply({"huge/k%02d" % i: b"y" * 40000 for i in range(14)})  # ~560 KiB
        view = x.open_view()
        build = x.start_build(view)
        build.scan_prefix("big/")
        with self.assertRaises(ValueError):           # 合计超过 1 MiB
            build.scan_prefix("huge/")
        cid = build.save(b"p")                        # 失败不登记，仍可保存
        x.close_view(view)
        x.activate_candidate(cid)
        x.apply({"huge/k00": b"changed"})             # huge/ 未被观察
        self.assertEqual(x.read_active(), ("valid", cid, b"p"))

    def test_empty_prefix_and_tombstones(self):
        x = self.store
        x.apply({"a": b"1", "b": b"2"})
        x.apply({"b": None})
        view = x.open_view()
        build = x.start_build(view)
        self.assertEqual(build.scan_prefix(""), {"a": b"1"})   # 不含墓碑
        self.assertEqual(build.read_many(["b"]), {"b": None})  # 墓碑读作 None
        build.save(b"p")
        x.close_view(view)

    def test_missing_and_tombstone_compare_equal(self):
        x = self.store
        view = x.open_view()
        cid = self._build(x, view, reads=(["cfg/absent"],)).save(b"p")
        x.close_view(view)
        x.activate_candidate(cid)
        x.apply({"cfg/absent": b"x"})
        self.assertEqual(x.read_active(), ("stale", cid, None))
        x.apply({"cfg/absent": None})                 # 回到墓碑 ≡ 缺失
        self.assertEqual(x.read_active(), ("valid", cid, b"p"))

    def test_prefix_membership_and_value_changes(self):
        x = self.store
        x.apply({"p/a": b"1", "p/b": b"2"})
        view = x.open_view()
        cid = self._build(x, view, scans=("p/",)).save(b"p")
        x.close_view(view)
        x.activate_candidate(cid)
        x.apply({"p/c": b"3"})                        # 集合变大
        self.assertEqual(x.read_active()[0], "stale")
        x.apply({"p/c": None})
        self.assertEqual(x.read_active(), ("valid", cid, b"p"))
        x.apply({"p/a": None})                        # 集合变小
        self.assertEqual(x.read_active()[0], "stale")
        x.apply({"p/a": b"1"})
        self.assertEqual(x.read_active(), ("valid", cid, b"p"))
        x.apply({"p/a": b"9"})                        # 值不同
        self.assertEqual(x.read_active()[0], "stale")

    def test_oversized_prefix_at_check_time_is_stale_not_an_error(self):
        x = self.store
        x.apply({"p/only": b"1"})
        view = x.open_view()
        cid = self._build(x, view, scans=("p/",)).save(b"p")
        x.close_view(view)
        x.activate_candidate(cid)
        x.apply({"p/k%03d" % i: b"v" for i in range(300)})   # 超过构建读取上限
        self.assertEqual(x.read_active(), ("stale", cid, None))
        with self.assertRaises(StaleCandidate):
            x.activate_candidate(cid)

    def test_reactivating_the_selected_candidate_rechecks(self):
        x = self.store
        view = x.open_view()
        cid = self._build(x, view, reads=(["a"],)).save(b"p")
        x.close_view(view)
        x.activate_candidate(cid)
        x.apply({"a": b"1"})
        with self.assertRaises(StaleCandidate):       # 已选中也要重新判断
            x.activate_candidate(cid)
        self.assertEqual(x.read_active(), ("stale", cid, None))
        x.apply({"a": None})
        self.assertIsNone(x.activate_candidate(cid))  # 恢复后可再次确认

    def test_candidates_do_not_pin_history_or_block_writes(self):
        x = self.store
        x.apply({"a": b"1"})
        view = x.open_view()
        cid = self._build(x, view, reads=(["a"],)).save(b"p")
        x.apply({"a": b"2"})
        x.close_view(view)
        self.assertEqual(x.compact(), 1)              # 候选不是活动视图
        self.assertEqual(x.preview_candidate(cid), b"p")
        with self.assertRaises(StaleCandidate):       # 比较当前配置即可
            x.activate_candidate(cid)
        x.apply({"a": b"1"})
        self.assertIsNone(x.activate_candidate(cid))

    def test_failed_write_keeps_selection_and_validity(self):
        x = self.store
        x.apply({"cfg/a": b"1"})
        x.enable_history_budget(2)
        view = x.open_view()
        cid = self._build(x, view, reads=(["cfg/a"],)).save(b"payload")
        x.close_view(view)
        x.activate_candidate(cid)
        x.apply({"cfg/a": b"2"})                      # 使候选失效的写照常成功
        self.assertEqual(x.read_active(), ("stale", cid, None))
        x.apply({"cfg/b": b"1"})
        with self.assertRaises(HistoryFull):          # 额度满：整批不生效
            x.apply({"cfg/c": b"1"})
        self.assertEqual(x.read_active(), ("stale", cid, None))
        self.assertEqual(x.read_many(["cfg/c"]), {"cfg/c": None})
        x.apply({"cfg/a": b"1"})                      # 依赖恢复 → 自动重新可读
        self.assertEqual(x.read_active(), ("valid", cid, b"payload"))

    def test_restart_keeps_candidates_and_selection(self):
        x = self.store
        view = x.open_view()
        cid = self._build(x, view, reads=(["a"],)).save(b"p")
        x.close_view(view)
        x.activate_candidate(cid)
        reopened = RevisionStore(self.path)
        self.assertEqual(reopened.read_active(), ("valid", cid, b"p"))
        self.assertEqual(reopened.preview_candidate(cid), b"p")
