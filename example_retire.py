#!/usr/bin/env python3
"""Retire pools atomically; tell 'no feasible plan' apart from 'history full'."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import HistoryFull, NoRetirementPlan, RevisionStore


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


def current_targets(store, names):
    keys = ["alloc/route/" + name for name in names]
    return {key: json.loads(value)["target"]
            for key, value in store.read_many(keys).items()}


with TemporaryDirectory() as tmp:
    store = RevisionStore(Path(tmp) / "store.db")
    store.enable_route_integrity()
    store.apply({
        "alloc/pool/a": b"1", "alloc/pool/e": b"1", "alloc/pool/b": b"1",
        "alloc/pool/c": b"1", "alloc/pool/d": b"1",
        "alloc/route/r1": route("a", ["e", "b", "c", "d"]),
        "alloc/route/r2": route("e", ["b"]),
        "alloc/route/r3": route("b"),           # 未迁移路由，占着 b 唯一的位置
    })
    store.enable_history_budget(12)
    view = store.open_view()                    # 固定视图钉住旧版本

    try:
        store.retire_pools(["a", "e"])
    except NoRetirementPlan as exc:
        print("无解（NoRetirementPlan）：", exc)
        print("  → 备用列表与余量容不下所有待迁移路由；")
        print("    调整容量、备用列表或退役集合后再重试")

    store.apply({"alloc/pool/b": b"2"})         # 扩容后有解……

    try:
        store.retire_pools(["a", "e"])
    except HistoryFull as exc:
        print("额度不足（HistoryFull）：", exc)
        print("  → 安排存在，但保留义务（固定视图、未确认订阅）占着历史额度；")
        print("    解除保留义务后用同一调用重试")

    store.close_view(view)                      # 解除保留义务
    rev = store.retire_pools(["a", "e"])        # 同一调用重试
    print("退役提交为修订", rev, "→", current_targets(store, ["r1", "r2", "r3"]))
