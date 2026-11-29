#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""跨片发布的最小可运行示例：暂时失联与“已提交但未收到结果”的恢复。

场景：网关有 east、west 两个独立 SQLite 分片，共用一个 shared 池额度。
一次跨片发布在两个检查点（prepared / committed）之间可能遭遇进程中断，
某个分片的文件也可能暂时不可达。本示例演示：

1. 正常的跨片发布与幂等重放；
2. 一个分片暂时失联时，健康分片继续受理相容的本地写入；
3. 进程在决定生效后、返回成功前被杀，重放同一请求直接取回原修订，
   不产生新修订或订阅事件。
"""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import (BatchBusy, PendingConflict, RevisionStore,
                            SharedCapacity, ShardPair, ShardUnavailable)


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


with TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    east_path, west_path = tmp / "east.db", tmp / "west.db"
    control_path = tmp / "control.db"

    # 两个既有分片：均已启用受管路由与历史额度。
    east = RevisionStore(east_path)
    east.enable_route_integrity()
    east.apply({
        "alloc/pool/shared": b"4",
        "alloc/pool/spare": b"4",
        "alloc/route/extra": route("spare"),
        "group/key": b"old",
    })
    east.enable_history_budget(16)

    west = RevisionStore(west_path)
    west.enable_route_integrity()
    west.apply({
        "alloc/pool/shared": b"4",
        "alloc/route/remote": route("shared"),
        "group/key": b"old",
    })
    west.enable_history_budget(16)

    # 首次登记：控制文件是新文件，两片共用 shared 额度为 2。
    pair = ShardPair(control_path, east_path, west_path, shared_limit=2)
    east_handle, west_handle = pair.shard("east"), pair.shard("west")
    feed = east_handle.subscribe("group/")

    east_changes = {"alloc/route/new": route("shared"), "group/key": b"new"}
    west_changes = {"group/key": b"new"}

    # ---- 正常发布：返回两片各自的修订号 ----
    print("首次发布:", pair.apply_cross("rollout", east_changes, west_changes))
    print("当前读:", pair.read_pair(["group/key"], ["group/key"]))

    # ---- 幂等重放：相同 ID、相同内容，取回原结果，无新事件 ----
    print("重复请求:", pair.apply_cross("rollout", east_changes, west_changes))
    print("订阅仍只有一次事件:", east_handle.poll(feed, 32))

    # ---- 再来一个批次，准备好但不决定，演示失联期的本地受理 ----
    def stop_at_prepared(phase):
        if phase == "prepared":
            raise RuntimeError("模拟进程在 prepared 检查点退出")

    try:
        pair.apply_cross("rollout-2",
                         {"group/key": b"next"}, {"group/key": b"next"},
                         checkpoint=stop_at_prepared)
    except RuntimeError as exc:
        print("检查点中断:", exc)

    # 不相干的本地写入与待发布批次相容，健康分片照常受理。
    print("相容本地写入修订:", east_handle.apply({"local/flag": b"on"}))
    try:
        east_handle.apply({"group/key": b"blocked"})
    except PendingConflict as exc:
        print("触碰待发布键被拒，原因:", exc.reason)

    # 另一个新批次 ID 会被告知当前占用者。
    try:
        pair.apply_cross("rollout-3", {"a": b"1"}, {"b": b"2"})
    except BatchBusy as exc:
        print("尚未决定的批次:", exc.batch_id)

    # ---- 模拟 west 分片暂时不可达：路径不变，只把文件挪走 ----
    # 重开规则要求原控制文件、原两个路径；失联是“文件暂时不在原路径”，
    # 恢复时由调用方把原文件放回原路径，库不会自动创建缺失文件。
    hidden_west = tmp / "west.db.hidden"
    os.rename(west_path, hidden_west)
    pair = ShardPair(control_path, east_path, west_path, shared_limit=2)

    print("失联期 east 仍可读:", pair.shard("east").read_many(["group/key"]))
    try:
        pair.read_pair(["group/key"], ["group/key"])
    except ShardUnavailable as exc:
        print("跨片读在", exc.shard, "失联时整体失败，不返回半份结果")

    # 已提交的旧批次即使一片失联也能取回原修订。
    print("失联期重放已提交批次:",
          pair.apply_cross("rollout", east_changes, west_changes))

    # 调用方把原文件放回原路径即恢复，未决定的批次可继续。
    os.rename(hidden_west, west_path)
    pair = ShardPair(control_path, east_path, west_path, shared_limit=2)
    print("恢复后继续未决定批次:",
          pair.apply_cross("rollout-2",
                           {"group/key": b"next"}, {"group/key": b"next"}))
    print("最终跨片读:", pair.read_pair(["group/key"], ["group/key"]))

    # ---- 共用额度是两片合计：发布后 new 与 remote 各占一位，已满 ----
    try:
        pair.shard("east").apply({"alloc/route/extra": route("shared")})
    except SharedCapacity as exc:
        print("共用额度超限，limit =", exc.limit)
