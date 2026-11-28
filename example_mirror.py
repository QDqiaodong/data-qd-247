#!/usr/bin/env python3
"""Register a managed route mirror, continue across restarts, read backpressure.

源库与镜像是两个独立的 SQLite 文件：镜像进程只打开自己的文件。登记确定一个
起点修订 S；首次交付是 S 的完整受管配置，之后按源修订逐个交付受管提交。
目标落盘、源端确认分两步，所以任何时刻停机都不会出现半个交付；镜像积压时，
源端为它保留的受管历史会占额度，普通写入因此可能收到 HistoryFull。
"""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import HistoryFull, RevisionStore, RouteMirror


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


with TemporaryDirectory() as tmp:
    source_path = Path(tmp) / "source.db"
    mirror_path = Path(tmp) / "mirror.db"

    source = RevisionStore(source_path)
    source.enable_route_integrity()
    source.enable_history_budget(6)
    mirror = RouteMirror(mirror_path)

    # 修订 1：初始受管配置（外加一个不受管键，镜像不会收）
    source.apply({
        "alloc/pool/a": b"1",
        "alloc/pool/b": b"1",
        "alloc/route/r": route("a", ["b"]),
        "alloc/meta": b"not managed",
    })

    # 1) 登记确定的起点：返回 S，登记本身不产生配置修订
    start = source.prepare_route_mirror(mirror)
    print("登记起点 S =", start)
    print("首次交付前镜像 read() =", mirror.read())

    # 2) 首次交付：S 的完整受管配置
    print("首次交付：", source.sync_route_mirror(mirror))
    print("镜像读到：", mirror.read())

    # 3) 源库继续前进；镜像可以隔几个提交才启动
    source.retire_pools(["a"])                       # 修订 2：a 退役，r 迁到 b
    source.apply({"alloc/pool/c": b"1"})             # 修订 3：新增池 c

    # 模拟镜像进程停机后重开：两个文件都独立重开，进度不丢
    del source, mirror
    source = RevisionStore(source_path)
    mirror = RouteMirror(mirror_path)
    print("重开后再次登记仍返回 S =", source.prepare_route_mirror(mirror))

    # 4) 逐个追上源库的受管提交，追平后返回 None
    while True:
        unit = source.sync_route_mirror(mirror)
        if unit is None:
            print("已追平，下一次空轮询：", source.sync_route_mirror(mirror))
            break
        print("交付：", unit, "-> 镜像水位", mirror.read()[0])
    print("最终镜像：", mirror.read())

    # 5) 镜像积压如何让源写入收到 HistoryFull：先制造一个未确认交付
    source.apply({"alloc/pool/a": None,
                  "alloc/pool/b": b"2"})             # 修订 4，受管写入
    # 故意不推进镜像，连续制造受管历史，把小额度占满
    revision = 4
    while True:
        revision += 1
        try:
            source.apply({"alloc/pool/b": str(revision).encode("ascii")})
        except HistoryFull:
            print("修订", revision, "被拒绝：HistoryFull（镜像积压占着历史额度）")
            break

    # 镜像把积压的受管提交逐个交付并确认后，额度释放，写入恢复
    while source.sync_route_mirror(mirror) is not None:
        pass
    print("镜像追平后重试成功，修订 =",
          source.apply({"alloc/pool/b": b"9"}))
