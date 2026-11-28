#!/usr/bin/env python3
"""Compile a route candidate from a pinned view, preview it, deploy it."""
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import RevisionStore, StaleCandidate


def compile_routes(build):
    """产物完全由构建对象读到的内容生成。"""
    default = build.read_many(["cfg/default"])["cfg/default"]
    routes = build.scan_prefix("cfg/route%/")
    lines = [f"default={default!r}"]
    lines += [f"{key}={value!r}" for key, value in sorted(routes.items())]
    return "\n".join(lines).encode("utf-8")


def build_candidate(store):
    view = store.open_view()
    build = store.start_build(view)          # 借用活动视图
    payload = compile_routes(build)
    candidate = build.save(payload)          # 保存后构建结束
    store.close_view(view)                   # 保存后即可释放视图
    return candidate


with TemporaryDirectory() as tmp:
    store = RevisionStore(Path(tmp) / "store.db")
    store.apply({"cfg/route%/main": b"v1"})

    candidate = build_candidate(store)
    print("运行读（未投用）:", store.read_active())
    store.activate_candidate(candidate)      # 配置未偏离，资格判断通过
    print("运行读（已投用）:", store.read_active())

    store.apply({"cfg/route%/canary/new": b""})   # 配置偏离 → 产物失效
    print("运行读（配置已变）:", store.read_active())

    # 失效不自动换候选：从新的固定视图重新构建、试跑预览、显式投用
    newer = build_candidate(store)
    print("新候选预览:", store.preview_candidate(newer))
    store.activate_candidate(newer)
    print("运行读（重新投用）:", store.read_active())

    try:
        store.activate_candidate(candidate)  # 旧候选已不匹配当前配置
    except StaleCandidate:
        print("旧候选投用被拒：StaleCandidate，正式选择不变")
