#!/usr/bin/env python3
"""Wait for retention obligations to clear, then retry a rejected batch."""
from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import HistoryFull, RevisionStore

with TemporaryDirectory() as tmp:
    store = RevisionStore(Path(tmp) / "store.db")
    store.apply({"a": b"A0", "b": b"B0"})       # revision 1
    store.enable_history_budget(4)              # a@1 + b@1 = 2 slots used
    feed = store.subscribe("")                  # starts after revision 1
    store.apply({"a": b"A1", "b": b"B1"})       # revision 2
    store.apply({"a": b"A2", "b": b"B2"})       # revision 3
    batch = {"c": b"C4"}

    while True:
        try:
            print("写入成功，修订", store.apply(batch))
            break
        except HistoryFull:
            print("HistoryFull：这次写入没有生效，等待保留义务解除")
            pending = store.poll(feed, 1)       # 索引进程在这里消费
            if pending:
                revision, changes = pending[0]
                store.ack_feed(feed, revision)  # 确认后旧事件不再占用额度
                print(f"索引已确认修订 {revision}: {changes}，用同一批次重试")

    print("当前读", store.read_many(["a", "b", "c"]))
