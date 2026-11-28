# Pinned Revision Store

后台读者需要一个跨多次读取保持稳定、且不会挡住逻辑提交的视图。写入方调用 `RevisionStore.apply(mapping)`，整批 key 共用一个提交版本，`None` 表示删除。当前读可看到后来提交；后台读者通过 `open_view()` 取得存于 SQLite 的凭据，用 `read_many(keys, view=...)` 多次读到同一版本。所有改变存于一个库，重开后凭据仍有效。

维护者调用 `compact()` 时，最老的活动视图决定回收界线。每个键保留在界线处可见的记录及更新记录；释放视图后再 compact 才能回收不再需要的版本。不存在或已释放的视图抛出 `UnknownView`，不能默默退回最新值。回收统计是删除的逻辑版本行数，不等于 SQLite 文件缩小。

启用历史额度后，同一库还支持按前缀订阅变更，并把磁盘上的逻辑版本限制在明确的上限内。额度只数不同的 `(key, revision)` 版本，不计 SQLite 文件大小，也不数元数据。

## 历史额度

`enable_history_budget(limit)` 对新库或已有库启用额度，`limit` 是 1–65,536 的整数。设置存在库里，重开进程后仍然有效，之后创建的其他实例也自动遵守。同一额度再次启用是无副作用的成功；已启用时传入不同额度抛出 `ValueError`。

不启用时行为与基线完全相同：`apply` 接受任意非空批、视图数量不设限、`compact()` 以最老视图为界线。启用时：

- 单批最多 256 个键（超出抛 `ValueError`），同时最多 64 个活动视图、16 条订阅（超出抛 `ValueError`）；已有库视图超过上限也无法启用。
- 写入按**提交成功后**的状态判断额度，包含本次写入产生的事件。放不下抛 `HistoryFull`，事务回滚：不写任何一项、不消耗修订号、不丢旧版本、不推进订阅、不留下事件。两个实例争同一个空位也只有一方成功。
- `compact()` 只回收不属于保留并集的版本，返回实际删除的逻辑版本数。

必须保留的版本是以下三者按 `(key, revision)` 去重后的并集（同一版本被多处需要只计一次）：

1. 每个键在当前修订下的最新版本；
2. 每个键在每个活动视图修订下的最新版本（锚点是墓碑也要保留，避免把旧值读回来）；在该修订处没有记录的键不占额度；
3. 每条活动订阅从确认位置之后尚未确认的全部匹配版本。

确认或关闭订阅、关闭视图只解除对应的保留要求，不会自行回收版本；由 `compact()` 或下一次为满足额度的成功写入回收。视图与订阅凭据都只能用于同一数据库。

## 订阅变更

```python
feed = store.subscribe(prefix)     # 从调用成功时的最新修订之后开始，不给旧提交补发
store.poll(feed, max_batches)      # 不推进进度，返回至多 max_batches 个 (revision, changes)
store.ack_feed(feed, revision)     # 只能确认当前最早未确认的匹配提交
store.close_feed(feed)             # 结束订阅，放弃未确认交付
```

- `prefix` 按字符串字面前缀匹配，空串匹配全部；`%`、`_` 没有通配含义，最长 256 字符。
- `poll` 按修订升序返回，跳过完全不匹配的提交；同一提交只出现一次，`changes` 含该提交中全部且仅匹配的键，不会把一个提交拆成多页。交付的是该提交写入的值（后来被覆盖、重复写相同内容、删除从未存在的键都会照常形成事件）；删除是 `None`，空字节是值。`max_batches` 为 1–32。没有待交付批次返回 `[]`。
- `ack_feed` 只接受当前最早未确认的匹配修订；重复确认当前确认位置是成功；跳过未确认的匹配提交或用其他修订推进都抛 `ValueError`。创建订阅时的起始修订就是初始确认位置。
- `close_feed` 后凭据永久失效；查、确认、关闭无效凭据抛 `UnknownFeed`（`UnknownView` 对视图同理），不会退回当前读。
- 未启用额度的库上，这些入口抛 `RuntimeError`。布尔值不算整数，格式或范围错误抛 `ValueError`，拒绝不改变已提交状态。

## 构建候选与投用

路由编译这类场景需要「先构建、再试跑、后投用」：编译器借用一个固定视图分几次读取配置，产出一份运行进程可直接使用的字节产物；库把产物连同构建期间实际读到的内容存为候选；部署方显式投用，运行进程只取得明确投用且仍匹配当前配置的产物。全库只有一个正式运行位置。

```python
view = store.open_view()
build = store.start_build(view)      # 借用活动视图；无效视图抛 UnknownView
build.read_many(["cfg/default"])     # 点读同 read_many：缺失/已删除为 None，空字节是值
build.scan_prefix("cfg/route%/")     # 字面前缀，空前缀匹配全部；空结果也是一次完整观察
payload = compile(...)               # 产物对库不透明，库不推断编译器还依赖什么
candidate = build.save(payload)      # 至少一次成功读取才可保存；保存后构建结束
store.close_view(view)               # 保存后可立即释放视图

store.preview_candidate(candidate)   # 试跑：取回原始产物字节，重开库仍有效，不受后续写入影响
store.activate_candidate(candidate)  # 投用：全部观察与当前配置相等才替换，否则 StaleCandidate
store.read_active()                  # ("not_active", None, None) / ("valid", id, payload) / ("stale", id, None)
store.discard_candidate(candidate)   # 删除非激活候选；激活项（哪怕暂时失效）不能删
```

- 候选只绑定构建对象实际成功返回的读取：普通 store 读、别的构建的结果、调用方改过的返回字典都混不进来。保存候选不等于投用，配置写入也不必等待重新构建；保存时不要求配置仍与视图一致，但保存前关闭所借用的 view，后续读取或保存抛 `UnknownView`。
- 资格比较：点观察按键的可见值（缺失与墓碑同为 `None`）；前缀观察按完整的可见键集合及各键字节值。无关键变化、同值重写不使产物失效；依赖内容完全恢复后，未被替换的激活项自动重新可读，不必再次投用。后来匹配键数超过构建读取上限也算配置已不同，不是运行读或写入的输入错误。资格判断与替换是同一个原子动作；一次 `read_active` 的选择、比对和产物来自同一个已提交状态。
- 限制：每次点读须为非空键集合、键格式同 `apply`；前缀最长 256 字符；每个构建最多观察 32 个不同点键加前缀；单次前缀结果最多 256 键；观察总字节（键、前缀的 UTF-8 与值）最多 1 MiB，重复读取同一键或前缀不重复计量；产物最多 1 MiB；库中最多 64 个候选，ID 唯一且不复用。格式或越界、构建已结束、未读即保存、候选已满、删除激活项抛 `ValueError`，失败不留半个观察或半个候选；不存在的候选抛 `UnknownCandidate`。
- 候选不是活动视图，不钉住历史；普通 `apply` 写入从不因候选存在或失效而被拒，失败的写入不改变正式选择或有效性。

何时重新构建、何时投用：`read_active()` 返回 `"stale"` 说明当前配置已偏离激活候选的观察，运行方在内容恢复前只能拿到 `("stale", id, None)`，库不会自行改选其他候选。要升级产物时，从新的 `open_view()` 重新构建并保存候选，用 `preview_candidate` 试跑确认后显式 `activate_candidate`；只有全部观察与当前配置相等时投用才成功。下面的脚本 `example_deploy.py` 可直接运行（`python3 example_deploy.py`），演示构建、投用、配置偏离后失效、重新构建并再次投用的完整过程。

```python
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
```

运行输出会显示：未投用时 `read_active()` 是 `("not_active", None, None)`；投用后取得产物；新增 canary 键后变为 `("stale", 1, None)` 且不返回旧 payload；重新构建的候选 2 经预览、显式投用后运行方才拿到新产物；旧候选再投用被 `StaleCandidate` 拒绝。

## 遇到 HistoryFull 怎么办

`HistoryFull` 表示“本次写入没有生效”：修订号、历史、视图和订阅都保持写入前的状态。调用方不应假设写入已成功，而应让某条保留义务解除后重试同一批次：通常是让索引消费并确认更早的提交，或关闭已经不再需要的旧视图。下面的脚本 `example_retry.py` 可直接运行（`python3 example_retry.py`），演示先在额度内写满、被拒、索引确认后重试成功。

```python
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
```

运行输出会显示第一次 `apply` 抛出 `HistoryFull`，索引确认修订 2 之后同一批写入成功、修订为 4。重试成功前，当前读、固定视图和订阅都看不到该批的任何内容。

## 本地运行

Python 3.9+，仅标准库；演示用自制数据及临时 SQLite 文件。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
python3 example_retry.py
python3 example_deploy.py
```

可核对：重开后旧视图读 blue、当前读 green，首次回收 0；释放后回收 1，旧凭据失效。`tests/test_acceptance.py` 用公开接口跑通“停住的索引与继续写入”和“两个写入方争最后一个名额”两个场景，并打印实际观察；`tests/test_candidates.py` 跑通路由编译的“构建、试跑、投用”场景，打印实际观察到的构建输入、预览和运行状态变化。

## 设计取舍

启用后的 `compact()` 和写入都按逻辑版本行数统计，只认保留并集；该并集由三条子查询描述，因而不必把最老视图之后的每个中间版本都算作保留。所有写操作都在 `BEGIN IMMEDIATE` 事务里完成额度检查与回滚，所以并发实例不会双双成功。实现不需要网络、后台服务或定时器。
</content>
