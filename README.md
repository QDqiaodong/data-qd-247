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

## 受管池配置与原子退役

网关的池与路由配置可以交给库保证引用完整。`enable_route_integrity()` 按库启用，成功返回 `None`；设置存在库里，重开进程与启用前创建的实例都遵守，同库重复启用是无副作用的成功。首次启用会检查当前可见的受管配置，不合法抛 `InvalidAllocation` 且库保持未启用；启用本身不产生配置修订。未启用的库行为完全不变，`apply()` 仍接受任意合法键值。

启用后两个键前缀按字面受管（`alloc/pool`、`alloc/poolx/...` 这类都不算）：

- `alloc/pool/<name>`：池。值是 1–128 的十进制 ASCII 容量，不带符号、空格或前导零。
- `alloc/route/<name>`：路由。值是 UTF-8 JSON 对象，恰好包含 `target`（当前池名）与 `fallbacks`（按偏好排序的 0–8 个不同池名）各一次。备用名可以当前不存在，也可以就是当前池。

池名与路由名都匹配 `[a-z][a-z0-9-]{0,31}`；同一时刻最多 32 个可见池、128 条可见路由。只有当前目标占容量，每条路由占一个位置。`None` 仍是删除，只有可见项参与检查；其他键沿用原有字节值规则。普通 `apply()` 按**整批提交后**的配置检查：既计入本批未改动的路由，也允许交换两条路由的目标这类只有最终状态才合法的批次。非法名称、非法值、数量超限、悬空目标、池超载都抛 `InvalidAllocation`，拒绝不留任何改动、不消耗修订号、不产生订阅事件；业务检查通过后仍须满足已有的历史额度（`HistoryFull`），参数格式与批大小问题仍是原有的 `ValueError`。

`retire_pools(names)` 把 1–8 个不同池名（列表或元组）作为一个集合原子退役，成功返回提交修订号：

- 参数非法抛 `ValueError`，功能未启用抛 `RuntimeError`，任一指定池当前不存在抛 `InvalidAllocation`。
- 目标落在退役集合内的路由都必须迁移，每条只能选其备用列表中仍存在且不在退役集合内的池；一座池分给迁移路由的位置不超过它扣除未迁移路由后的余量，其余路由的原值与占用保持原样。
- 先要求全部待迁移路由都能落位，否则抛 `NoRetirementPlan`；可行时按路由键升序比较备用下标向量，取字典序最小的一组（不是下标之和最小）。
- 成功时在同一修订删除这些池并改写迁移路由的 `target`（备用列表与值的 JSON 语义不变），没有路由要迁移也照常提交删除；检查、迁移与删除对其他实例是一个不可拆分的普通配置修订，与普通写入并发时等价于某个串行顺序。订阅在同一修订看到整批变更，固定视图保留旧值。能求出安排但历史额度容不下这次提交时抛 `HistoryFull`；任何拒绝都不留配置改动、订阅事件，也不占修订号。

维护者要把 `NoRetirementPlan` 与 `HistoryFull` 分开处理：前者说明备用列表与余量容不下所有待迁移路由，应调整容量、备用列表或退役集合；后者说明安排存在、只是保留义务（固定视图、未确认订阅）占着历史额度，解除后原样重试同一调用即可。下面的脚本 `example_retire.py` 可直接运行（`python3 example_retire.py`），演示两种拒绝与最终落位。

```python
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
```

运行输出会显示：首次退役因 `b` 满员、`r2` 无处可去而抛 `NoRetirementPlan`；扩容后有解，但固定视图钉住的旧版本让提交超出 12 行额度，抛 `HistoryFull`；关闭视图后同一调用提交为修订 3，最终 `r1→c`、`r2→b`（逐条贪心会抢走 `r2` 唯一的 `b`，直接选 `d` 则违背偏好顺序）。

## 受管配置的独立镜像交付

网关有一台独立进程，只能打开本机的镜像 SQLite 文件，不能读配置源库。`RouteMirror(path)` 打开或创建这个专用镜像库；它的 `read()` 从不访问源库：首次交付前返回 `None`，之后返回 `(source_revision, pools, routes)`，其中 `pools` 是池名到整数容量的字典，`routes` 是路由名到 `{"target", "fallbacks"}`（备用有序）的字典。一次读取中的水位、池和路由来自同一次已提交交付。镜像只收字面前缀 `alloc/pool/`、`alloc/route/` 下的可见配置，`alloc/meta` 这类键不会过去。

```python
mirror = RouteMirror(mirror_path)           # 独立、专用的镜像文件
S = source.prepare_route_mirror(mirror)     # 登记确定的起点修订 S，登记不产生配置修订
source.sync_route_mirror(mirror)            # ("snapshot", S)：先交付 S 的完整受管配置
source.sync_route_mirror(mirror)            # ("change", rev)：之后逐个交付受管提交
source.sync_route_mirror(mirror)            # 追平时返回 None
```

登记与前置条件：

- `prepare_route_mirror(mirror)` 要求源库**同时**启用受管路由（`enable_route_integrity()`）和历史额度，缺任一项抛 `RuntimeError`；参数不是 `RouteMirror` 抛 `ValueError`。返回登记时的源修订 `S`。
- 一个源库只服务一个目标文件，一个镜像文件也只接受一个源：源已绑定后再登记别的目标抛 `ValueError`；目标已带有另一个源的绑定时再登记也抛 `ValueError`。两个文件重开后对**同一对**再次登记返回原来的 `S`，进度不重置。
- 登记与某次普通写入或退役的先后是明确的：源提交要么落在起始切面内（进首次快照），要么作为 `S` 之后的后续提交，不会两边落空。起始切面在快照确认前跨重开与 `compact()` 物理保留，但**不额外占用**逻辑历史额度（最多多留这一份切面所需的受管数据，仍受 32 池、128 路由等现有上限约束）；已有视图与普通订阅照旧计费。

推进、确认与停机：

- `sync_route_mirror(mirror)` 每次处理一个交付单位：初始化返回 `("snapshot", S)`，之后按源修订升序返回 `("change", revision)`，跳过不涉及受管键的提交，追平返回 `None`；未登记抛 `RuntimeError`，目标不匹配抛 `ValueError`。
- 只要某次提交写了受管键就必须交付，即使值与原来相同、或删除的是从未存在的键；镜像按**事件**重放，不会用源的当前值代替当时的事件。普通 `apply()` 与 `retire_pools()` 同一批次里的受管增、改、删在目标一次生效，目标与备用顺序按该次写入保留。
- 交付是两步：先在镜像文件持久提交，再在源库确认。目标提交前源端不动，所以目标写入失败或停机不会产生半个镜像交付；目标已落盘而源确认未完成时停机，重开后下一次 `sync_route_mirror` 只补这一项确认并返回**同一个** `(kind, revision)`，不会再次发布、不会改变已交付内容，也不会代替任何普通订阅确认。只有确认真正完成后，后续 `compact()` 或源写入才能回收仅为该镜像保留的版本。
- 镜像尚未确认的受管版本进入源库原有的历史保留并集，沿用每个 `(key, revision)` 只算一次的规则，也不能被普通订阅的确认越过。因此镜像积压会形成反压：新的受管写入可能抛 `HistoryFull`，把镜像推进到追平后同一批次即可重试成功。
- 可选回调 `checkpoint(phase, kind, revision)` 用于本地验收停机点：一次新交付在目标持久提交前回调 `phase="before_commit"`，目标持久提交后、源确认前回调 `phase="after_commit"`；回调抛出的异常原样传播。前一个停止点后重开仍读到上一项完整交付（或 `None`），后一个停止点后重开读到刚交付的完整配置。补确认与空轮询都不会再次调用回调。

下面的脚本 `example_mirror.py` 可直接运行（`python3 example_mirror.py`），覆盖登记起点、重开后继续交付，以及镜像积压时源写入被 `HistoryFull` 拒绝、追平后恢复的完整过程。

## 双分片跨片发布与失联继续

网关的 `east`、`west` 各持一个独立 SQLite 配置库（各自的键值历史、受管池与路由、修订号、固定视图、前缀订阅和历史额度），可能独立失联。`ShardPair(control_path, east_path, west_path, *, shared_limit)` 用一个**新的控制文件**把两个既有分片登记成一对：登记后两片的业务读写都经 `pair.shard("east")` / `pair.shard("west")` 返回的句柄完成，独立使用的 `RevisionStore` 接口完全不变。

- 首次登记要求两个分片都是**不同的既有文件**，且都已启用受管路由（`enable_route_integrity()`）与历史额度（`enable_history_budget()`），否则抛 `ValueError`；缺失的文件不会被自动创建，重开时该分片抛 `ShardUnavailable`（其 `shard` 为 `"east"` 或 `"west"`），文件放回原路径后即恢复。控制文件路径、两个分片路径与 `shared_limit`（1–128 的整数，不含布尔值）都与首次登记绑定，重开参数不符抛 `ValueError`。
- 控制文件只保存两片身份、`shared` 池占位计数和跨片批次决定，**不保存任何可代替失联分片回答业务请求的配置或历史副本**；每片的配置、历史载荷、视图、订阅仍只在自己的文件里，已有视图和订阅凭据重开后继续有效。
- 两片各自的池容量与 `alloc/pool/shared` 之外的占用按原规则独立管理；若某条路由当前 `target` 是字面池名 `shared`，它另占一个**两片共用**额度位（备用列表里出现 `shared` 不占位，失联也不释放空位）。登记时核对实际配置的合计占用，普通写入与跨片批次都须满足；超限抛 `SharedCapacity`，其 `limit` 等于登记的共用额度。
- 句柄提供 `apply`、`read_many`、`open_view`、`close_view`、`subscribe`、`poll`、`ack_feed`、`close_feed`、`compact`，参数与返回值沿用 `RevisionStore`。健康分片的单片调用在另一片失联时照常完成，且不访问另一片。

### 跨片发布 `apply_cross`

`pair.apply_cross(batch_id, east_changes, west_changes, *, checkpoint=None)` 接受两个**非空**变更映射，值与删除语义（`None`）沿用 `apply`：每片最多 16 个键、单键至多 256 个 UTF-8 字节、每片键值合计至多 64 KiB；`batch_id` 是 1–64 个 ASCII 字母、数字、`-`、`_`。每片仍按整批提交后的完整受管配置判断（含未改动的路由）。

- 每对分片至多一个**未决定**批次：再提交新 ID 抛 `BatchBusy`，其 `batch_id` 是占用者。最多保留 64 个已提交批次的重放凭据，满后新 ID 抛 `OverflowError`，旧请求仍可重放。相同 ID + 相同键值映射（字典顺序无关）继续或取回原结果；已准备/已提交的 ID 换内容抛 `ValueError`。新批次在配置、额度或共用容量检查失败时**不占用 ID**，不产生任何修订或订阅事件。
- 两阶段持久化：两片都完成持久**准备**前进程退出，局部暂存无发布效力，重开后不占 ID、不限制普通单片操作，同一批次可重新校验；两片都准备好后数据仍不可见，进程在决定前退出则重开保留该已准备批次，此时若有分片失联，同一请求抛 `ShardUnavailable`，恢复后继续。决定持久生效后两片属于同一次发布，成功返回 `(east_revision, west_revision)`，各片采用自己的下一个实际修订（两数可以不同）。
- 已提交的相同请求即使一片失联也返回原修订，**不新增修订或事件**，也不再调用回调。开始新批次前两片都须可达，之前已决定的结果计入新批次校验。`pair.read_pair(east_keys, west_keys)` 用同一次逻辑切面读两片（每片 1–256 键），任一片不可达则整次抛 `ShardUnavailable`，绝不返回半份结果。

### 准备态对普通操作的保护

批次已准备、尚无决定时，健康分片仍受理与**两种结局都相容**的普通操作。判定顺序固定：先按当前已发布状态跑原有检查与共用额度判断；当前合法后，再检查该操作会不会（1）碰到本批在本片修改的键 → `PendingConflict("key")`；（2）让批次发布时通不过整批受管配置检查 → `PendingConflict("integrity")`；（3）让“先本地提交、再发布批次”所需的历史版本并集超出本片额度 → `PendingConflict("history")`；（4）用掉批次发布需要的共用空位 → `SharedCapacity`。同时违反多项按 `key`、`integrity`、`history`、`shared` 的顺序报告，拒绝无副作用。新增固定视图同样过这套判断（它可能把可替换版本变成必须保留的锚点）；订阅确认、关闭和 `compact()` 继续按本片原契约工作。每片准备态至多额外存一份该批变更，暂存不计入已发布历史，批次本身不能靠额外历史额度才能发布。

### 检查点与中断恢复

`checkpoint(phase)` 用于验收停机：一次新发布在完整准备已持久、仍未决定时回调 `phase="prepared"`；在决定持久生效后、向调用方返回成功前回调 `phase="committed"`。回调抛出的异常原样传出；继续已有准备不重复通知 `prepared`，查询已提交结果不再次调用回调。测试可直接终止停在回调里的进程，重开后按上面的两阶段规则自愈。下面的脚本 `example_shard_pair.py` 可直接运行（`python3 example_shard_pair.py`），覆盖正常发布与幂等重放、准备态本地受理与四类拒绝、分片暂时失联以及“已提交但未收到结果”的继续。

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
python3 example_retire.py
python3 example_mirror.py
python3 example_shard_pair.py
```

可核对：重开后旧视图读 blue、当前读 green，首次回收 0；释放后回收 1，旧凭据失效。`tests/test_acceptance.py` 用公开接口跑通“停住的索引与继续写入”和“两个写入方争最后一个名额”两个场景，并打印实际观察；`tests/test_candidates.py` 跑通路由编译的“构建、试跑、投用”场景，打印实际观察到的构建输入、预览和运行状态变化；`tests/test_route_integrity.py` 跑通“启用前后、单批交换与单迁拒绝”和“两池退役：无解、额度不足、释放视图后落位”两个验收场景，并打印拒绝原因、成功修订与实际路由安排；`tests/test_route_mirror.py` 按登记起点、两个停止点中断重开、积压反压与按序追平跑通镜像交付验收并打印每次停机后读到的状态，`tests/test_route_mirror_rules.py` 覆盖登记前置、双向绑定、保留并集、两阶段确认与并发只读；`tests/test_shard_pair.py` 用临时 SQLite、进程间哨兵同步和真实文件不可达，跑通双分片跨片发布的准备态本地受理、SIGKILL 中断重开、失联期健康分片继续、已提交重放与额度回收，并打印实际读值、拒绝原因和订阅修订。

## 设计取舍

启用后的 `compact()` 和写入都按逻辑版本行数统计，只认保留并集；该并集由三条子查询描述，因而不必把最老视图之后的每个中间版本都算作保留。所有写操作都在 `BEGIN IMMEDIATE` 事务里完成额度检查与回滚，所以并发实例不会双双成功。实现不需要网络、后台服务或定时器。
</content>
