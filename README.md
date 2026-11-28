# Pinned Revision Store

后台读者需要一个跨多次读取保持稳定、且不会挡住逻辑提交的视图。写入方调用 `RevisionStore.apply(mapping)`，整批 key 共用一个提交版本，`None` 表示删除。当前读可看到后来提交；后台读者通过 `open_view()` 取得存于 SQLite 的凭据，用 `read_many(keys, view=...)` 多次读到同一版本。所有改变存于一个库，重开后凭据仍有效。

维护者调用 `compact()` 时，最老的活动视图决定回收界线。每个键保留在界线处可见的记录及更新记录；释放视图后再 compact 才能回收不再需要的版本。不存在或已释放的视图抛出 `UnknownView`，不能默默退回最新值。回收统计是删除的逻辑版本行数，不等于 SQLite 文件缩小。

基线没有视图过期或自动回收策略；调用方须主动关闭，并使用同一数据库的视图凭据。不提供跨库复制或备份。

## 本地运行

Python 3.9+，仅标准库；演示用自制数据及临时 SQLite 文件。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
```

可核对：重开后旧视图读 blue、当前读 green，首次回收 0；释放后回收 1，旧凭据失效。
