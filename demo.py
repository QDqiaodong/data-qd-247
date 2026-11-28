from pathlib import Path
from tempfile import TemporaryDirectory

from revision_store import RevisionStore, UnknownView


def main():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "store.db"
        store = RevisionStore(path)
        store.apply({"routing": b"blue"})
        view = store.open_view()
        store.apply({"routing": b"green"})
        store = RevisionStore(path)
        before = store.compact()
        pinned = store.read_many(["routing"], view=view)["routing"]
        live = store.read_many(["routing"])["routing"]
        assert (before, pinned, live) == (0, b"blue", b"green")
        print(f"重开后旧视图={pinned.decode()}，当前值={live.decode()}，回收={before}")
        store.close_view(view)
        after = store.compact()
        assert after == 1 and store.read_many(["routing"]) == {"routing": b"green"}
        try:
            store.read_many(["routing"], view=view)
        except UnknownView:
            print(f"释放视图 → 回收={after}；旧凭据明确拒绝")
        else:
            raise AssertionError("released view should be rejected")


if __name__ == "__main__":
    main()
