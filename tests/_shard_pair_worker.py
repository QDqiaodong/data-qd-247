# -*- coding: utf-8 -*-
"""Subprocess worker for the shard-pair acceptance test.

It is deliberately *not* named ``test_*.py`` so unittest does not collect it.
Synchronization uses sentinel files written inside the work directory: the
worker only blocks waiting for a sentinel, never on a timeout, and the parent
kills it with ``SIGKILL`` to model a true process crash at a checkpoint.
"""

import json
import os
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from revision_store import ShardPair  # noqa: E402


def route(target, fallbacks=()):
    return json.dumps({"target": target, "fallbacks": list(fallbacks)},
                      separators=(",", ":")).encode("utf-8")


EAST_CHANGES = {
    "alloc/route/new": route("shared"),
    "group/key": b"new",
}
WEST_CHANGES = {"group/key": b"new"}


def _wait(path):
    while not path.exists():
        time.sleep(0.01)


def main():
    work = Path(sys.argv[1])
    phase = sys.argv[2]
    ctl = work / "control.db"
    east = work / "east.db"
    sentinel = work / ("sentinel-" + phase)
    entered = work / ("entered-" + phase)

    def checkpoint(phase_name):
        entered.touch()
        if phase_name == phase:
            _wait(sentinel)
            os.kill(os.getpid(), signal.SIGKILL)

    pair = ShardPair(ctl, east, work / "westdir" / "west.db", shared_limit=2)
    pair.apply_cross("rollout", EAST_CHANGES, WEST_CHANGES,
                     checkpoint=checkpoint)
    # If the checkpoint never asked us to stop, report the finished decision.
    (work / "result.json").write_text(json.dumps({"status": "returned"}))


if __name__ == "__main__":
    main()
