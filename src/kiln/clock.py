"""可注入时钟：租约过期、重试退避、审计时间戳与运行耗时都走这里。"""

from __future__ import annotations

import threading
import time


class Clock:
    def now(self) -> float:  # pragma: no cover - 一行
        return time.time()


class ManualClock(Clock):
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self._t = float(start)
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._t

    def advance(self, seconds: float) -> float:
        with self._lock:
            self._t += float(seconds)
            return self._t

    def set(self, ts: float) -> None:
        with self._lock:
            self._t = float(ts)
