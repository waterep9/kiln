"""自实现 Prometheus 文本指标（不依赖 prometheus_client）。"""

from __future__ import annotations

import threading
from typing import Any

_LATENCY_BUCKETS = (1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500)


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(labels: dict[str, Any] | None) -> str:
    if not labels:
        return ""
    parts = [f'{k}="{_escape(str(v))}"' for k, v in sorted(labels.items())]
    return "{" + ",".join(parts) + "}"


class MetricRegistry:
    def __init__(self, prefix: str = "kiln") -> None:
        self.prefix = prefix
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._http_count: dict[tuple[str, str], int] = {}
        self._http_sum: dict[tuple[str, str], float] = {}
        self._http_bucket: dict[tuple[str, str, float], int] = {}

    def inc(self, name: str, labels: dict[str, Any] | None = None, value: float = 1.0) -> None:
        key = (name, tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items())))
        with self._lock:
            self._counters[key] = self._counters.get(key, 0.0) + float(value)

    def counter(self, name: str, labels: dict[str, Any] | None = None) -> float:
        key = (name, tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items())))
        with self._lock:
            return self._counters.get(key, 0.0)

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._http_count.clear()
            self._http_sum.clear()
            self._http_bucket.clear()

    def observe_http(self, method: str, status: int, duration_ms: float) -> None:
        status_class = f"{status // 100}xx"
        with self._lock:
            mkey = (method, status_class)
            self._http_count[mkey] = self._http_count.get(mkey, 0) + 1
            self._http_sum[mkey] = self._http_sum.get(mkey, 0.0) + float(duration_ms)
            for bound in _LATENCY_BUCKETS:
                if duration_ms <= bound:
                    k = (method, bound)
                    self._http_bucket[k] = self._http_bucket.get(k, 0) + 1

    def render(self, extra_gauges: list[tuple[str, str, dict[str, Any] | None, float]]) -> str:
        p = self.prefix
        lines: list[str] = []
        with self._lock:
            families: dict[str, list[tuple[dict[str, str], float]]] = {}
            for (name, labels), value in self._counters.items():
                families.setdefault(name, []).append((dict(labels), value))
            for name in sorted(families):
                lines.append(f"# TYPE {name} counter")
                for labels, value in sorted(families[name], key=lambda item: sorted(item[0].items())):
                    lines.append(f"{name}{_labels(labels)} {value:g}")
            for name, help_text, labels, value in extra_gauges:
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} gauge")
                lines.append(f"{name}{_labels(labels)} {value:g}")
            lines.append(f"# TYPE {p}_http_requests_total counter")
            for (method, status_class), count in sorted(self._http_count.items()):
                lines.append(
                    f"{p}_http_requests_total{_labels({'method': method, 'status': status_class})} {count}"
                )
            lines.append(f"# TYPE {p}_http_request_duration_ms histogram")
            for (method, status_class), total in sorted(self._http_sum.items()):
                count = self._http_count.get((method, status_class), 0)
                for bound in _LATENCY_BUCKETS:
                    bucket = self._http_bucket.get((method, bound), 0)
                    lines.append(
                        f"{p}_http_request_duration_ms_bucket"
                        f"{_labels({'method': method, 'status': status_class, 'le': str(bound)})} {bucket}"
                    )
                lines.append(
                    f"{p}_http_request_duration_ms_bucket"
                    f"{_labels({'method': method, 'status': status_class, 'le': '+Inf'})} {count}"
                )
                lines.append(
                    f"{p}_http_request_duration_ms_sum"
                    f"{_labels({'method': method, 'status': status_class})} {total:.3f}"
                )
                lines.append(
                    f"{p}_http_request_duration_ms_count"
                    f"{_labels({'method': method, 'status': status_class})} {count}"
                )
        return "\n".join(lines) + "\n"
