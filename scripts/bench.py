"""基础压测脚本：读接口 / 触发-领取-完成闭环 / 日志追加三种负载。

用法：
    python scripts/bench.py --base-url http://127.0.0.1:8080 --token-file data/admin.token \
        --scenarios read,cycle,logs --concurrency 1,4,8 --duration 3

说明：
* 服务端需调高限流阈值，例如
  KILN_RATE_CAPACITY=1000000 KILN_RATE_REFILL=500000；
* 每档先预热 warmup 秒（不计入），再在固定窗口内记录请求延迟；
* cycle 与 logs 每个线程独占自己的流水线与执行器，避免跨线程围栏冲突；
* 建议对独立实例运行（或接受 bench-* 流水线/运行留在库中）。
"""

from __future__ import annotations

import argparse
import secrets
import threading
import time
from pathlib import Path

import httpx


class Stats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.latencies: list[float] = []
        self.errors: list[str] = []
        self.cycles = 0

    def add(self, ms: float) -> None:
        with self.lock:
            self.latencies.append(ms)

    def error(self, msg: str) -> None:
        with self.lock:
            if len(self.errors) < 20:
                self.errors.append(msg)

    def cycle(self) -> None:
        with self.lock:
            self.cycles += 1


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = k - lo
    return sorted_vals[lo] * (1 - frac) + sorted_vals[hi] * frac


def make_client(base_url: str) -> httpx.Client:
    return httpx.Client(base_url=base_url.rstrip("/"), timeout=30.0, trust_env=False)


def auth_headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


class Timed:
    """在负载窗口内记录请求延迟；窗口外只发请求不记账。"""

    def __init__(self, stats: Stats) -> None:
        self.stats = stats
        self.recording = False

    def __call__(self, client: httpx.Client, method: str, path: str, **kwargs):
        t0 = time.perf_counter()
        try:
            r = client.request(method, path, **kwargs)
        except Exception as exc:  # noqa: BLE001
            if self.recording:
                self.stats.error(f"{method} {path}: {exc!r}")
            return None
        dt = (time.perf_counter() - t0) * 1000.0
        if self.recording:
            self.stats.add(dt)
            if r.status_code >= 400:
                self.stats.error(f"{method} {path} -> {r.status_code}: {r.text[:120]}")
        return r


def run_load(name: str, conc: int, duration: float, warmup: float, worker) -> dict:
    """worker(tid, stats, barrier, duration, warmup, errors_box)。"""
    stats = Stats()
    barrier = threading.Barrier(conc + 1)
    errors_box: list[str] = []
    errors_lock = threading.Lock()

    def entry(tid: int) -> None:
        try:
            worker(tid, stats, barrier, duration, warmup, errors_box, errors_lock)
        except Exception as exc:  # noqa: BLE001
            with errors_lock:
                if len(errors_box) < 20:
                    errors_box.append(f"thread-{tid}: {exc!r}")

    threads = [threading.Thread(target=entry, args=(i,), name=f"{name}-{i}", daemon=True)
               for i in range(conc)]
    for t in threads:
        t.start()
    barrier.wait()
    for t in threads:
        t.join(timeout=duration + warmup + 30)

    lat = sorted(stats.latencies)
    total = len(lat)
    report = {
        "scenario": name,
        "concurrency": conc,
        "requests": total,
        "rps": total / duration if duration else 0.0,
        "cycles": stats.cycles,
        "p50_ms": percentile(lat, 0.50),
        "p95_ms": percentile(lat, 0.95),
        "p99_ms": percentile(lat, 0.99),
        "max_ms": lat[-1] if lat else 0.0,
        "errors": len(stats.errors) + len(errors_box),
        "error_samples": (stats.errors + errors_box)[:3],
    }
    print(f"[{name:5s}] c={conc:<2d} req={total:<6d} rps={report['rps']:8.1f} "
          f"cycles={stats.cycles:<5d} p50={report['p50_ms']:7.2f}ms "
          f"p95={report['p95_ms']:7.2f}ms p99={report['p99_ms']:7.2f}ms "
          f"max={report['max_ms']:8.2f}ms err={report['errors']}")
    for sample in report["error_samples"]:
        print(f"    ! {sample}")
    return report


def _create_pipeline_and_runner(client: httpx.Client, headers: dict, label: str) -> tuple[str, dict]:
    r = client.post("/api/pipelines", headers=headers, json={
        "project": "bench", "name": f"{label}-{secrets.token_hex(2)}",
        "spec": {"jobs": [{"name": "job", "required_labels": [label],
                           "commands": ["echo bench"]}]},
    })
    if r.status_code != 201:
        raise RuntimeError(f"建流水线失败 {r.status_code}: {r.text[:200]}")
    pid = r.json()["pipeline"]["id"]
    rr = client.post("/api/runners", headers=headers, json={
        "name": f"runner-{label}-{secrets.token_hex(2)}", "labels": [label],
        "capacity": 1, "lease_sec": 30,
    })
    if rr.status_code != 201:
        raise RuntimeError(f"注册执行器失败 {rr.status_code}: {rr.text[:200]}")
    runner = rr.json()
    return pid, runner


def scenario_read(base_url: str, token: str, conc: int, duration: float, warmup: float) -> dict:
    headers = auth_headers(token)
    with make_client(base_url) as probe:
        runs = probe.get("/api/runs", headers=headers, params={"limit": 1}).json()
    items = runs.get("items") if isinstance(runs, dict) else runs
    run_id = items[0]["id"] if items else None
    endpoints = ["/api/overview", "/api/pipelines", "/api/runs?limit=20", "/api/runners",
                 "/api/pipelines?limit=20"]
    if run_id:
        endpoints.append(f"/api/runs/{run_id}")

    def worker(tid, stats, barrier, dur, wr, ebox, elock):
        with make_client(base_url) as client:
            timed = Timed(stats)
            barrier.wait()
            start = time.monotonic() + wr
            end = start + dur
            idx = tid
            while True:
                now = time.monotonic()
                if now >= end:
                    break
                if now >= start:
                    timed.recording = True
                timed(client, "GET", endpoints[idx % len(endpoints)], headers=headers)
                idx += 1

    return run_load("read", conc, duration, warmup, worker)


def scenario_cycle(base_url: str, token: str, conc: int, duration: float, warmup: float) -> dict:
    headers = auth_headers(token)
    tag = secrets.token_hex(3)

    def worker(tid, stats, barrier, dur, wr, ebox, elock):
        with make_client(base_url) as client:
            timed = Timed(stats)
            label = f"bench-{tag}-{tid}"
            pid, runner = _create_pipeline_and_runner(client, headers, label)
            rhead = {"X-Runner-Token": runner["runner_token"]}
            seq = 0
            barrier.wait()
            start = time.monotonic() + wr
            end = start + dur
            while True:
                now = time.monotonic()
                if now >= end:
                    break
                if now >= start:
                    timed.recording = True
                seq += 1
                tr = timed(client, "POST", f"/api/pipelines/{pid}/trigger", headers=headers,
                           json={"commit_sha": f"{tid:02x}{seq:06x}aa", "branch": "main"})
                if tr is None or tr.status_code != 201:
                    continue
                c = timed(client, "POST", f"/api/runners/{runner['runner_id']}/claim", headers=rhead,
                          json={})
                if c is None or c.status_code != 200:
                    continue
                jobs = c.json()["jobs"]
                if not jobs:
                    stats.error("claim 返回空")
                    continue
                job = jobs[0]
                done = timed(client, "POST",
                             f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/complete",
                             headers=rhead,
                             json={"fence": job["fence"], "lease_token": job["lease_token"],
                                   "exit_code": 0})
                if done is not None and done.status_code == 200:
                    stats.cycle()

    return run_load("cycle", conc, duration, warmup, worker)


def scenario_logs(base_url: str, token: str, conc: int, duration: float, warmup: float,
                  chunk: int = 60) -> dict:
    headers = auth_headers(token)
    tag = secrets.token_hex(3)

    def worker(tid, stats, barrier, dur, wr, ebox, elock):
        with make_client(base_url) as client:
            timed = Timed(stats)
            label = f"benchlog-{tag}-{tid}"
            pid, runner = _create_pipeline_and_runner(client, headers, label)
            rhead = {"X-Runner-Token": runner["runner_token"]}
            seq = 0
            line = "x" * 100
            barrier.wait()
            start = time.monotonic() + wr
            end = start + dur
            while True:
                now = time.monotonic()
                if now >= end:
                    break
                if now >= start:
                    timed.recording = True
                seq += 1
                tr = timed(client, "POST", f"/api/pipelines/{pid}/trigger", headers=headers,
                           json={"commit_sha": f"{tid:02x}{seq:06x}bb", "branch": "main"})
                if tr is None or tr.status_code != 201:
                    continue
                c = timed(client, "POST", f"/api/runners/{runner['runner_id']}/claim", headers=rhead,
                          json={})
                if c is None or c.status_code != 200 or not c.json()["jobs"]:
                    continue
                job = c.json()["jobs"][0]
                base = {"fence": job["fence"], "lease_token": job["lease_token"]}
                ok = True
                for i in range(1, chunk + 1):
                    lg = timed(client, "POST",
                               f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/logs",
                               headers=rhead, json={**base, "seq": i, "text": f"{line}{i}\n"})
                    if lg is None or lg.status_code != 200:
                        ok = False
                        break
                if not ok:
                    continue
                done = timed(client, "POST",
                             f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/complete",
                             headers=rhead, json={**base, "exit_code": 0})
                if done is not None and done.status_code == 200:
                    stats.cycle()

    return run_load("logs", conc, duration, warmup, worker)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--token-file", default="data/admin.token")
    parser.add_argument("--scenarios", default="read,cycle,logs")
    parser.add_argument("--concurrency", default="1,4,8")
    parser.add_argument("--duration", type=float, default=3.0)
    parser.add_argument("--warmup", type=float, default=0.8)
    parser.add_argument("--log-chunk", type=int, default=60)
    args = parser.parse_args()

    token = Path(args.token_file).read_text(encoding="utf-8").strip()
    concs = [int(x) for x in args.concurrency.split(",") if x.strip()]
    scenarios = [x.strip() for x in args.scenarios.split(",") if x.strip()]
    print(f"目标 {args.base_url} | 场景 {scenarios} | 并发 {concs} | "
          f"每档 预热 {args.warmup}s + 测量 {args.duration}s")
    results = []
    for conc in concs:
        for sc in scenarios:
            if sc == "read":
                results.append(scenario_read(args.base_url, token, conc, args.duration, args.warmup))
            elif sc == "cycle":
                results.append(scenario_cycle(args.base_url, token, conc, args.duration, args.warmup))
            elif sc == "logs":
                results.append(scenario_logs(args.base_url, token, conc, args.duration, args.warmup,
                                             chunk=args.log_chunk))
            else:
                print(f"未知场景 {sc}")
                return 2
        print()
    bad = sum(1 for r in results if r["errors"])
    print(f"完成 {len(results)} 档，含错误档位 {bad}")
    return 0 if bad == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
