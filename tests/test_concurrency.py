"""并发正确性：抢占领租、围栏上报、取消/完成竞态、幂等重放、并发组顶替、日志序号。"""

from __future__ import annotations

import base64
import os
import threading

from kiln.errors import Conflict, LeaseLost

SIMPLE = [
    {"name": "build", "commands": ["echo build"]},
    {"name": "test", "needs": ["build"], "commands": ["echo test"]},
]


def run_threads(box, n, fn):
    barrier = threading.Barrier(n)
    results = [None] * n

    def worker(i):
        try:
            barrier.wait(timeout=10)
            results[i] = ("ok", fn(i))
        except Exception as exc:  # noqa: BLE001 - 测试要收集各类领域异常
            results[i] = ("err", exc)
        finally:
            box.db.close()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)
    assert all(not t.is_alive() for t in threads), "线程未在限定时间内结束"
    return results


def make_pipe(box, jobs=None, name="web", concurrency=None):
    payload = {"project": "acme", "name": name, "spec": {"jobs": jobs or SIMPLE}}
    if concurrency is not None:
        payload["concurrency"] = concurrency
    return box.store.create_pipeline("bot", payload)["pipeline"]["id"]


def make_runner(box, name="r1", capacity=1, lease_sec=30.0):
    return box.store.register_runner("bot", {"name": name, "labels": [], "capacity": capacity,
                                            "lease_sec": lease_sec})


def trigger(box, pid, commit="abcdef1234567", branch="main", priority=0):
    detail, _ = box.store.trigger("bot", pid, {"commit_sha": commit, "branch": branch, "priority": priority})
    return detail


class TestClaimRaces:
    def test_parallel_claims_single_winner(self, box):
        pid = make_pipe(box)
        trigger(box, pid)
        runner = make_runner(box, capacity=1)
        results = run_threads(box, 8, lambda i: box.store.runner_claim(runner["runner_id"]))
        assert all(kind == "ok" for kind, _ in results)
        claimed = [job for _, jobs in results for job in jobs]
        assert len(claimed) == 1
        assert box.db.scalar("SELECT COUNT(*) FROM audit WHERE action='job.claimed'") == 1
        assert box.metrics.counter("kiln_jobs_claimed_total") == 1

    def test_many_runners_race_for_one_job(self, box):
        pid = make_pipe(box)
        trigger(box, pid)
        runners = [make_runner(box, name=f"r{i}") for i in range(6)]
        # 每个线程先用自己的 runner 抢占；注册在单线程完成，避免注册竞态
        results = run_threads(box, 6, lambda i: box.store.runner_claim(runners[i]["runner_id"]))
        claimed = [(i, jobs[0]) for i, (_, jobs) in enumerate(results) if jobs]
        assert len(claimed) == 1
        winner_index, job = claimed[0]
        assert job["attempt"] == 1 and job["fence"] == 1
        # 只有获胜者能上报
        rid = runners[winner_index]["runner_id"]
        res = box.store.complete_job(rid, job["job_id"], job["fence"], job["lease_token"], 0)
        assert res["status"] == "running"

    def test_two_jobs_distributed_to_two_runners(self, box):
        pid = make_pipe(box, jobs=[{"name": "a", "commands": ["x"]}, {"name": "b", "commands": ["x"]}])
        trigger(box, pid)
        runners = [make_runner(box, name=f"r{i}") for i in range(4)]
        results = run_threads(box, 4, lambda i: box.store.runner_claim(runners[i]["runner_id"]))
        names = sorted(job["name"] for _, jobs in results for job in jobs)
        assert names == ["a", "b"]
        owners = [jobs[0]["job_id"] for _, jobs in results if jobs]
        assert len(set(owners)) == 2


class TestCompleteRaces:
    def test_parallel_complete_same_lease_one_wins(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        trigger(box, pid)
        runner = make_runner(box)
        job = box.store.runner_claim(runner["runner_id"])[0]

        def complete_once(_i):
            return box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"],
                                          job["lease_token"], 0)

        results = run_threads(box, 8, complete_once)
        oks = [r for kind, r in results if kind == "ok"]
        errs = [r for kind, r in results if kind == "err"]
        assert len(oks) == 1 and len(errs) == 7
        assert all(isinstance(e, LeaseLost) for e in errs)
        assert box.db.scalar("SELECT COUNT(*) FROM audit WHERE action='job.succeeded'") == 1
        assert box.metrics.counter("kiln_jobs_completed_total", {"result": "success"}) == 1

    def test_parallel_complete_vs_cancel_consistent(self, box):
        for i in range(6):
            pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}], name=f"web-{i}")
            run = trigger(box, pid)
            runner = make_runner(box, name=f"r-{run['id'][-4:]}")
            job = box.store.runner_claim(runner["runner_id"])[0]

            def act(i):
                if i == 0:
                    return box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"],
                                                  job["lease_token"], 0)
                return box.store.cancel_run("bot", run["id"], "race")

            results = run_threads(box, 2, act)
            ok_i = [i for i, (kind, _) in enumerate(results) if kind == "ok"]
            assert len(ok_i) == 1, results
            detail = box.store.get_run(run["id"])
            if ok_i[0] == 0:  # 完成先提交：运行成功，取消方因终态被拒
                assert detail["status"] == "success"
                assert isinstance(results[1][1], Conflict)
                assert detail["jobs"][0]["status"] == "success"
            else:  # 取消先提交：作业 cancelled，完成方 lease_lost
                assert detail["status"] == "cancelled"
                assert isinstance(results[0][1], LeaseLost)
                assert detail["jobs"][0]["status"] == "cancelled"

    def test_sweep_vs_complete_consistent(self, box):
        for i in range(6):
            pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"], "retries": 1}],
                            name=f"web-{i}")
            run = trigger(box, pid)
            runner = make_runner(box, name=f"rr-{i}", lease_sec=5.0)
            job = box.store.runner_claim(runner["runner_id"])[0]
            box.clock.advance(6.0)

            def act(j):
                if j == 0:
                    return box.store.sweep()
                return box.store.complete_job(runner["runner_id"], job["job_id"], job["fence"],
                                              job["lease_token"], 0)

            results = run_threads(box, 2, act)
            detail = box.store.get_run(run["id"])
            job_state = detail["jobs"][0]["status"]
            if results[1][0] == "ok":  # 完成赢
                assert job_state == "success" and detail["status"] == "success"
                assert results[0][1]["requeued"] == 0
            else:  # 巡检先回收：作业回到 queued，完成方 lease_lost
                assert isinstance(results[1][1], LeaseLost)
                assert job_state == "queued" and detail["status"] == "running"
                assert results[0][1]["requeued"] == 1
                assert detail["jobs"][0]["attempt"] == 1


class TestTriggerRaces:
    def test_same_idempotency_key_parallel(self, box):
        pid = make_pipe(box)
        key = "deploy-77"

        def do(_i):
            detail, replayed = box.store.trigger(
                "bot", pid, {"commit_sha": "abcdef1234567", "branch": "main"},
                idem=(key, "POST", f"/api/pipelines/{pid}/trigger", "bodyhash"),
            )
            return detail["id"], replayed

        results = run_threads(box, 8, do)
        assert all(kind == "ok" for kind, _ in results)
        run_ids = {r[0] for _, r in results}
        assert len(run_ids) == 1
        replayed = sum(1 for _, (_, rep) in results if rep)
        assert replayed == 7
        assert box.db.scalar("SELECT COUNT(*) FROM runs") == 1
        assert box.db.scalar("SELECT COUNT(*) FROM idempotency") == 1
        assert box.db.scalar("SELECT COUNT(*) FROM audit WHERE action='run.triggered'") == 1

    def test_mixed_keys_parallel(self, box):
        pid = make_pipe(box)

        def do(i):
            key = "shared" if i < 4 else f"k{i}"
            detail, rep = box.store.trigger(
                "bot", pid, {"commit_sha": "abcdef1234567", "branch": "main"},
                idem=(key, "POST", f"/api/pipelines/{pid}/trigger", "h"),
            )
            return detail["id"], rep

        results = run_threads(box, 8, do)
        assert all(kind == "ok" for kind, _ in results)
        assert box.db.scalar("SELECT COUNT(*) FROM runs") == 5
        ids = {detail_id for _, (detail_id, _) in results}
        assert len(ids) == 5
        assert sum(1 for _, (_, rep) in results if rep) == 3

    def test_supersede_race_leaves_single_active(self, box):
        pid = make_pipe(box, concurrency={"group_by": "branch", "cancel_in_progress": True})

        def do(i):
            detail, _ = box.store.trigger(
                "bot", pid, {"commit_sha": f"{i:08x}abcd", "branch": "main"},
            )
            return detail["id"]

        results = run_threads(box, 8, do)
        assert all(kind == "ok" for kind, _ in results)
        runs = box.db.query("SELECT * FROM runs WHERE pipeline_id=?", (pid,))
        assert len(runs) == 8
        active = [r for r in runs if r["status"] in ("queued", "running")]
        cancelled = [r for r in runs if r["status"] == "cancelled"]
        assert len(active) == 1 and len(cancelled) == 7
        ids = {r["id"] for r in runs}
        superseded_by = {r["superseded_by"] for r in cancelled}
        assert superseded_by <= ids and active[0]["id"] in superseded_by
        assert all(r["reason"] == "superseded" for r in cancelled)
        # 每个被顶替的运行对应的作业全部 cancelled
        for r in cancelled:
            statuses = {j["status"] for j in box.db.query("SELECT status FROM jobs WHERE run_id=?", (r["id"],))}
            assert statuses == {"cancelled"}

    def test_conflict_group_race_single_winner(self, box):
        pid = make_pipe(box, concurrency={"group_by": "pipeline", "cancel_in_progress": False})

        def do(i):
            detail, _ = box.store.trigger("bot", pid, {"commit_sha": f"{i:08x}abcd", "branch": "main"})
            return detail["id"]

        results = run_threads(box, 8, do)
        oks = [r for kind, r in results if kind == "ok"]
        errs = [r for kind, r in results if kind == "err"]
        assert len(oks) == 1 and len(errs) == 7
        assert all(isinstance(e, Conflict) for e in errs)
        assert box.db.scalar("SELECT COUNT(*) FROM runs WHERE pipeline_id=?", (pid,)) == 1


class TestLogAndCacheRaces:
    def test_log_same_seq_one_winner(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"]}])
        trigger(box, pid)
        runner = make_runner(box)
        job = box.store.runner_claim(runner["runner_id"])[0]

        def log_once(i):
            return box.store.append_log(runner["runner_id"], job["job_id"], job["fence"],
                                        job["lease_token"], 1, f"from-thread-{i}")

        results = run_threads(box, 8, log_once)
        oks = [r for kind, r in results if kind == "ok"]
        errs = [r for kind, r in results if kind == "err"]
        assert len(oks) == 1 and len(errs) == 7
        assert all(isinstance(e, Conflict) for e in errs)
        assert box.db.scalar("SELECT COUNT(*) FROM job_logs WHERE job_id=?", (job["job_id"],)) == 1

    def test_parallel_cache_saves_consistent(self, box):
        jobs = [{"name": n, "commands": ["x"], "caches": ["npm"]} for n in ("a", "b", "c", "d")]
        pid = make_pipe(box, jobs=jobs)
        trigger(box, pid)
        runner = make_runner(box, capacity=4)
        claimed = box.store.runner_claim(runner["runner_id"])
        assert len(claimed) == 4
        box.clock.advance(1.0)

        def save_and_complete(i):
            j = claimed[i]
            box.store.save_cache(runner["runner_id"], j["job_id"], "npm", j["fence"], j["lease_token"],
                                 base64.b64encode(f"cache-body-{i}".encode()).decode())
            box.store.complete_job(runner["runner_id"], j["job_id"], j["fence"], j["lease_token"], 0)
            return j["name"]

        results = run_threads(box, 4, save_and_complete)
        assert all(kind == "ok" for kind, _ in results)
        view = box.store.get_cache_view(pid)
        assert len(view["pointers"]) == 1
        entry_ids = {e["id"] for e in view["entries"]}
        assert view["pointers"][0]["entry_id"] in entry_ids
        # 默认 keep_versions=3（conftest build_store）→ 条目数不超过 3，且没有遗留暂存
        assert len(view["entries"]) <= 3
        assert box.db.scalar("SELECT COUNT(*) FROM cache_staging") == 0
        assert view["totals"]["bytes"] <= box.store.cache_quota_bytes
        # 指针指向的 blob 可读
        data = box.blobs.get(view["pointers"][0]["sha256"])
        assert data.startswith(b"cache-body-")

    def test_parallel_artifact_uploads_same_name(self, box):
        pid = make_pipe(box, jobs=[{"name": "build", "commands": ["x"], "artifacts": ["dist"]}])
        run = trigger(box, pid)
        runner = make_runner(box)
        job = box.store.runner_claim(runner["runner_id"])[0]

        def up(i):
            data = f"artifact-{i}".encode()
            return box.store.upload_artifact(runner["runner_id"], job["job_id"], "dist",
                                             job["fence"], job["lease_token"],
                                             base64.b64encode(data).decode())

        results = run_threads(box, 4, up)
        assert all(kind == "ok" for kind, _ in results)
        arts = box.store.list_artifacts(run["id"])
        assert len(arts) == 1
        art = arts[0]
        assert art["sha256"] in {payload["sha256"] for _, payload in results}
        payload = box.store.download_artifact(art["id"])
        assert box.blobs.digest(payload["data"]) == art["sha256"]
        files = [f for _, _, fs in os.walk(box.blobs.root) for f in fs]
        assert len(files) == 1  # 旧 blob 均被引用计数清理
